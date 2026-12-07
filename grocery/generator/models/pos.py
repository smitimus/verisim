"""
POS model — seeds departments, products, coupons, combo deals, loyalty members;
generates store transactions with coupon/deal application.
"""
import os
import math
import random
import logging
from datetime import datetime, date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from typing import List, Dict, Optional, Tuple
from uuid import UUID, uuid4

from faker import Faker
from psycopg2.extras import execute_values

from config import Config
from scenarios.scenario_engine import ScenarioContext, store_volume_weights
from elasticity import (
    choose_products,
    demand_weight,
    sample_price_paths,
    seed_elasticity_columns,
)

log = logging.getLogger(__name__)
fake = Faker('en_US')


def read_schema_sql() -> str:
    """The generator's own `schema.sql`, for tests that check the DDL.

    Read lazily rather than at import: a model module should not do file I/O
    as a side effect of being imported, and a test that needs the DDL should
    fail loudly when it is missing rather than get an empty string.
    """
    path = os.path.join(os.path.dirname(__file__), '..', 'schema.sql')
    with open(path, 'r') as f:
        return f.read()

PAYMENT_METHODS = ['cash', 'credit', 'debit', 'ebt', 'mobile_pay', 'loyalty_points']
PAYMENT_WEIGHTS = [0.12, 0.38, 0.28, 0.08, 0.10, 0.04]

TIERS = ['bronze', 'silver', 'gold', 'platinum']

# Fallback horizon for promotion validity windows when the caller does not
# pass one in. Keep in sync with GeneratorConfig.backfill_window_days.
DEFAULT_PROMO_HISTORY_DAYS = 30


# ---------------------------------------------------------------------------
# Promotion validity windows
# ---------------------------------------------------------------------------

def _as_date(value) -> Optional[date]:
    """Coerce a DATE (or an ISO string from JSON) to a `date`, else None."""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value[:10])
        except ValueError:
            return None
    return None


def _promo_applies_on(promo: Dict, on_date: date) -> bool:
    """True when `on_date` falls inside the promotion's own validity window.

    Promotions are only applied to — and therefore only ever tagged on —
    transactions whose date is inside `[valid_from, valid_until]`. That is the
    contract data-lab asserts (`assert_coupon_dates_valid` /
    `assert_deal_dates_valid`: every item carrying a promo id must satisfy
    `transaction_dt between valid_from and valid_until`).

    A promo with no resolvable window is treated as *not* applicable: the
    window is the contract, so an unknown one fails closed rather than
    silently writing a violating row.
    """
    valid_from = _as_date(promo.get('valid_from'))
    valid_until = _as_date(promo.get('valid_until'))
    if valid_from is None or valid_until is None:
        return False
    return valid_from <= on_date <= valid_until


def _promo_history_start(cur, history_days: int) -> date:
    """Earliest date a promotion seeded *now* has to be valid from.

    The generator back-dates POS transactions across the backfill horizon
    (`main.auto_backfill_if_fresh` / `main.run_backfill`), so a promo row
    created at the end of that horizon must not start after the oldest
    transaction that can carry its id. Take the earlier of the configured
    horizon and the oldest transaction already on disk, so a database older
    than the horizon still gets a window that covers its own history.
    """
    today = date.today()
    horizon = today - timedelta(days=max(0, int(history_days)))
    cur.execute("SELECT min(transaction_dt)::date FROM pos.transactions")
    row = cur.fetchone()
    earliest = row[0] if row else None
    earliest = _as_date(earliest)
    if earliest is not None and earliest < horizon:
        return earliest
    return horizon


# ---------------------------------------------------------------------------
# Seeding
# ---------------------------------------------------------------------------

def seed_departments(conn, cfg: Config) -> List[Dict]:
    """Seed grocery departments. Idempotent."""
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM pos.departments")
        if cur.fetchone()[0] > 0:
            return _fetch_departments(cur)

        log.info("Seeding departments...")
        records = [(d['name'], d['code'], True) for d in cfg.departments]
        execute_values(cur, """
            INSERT INTO pos.departments (name, code, is_active)
            VALUES %s ON CONFLICT (name) DO NOTHING
        """, records)
        conn.commit()
        return _fetch_departments(cur)


def _fetch_departments(cur) -> List[Dict]:
    cur.execute("SELECT department_id, name, code FROM pos.departments WHERE is_active = TRUE")
    return [{'department_id': str(r[0]), 'name': r[1], 'code': r[2]} for r in cur.fetchall()]


def fetch_departments(conn) -> List[Dict]:
    with conn.cursor() as cur:
        return _fetch_departments(cur)


def seed_products(conn, cfg: Config, departments: List[Dict]) -> List[Dict]:
    """Seed products across all departments. Idempotent."""
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM pos.products")
        if cur.fetchone()[0] > 0:
            return _fetch_active_products(cur)

    log.info("Seeding products...")
    dept_map = {d['name']: d['department_id'] for d in departments}
    records = []

    for dept_cfg in cfg.departments:
        dept_name = dept_cfg['name']
        dept_id = dept_map.get(dept_name)
        if not dept_id:
            continue

        categories = dept_cfg.get('categories', [])
        products_per_dept = max(1, cfg.initial_product_count // len(cfg.departments))

        for _ in range(products_per_dept):
            if not categories:
                continue
            cat_def = random.choice(categories)
            cat = cat_def['name']
            subcats = cat_def.get('subcategories', [cat])
            subcat = random.choice(subcats)

            cost = round(random.uniform(0.30, 12.00), 4)
            price = round(cost * random.uniform(1.25, 2.20), 2)
            # Every SKU starts AT its reference price, so a fresh catalogue
            # has no price signal of its own — the signal arrives from the
            # seeded price_history walk and from weekly ads, both measured
            # against this reference (t_08deeddf).
            reference_price = price
            price_elasticity = _draw_elasticity(cfg)
            sku = f"{dept_cfg['code']}-{fake.bothify('??####').upper()}"
            upc = fake.numerify('##############')
            brand = fake.company().split()[0]
            name = f"{brand} {subcat}"[:190]
            unit_size = random.choice(['16oz', '1lb', '12oz', '2lb', '1pk', '6pk', '32oz', '1gal', ''])
            uom = _pick_uom(dept_name)
            is_organic = random.random() < 0.15
            is_local = random.random() < 0.10

            records.append((sku, upc, name, brand, dept_id, cat, subcat,
                             unit_size or None, uom, cost, price,
                             reference_price, price_elasticity,
                             is_organic, is_local, True))

    with conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO pos.products
                (sku, upc, name, brand, department_id, category, subcategory,
                 unit_size, unit_of_measure, cost, current_price,
                 reference_price, price_elasticity,
                 is_organic, is_local, is_active)
            VALUES %s ON CONFLICT (sku) DO NOTHING
        """, records)
        conn.commit()
        log.info("Seeded %d products", len(records))
        return _fetch_active_products(cur)


def _draw_elasticity(cfg: Config) -> float:
    """One SKU's own price sensitivity, drawn around the configured default.

    Real catalogues are not homogeneous — a staple's volume barely notices a
    price rise while a discretionary treat's collapses — so the spread is a
    configured fraction of the default (`pricing.elasticity_jitter`), not a
    hardcoded constant. A jitter of 0 gives every SKU the default exactly.
    """
    default = cfg.pricing.default_price_elasticity
    jitter = max(0.0, cfg.pricing.elasticity_jitter)
    if not jitter:
        return round(default, 3)
    return round(default * (1.0 + random.uniform(-jitter, jitter)), 3)


def _pick_uom(dept_name: str) -> str:
    if dept_name in ('Produce', 'Meat & Seafood'):
        return random.choices(['each', 'lb'], weights=[0.4, 0.6])[0]
    return 'each'


def _fetch_active_products(cur) -> List[Dict]:
    cur.execute("""
        SELECT p.product_id, p.sku, p.name, p.category, p.current_price,
               p.unit_of_measure, d.department_id, d.name as dept_name,
               p.reference_price, p.price_elasticity
        FROM pos.products p
        JOIN pos.departments d ON d.department_id = p.department_id
        WHERE p.is_active = TRUE
    """)
    return [
        {
            'product_id':    str(r[0]),
            'sku':           r[1],
            'name':          r[2],
            'category':      r[3],
            'price':         float(r[4]),
            'current_price': float(r[4]),   # alias used by promotions module
            'uom':           r[5],
            'department_id': str(r[6]),
            'department':    r[7],
            'department_name': r[7],        # alias used by promotions module
            # The elasticity curve's pivot and slope (t_08deeddf). A NULL
            # here is a product row seeded before the columns existed;
            # `elasticity.demand_weight` resolves it to the live price and
            # the configured default rather than failing.
            'reference_price': float(r[8]) if r[8] is not None else None,
            'price_elasticity': float(r[9]) if r[9] is not None else None,
        }
        for r in cur.fetchall()
    ]


def fetch_active_products(conn) -> List[Dict]:
    with conn.cursor() as cur:
        return _fetch_active_products(cur)


def seed_named_coupons(conn, departments: List[Dict],
                       history_days: int = DEFAULT_PROMO_HISTORY_DAYS) -> None:
    """Seed recognizable pre-defined coupons. Idempotent by code."""
    dept_by_name = {d['name'].lower(): d['department_id'] for d in departments}
    today = date.today()
    valid_until = today + timedelta(days=365)
    with conn.cursor() as cur:
        # Back-date the window to the backfill horizon: these coupons are what
        # the back-dated transactions reference, so a window starting "today"
        # leaves every one of those items outside it (card t_01b4fe4f).
        valid_from = _promo_history_start(cur, history_days)

    NAMED_COUPONS = [
        # code, description, type, discount, min purchase, dept, product, max_uses
        #
        # `max_uses` is the DENOMINATOR of
        # `mart_promotion_redemption.redemption_rate_pct`
        # (uses_count / max_uses). It used to be NULL on every coupon, so the
        # rate came out 100 % NULL even where the redemption count was real
        # (t_74280120). Caps sit above the volume a coupon accrues in a normal
        # data dir (~1000 redemptions over 90 days, measured on dev), so the
        # published rate stays a percentage rather than a multiple of 100.
        ("SAVE5OFF50",  "$5 off any purchase of $50 or more",         "dollar_off", 5.00,  50.00, None,                           None, 5000),
        ("PRODUCE10",   "10% off all produce",                         "percent_off", 0.10, None,  dept_by_name.get("produce"),    None, 3000),
        ("DAIRY1OFF",   "$1 off any dairy purchase",                   "dollar_off", 1.00,  None,  dept_by_name.get("dairy"),      None, 3000),
        ("BAKERY2OFF",  "$2 off bakery items",                         "dollar_off", 2.00,  None,  dept_by_name.get("bakery"),     None, 2500),
        ("LOYALTY10",   "10% loyalty member discount",                 "percent_off", 0.10, None,  None,                           None, 4000),
        ("MEATDEPT15",  "15% off meat department",                     "percent_off", 0.15, None,  dept_by_name.get("meat"),       None, 2500),
        ("DELI5PCT",    "5% off deli items",                           "percent_off", 0.05, None,  dept_by_name.get("deli"),       None, 2000),
        ("ORGANIC20",   "20% off organic produce",                     "percent_off", 0.20, None,  dept_by_name.get("produce"),    None, 2000),
    ]

    records = []
    for code, desc, ctype, disc, min_purch, dept_id, prod_id, max_uses in NAMED_COUPONS:
        records.append((code, desc, ctype, disc, min_purch, dept_id, prod_id,
                        max_uses, 0, valid_from, valid_until, True))

    with conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO pos.coupons
                (code, description, coupon_type, discount_value, min_purchase,
                 department_id, product_id, max_uses, uses_count,
                 valid_from, valid_until, is_active)
            VALUES %s ON CONFLICT (code) DO NOTHING
        """, records, template="(%s,%s,%s,%s,%s,%s::uuid,%s::uuid,%s,%s,%s,%s,%s)")
    conn.commit()
    log.info("Named coupons seeded (or already present).")


def backfill_coupon_max_uses(conn, cfg: Config) -> int:
    """Give every coupon that has no usage cap one, and return how many changed.

    `pos.coupons.max_uses` is the denominator of data-lab's
    `mart_promotion_redemption.redemption_rate_pct` (`uses_count / max_uses`).
    Every coupon this generator has ever made carried NULL there, so that mart
    published 100 % NULL even on rows whose redemption count was real — the
    second, independent reason for the defect t_74280120 fixes. Reseeding alone
    would not heal an existing data dir (the rows already exist and the API
    keeps serving them), so the repair is an idempotent UPDATE that runs on
    every seed pass — boot and every simulated midnight.

    The draw is spread per row (`random()`), so the catalogue does not end up
    with one suspiciously uniform cap. `max_uses_min`/`max_uses_max` come from
    the config, never from a literal here.
    """
    low = int(cfg.coupons.max_uses_min)
    high = max(low, int(cfg.coupons.max_uses_max))
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE pos.coupons "
            "SET max_uses = %s + floor(random() * (%s - %s + 1))::int "
            "WHERE max_uses IS NULL",
            (low, high, low),
        )
        repaired = cur.rowcount
    conn.commit()
    if repaired:
        log.info("Coupon max_uses repaired on %d legacy rows (range %d-%d)",
                 repaired, low, high)
    return repaired


def seed_coupons(conn, cfg: Config, departments: List[Dict], products: List[Dict],
                 history_days: int = DEFAULT_PROMO_HISTORY_DAYS) -> List[Dict]:
    """Seed active coupons. Idempotent; deactivates expired coupons and tops
    the active set back up to `active_at_any_time`."""
    # The redemption-rate denominator, before anything else this pass does:
    # a coupon seeded before t_74280120 has no cap, and the mart cannot divide
    # by it whatever its uses_count says. Idempotent (only NULL rows).
    backfill_coupon_max_uses(conn, cfg)
    with conn.cursor() as cur:
        # Deactivate coupons whose validity window has passed so the guard
        # below counts only currently-valid coupons (expired-but-active rows
        # used to block re-seeding forever — see combo_deals incident 2026-08).
        cur.execute(
            "UPDATE pos.coupons SET is_active = FALSE "
            "WHERE is_active = TRUE AND valid_until < CURRENT_DATE"
        )
        conn.commit()
        cur.execute(
            "SELECT COUNT(*) FROM pos.coupons "
            "WHERE is_active = TRUE AND valid_until >= CURRENT_DATE"
        )
        active = cur.fetchone()[0]
        if active >= cfg.coupons.active_at_any_time:
            return _fetch_active_coupons(cur)

    log.info("Seeding coupons (%d short of %d)...",
             cfg.coupons.active_at_any_time - active, cfg.coupons.active_at_any_time)
    dept_ids = [d['department_id'] for d in departments]
    prod_ids = [p['product_id'] for p in products]
    today = date.today()
    with conn.cursor() as cur:
        # Same horizon rule as seed_named_coupons: a freshly created coupon is
        # referenced by the back-dated transactions of the whole horizon, so
        # its window has to start where that history starts.
        horizon = _promo_history_start(cur, history_days)
    records = []

    for i in range(cfg.coupons.active_at_any_time - active):
        coupon_type = random.choice(['percent_off', 'percent_off', 'dollar_off', 'bogo'])
        discount = round(random.uniform(0.10, 0.30), 2) if coupon_type == 'percent_off' \
            else round(random.uniform(0.50, 2.00), 2)
        dept_id = random.choice(dept_ids) if random.random() < 0.7 else None
        prod_id = random.choice(prod_ids) if (not dept_id and random.random() < 0.5) else None
        # Spread the start a little (never later than the horizon).
        valid_from = horizon - timedelta(days=random.randint(0, 3))
        valid_until = today + timedelta(days=cfg.coupons.valid_duration_days)
        code = f"FRESH{fake.bothify('??##??').upper()}"
        desc = f"{int(discount * 100)}% off {coupon_type.replace('_', ' ')}" \
            if coupon_type == 'percent_off' else f"${discount:.2f} off"
        # The usage cap the redemption-rate mart divides by (t_74280120).
        max_uses = random.randint(int(cfg.coupons.max_uses_min),
                                  max(int(cfg.coupons.max_uses_min),
                                      int(cfg.coupons.max_uses_max)))
        records.append((code, desc, coupon_type, discount, None, dept_id, prod_id,
                         max_uses, 0, valid_from, valid_until, True))

    with conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO pos.coupons
                (code, description, coupon_type, discount_value, min_purchase,
                 department_id, product_id, max_uses, uses_count,
                 valid_from, valid_until, is_active)
            VALUES %s ON CONFLICT (code) DO NOTHING
        """, records, template="(%s,%s,%s,%s,%s,%s::uuid,%s::uuid,%s,%s,%s,%s,%s)")
        conn.commit()
        return _fetch_active_coupons(cur)


def _fetch_active_coupons(cur) -> List[Dict]:
    today = date.today()
    cur.execute("""
        SELECT coupon_id, coupon_type, discount_value, department_id, product_id,
               valid_from, valid_until
        FROM pos.coupons
        WHERE is_active = TRUE AND valid_from <= %s AND valid_until >= %s
    """, (today, today))
    return [
        {'coupon_id': str(r[0]), 'coupon_type': r[1], 'discount_value': float(r[2]),
         'department_id': str(r[3]) if r[3] else None,
         'product_id': str(r[4]) if r[4] else None,
         'valid_from': r[5], 'valid_until': r[6]}
        for r in cur.fetchall()
    ]


def fetch_active_coupons(conn) -> List[Dict]:
    with conn.cursor() as cur:
        return _fetch_active_coupons(cur)


def seed_combo_deals(conn, cfg: Config, departments: List[Dict], products: List[Dict],
                     history_days: int = DEFAULT_PROMO_HISTORY_DAYS) -> List[Dict]:
    """Seed combo deals. Idempotent; deactivates expired deals and tops the
    active set back up to `active_at_any_time`."""
    with conn.cursor() as cur:
        # Deactivate expired deals (keeps the API + seed guard aligned with
        # CURRENT_DATE — previously expired-but-active rows stayed is_active
        # forever and blocked re-seeding: freshness STALE on combo_deals).
        cur.execute(
            "UPDATE pos.combo_deals SET is_active = FALSE "
            "WHERE is_active = TRUE AND valid_until < CURRENT_DATE"
        )
        conn.commit()
        cur.execute(
            "SELECT COUNT(*) FROM pos.combo_deals "
            "WHERE is_active = TRUE AND valid_until >= CURRENT_DATE"
        )
        active = cur.fetchone()[0]
        if active >= cfg.combo_deals.active_at_any_time:
            return _fetch_active_deals(cur)

    log.info("Seeding combo deals (%d short of %d)...",
             cfg.combo_deals.active_at_any_time - active, cfg.combo_deals.active_at_any_time)
    dept_ids = [d['department_id'] for d in departments]
    today = date.today()
    with conn.cursor() as cur:
        # Same horizon rule as the coupon seeds — see seed_named_coupons.
        horizon = _promo_history_start(cur, history_days)
    records = []

    DEAL_TEMPLATES = [
        ('2 for $5', 'x_for_price', 2, 5.00),
        ('3 for $10', 'x_for_price', 3, 10.00),
        ('Buy 2 Get 1 Free', 'bogo', 2, 0.01),
        ('2 for $3', 'x_for_price', 2, 3.00),
    ]

    for i in range(cfg.combo_deals.active_at_any_time - active):
        template = DEAL_TEMPLATES[i % len(DEAL_TEMPLATES)]
        name, deal_type, trigger_qty, deal_price = template
        dept_id = random.choice(dept_ids)
        valid_from = horizon - timedelta(days=random.randint(0, 2))
        valid_until = today + timedelta(days=cfg.combo_deals.valid_duration_days)
        desc = f"{name} on selected items"
        records.append((name, desc, deal_type, trigger_qty, None, dept_id,
                         deal_price, valid_from, valid_until, True))

    with conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO pos.combo_deals
                (name, description, deal_type, trigger_qty, trigger_product_id,
                 trigger_department_id, deal_price, valid_from, valid_until, is_active)
            VALUES %s
        """, records, template="(%s,%s,%s,%s,%s::uuid,%s::uuid,%s,%s,%s,%s)")
        conn.commit()
        return _fetch_active_deals(cur)


def _fetch_active_deals(cur) -> List[Dict]:
    today = date.today()
    cur.execute("""
        SELECT deal_id, deal_type, trigger_qty, trigger_product_id,
               trigger_department_id, deal_price, valid_from, valid_until
        FROM pos.combo_deals
        WHERE is_active = TRUE AND valid_from <= %s AND valid_until >= %s
    """, (today, today))
    return [
        {'deal_id': str(r[0]), 'deal_type': r[1], 'trigger_qty': r[2],
         'trigger_product_id': str(r[3]) if r[3] else None,
         'trigger_department_id': str(r[4]) if r[4] else None,
         'deal_price': float(r[5]),
         'valid_from': r[6], 'valid_until': r[7]}
        for r in cur.fetchall()
    ]


def fetch_active_deals(conn) -> List[Dict]:
    with conn.cursor() as cur:
        return _fetch_active_deals(cur)


# ---------------------------------------------------------------------------
# The price of record (t_08deeddf)
# ---------------------------------------------------------------------------

def price_of_record(products: List[Dict], ad_prices: Dict[str, float]) -> Dict[str, float]:
    """Map product_id -> the price a shopper faces today.

    For a weekly-ad item that is `promoted_price`; for everything else it is
    `current_price`. The demand curve is keyed on this, so a discount works
    through the same law as any other price move instead of needing a special
    case — and the price actually charged is recorded in
    `transaction_items.unit_price` as before, so the line's own money
    (`line_total = quantity * unit_price - discount`, t_0a72c6a5) is untouched.
    """
    prices: Dict[str, float] = {}
    for product in products:
        product_id = product.get('product_id')
        if product_id is None:
            continue
        price = product.get('price')
        if price is None:
            price = product.get('current_price')
        if price is not None:
            prices[product_id] = float(price)
    for product_id, promoted in (ad_prices or {}).items():
        if promoted is not None:
            prices[product_id] = promoted
    return prices


def _price_of(product: Dict, price_record: Dict[str, float]) -> float:
    """The price this product is being sold at, from the tick's price record."""
    price = price_record.get(str(product.get('product_id')))
    if price is None:
        price = product.get('price', product.get('current_price'))
    return float(price) if price is not None else 0.0


# ---------------------------------------------------------------------------
# Discount money, in cents (t_0a72c6a5)
# ---------------------------------------------------------------------------
# `pos.transaction_items.discount` is a LINE-LEVEL dollar amount and
# `line_total = quantity * unit_price - discount`. Every allocation below works
# in integer cents: a coupon/deal saving has to be split across the lines that
# earned it and the parts have to add back up to the header exactly, and float
# dollars do not add up.

def _cents(amount) -> int:
    """Money as integer cents — every dollar figure in this module is 2-dp."""
    return int(Decimal(str(amount)).quantize(Decimal('0.01'),
                                             rounding=ROUND_HALF_UP) * 100)


def _line_gross_cents(qty, unit_price) -> int:
    """`quantity * unit_price` in cents, rounded the way NUMERIC rounds it.

    A weighed line can land exactly on a half cent: 2.06 lb x $7.75 is $15.965,
    which the till — and every SQL consumer — calls $15.97, while Python's
    banker's `round()` on an inexact float says $15.96. Postgres rounds a
    NUMERIC half away from zero, so the generator has to do its line arithmetic
    in Decimal to keep `line_total = quantity * unit_price - discount` exactly
    true (39 lines of a 10-day backfill disagreed before this).
    """
    gross = Decimal(str(qty)) * Decimal(str(unit_price))
    return int(gross.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP) * 100)


def _line_room_cents(item_recs: List[List], indices: List[int]) -> int:
    """Cents still discountable on the given lines (gross minus what they carry).

    A promo may never take a line below zero, so "room" is the honest ceiling
    for an allocation.
    """
    room = 0
    for i in indices:
        rec = item_recs[i]
        room += max(0, _line_gross_cents(rec[2], rec[3]) - _cents(rec[4]))
    return room


def _split_cents(total_c: int, weights: List[int]) -> List[int]:
    """Split `total_c` cents across `weights` so the parts sum EXACTLY.

    Largest-remainder (Hamilton) apportionment: floor each exact share, then
    give the leftover cents to the largest fractional remainders. No part ever
    exceeds its own weight, which is what keeps a line's discount inside the
    value of the line.
    """
    shares = [0] * len(weights)
    live = [(w, i) for i, w in enumerate(weights) if w > 0]
    if total_c <= 0 or not live:
        return shares
    denom = sum(w for w, _ in live)
    remainders = []
    for weight, i in live:
        exact = total_c * weight / denom
        shares[i] = int(exact)
        remainders.append((exact - shares[i], i))
    leftover = total_c - sum(shares)
    for _, i in sorted(remainders, key=lambda pair: (-pair[0], pair[1]))[:leftover]:
        shares[i] += 1
    return shares


def _apply_line_discount(item_recs: List[List], indices: List[int], amount,
                         coupon_id: Optional[str] = None,
                         deal_id: Optional[str] = None) -> float:
    """Move `amount` of transaction-level saving onto the lines that earned it.

    Writes the share into `discount`, keeps `line_total = quantity * unit_price
    - discount` true for the line, and stamps the promo id on the same rows —
    so a line that references a coupon or deal always carries a non-zero
    `discount` and the references are never decorative.

    Pro-rata is by remaining *room*, not by unit price: a weighed or multi-unit
    line has to absorb its own share of the money. Returns the amount actually
    applied (cents-exact); the caller books that figure on the transaction
    header, which is what makes
    `sum(discount) = coupon_savings + deal_savings` hold for every transaction.
    """
    rooms = [_line_room_cents(item_recs, [i]) for i in indices]
    total_room = sum(rooms)
    applied_c = min(_cents(amount), total_room)
    if applied_c <= 0:
        return 0.0
    for i, share in zip(indices, _split_cents(applied_c, rooms)):
        rec = item_recs[i]
        if share <= 0:
            # No money landed on this line, so it must not claim the promo: a
            # reference with a zero discount is exactly the decoration this card
            # removes (and ROWS the acceptance criterion forbids).
            continue
        rec[4] = (_cents(rec[4]) + share) / 100.0
        if coupon_id:
            rec[5] = coupon_id
        if deal_id:
            rec[6] = deal_id
        rec[7] = (_line_gross_cents(rec[2], rec[3]) - _cents(rec[4])) / 100.0
    return applied_c / 100.0


def draw_cart(products: List[Dict], num_items: int, cfg: Config,
              ad_prices: Optional[Dict[str, float]] = None) -> List[Dict]:
    """Pick `num_items` products, weighted by price elasticity.

    The fix for t_08deeddf: this used to be `random.choices(products,
    k=num_items)`, which treats a cents item and a ten-dollar item as equally
    likely and ignored the weekly ad entirely — so `price_history` could not
    explain any of the demand it was seeded for. Basket SIZE is still the
    pre-existing distribution: customers do not buy fewer things because one
    of them got dearer, and the POS volume contract (t_94bbf1ce) must not move.
    """
    return choose_products(products, num_items, ad_prices, cfg)


def reconcile_promotions(conn) -> Dict[str, int]:
    """Make the promotion rows agree with the history that references them.

    Two derived facts are recomputed from `pos.transaction_items` — the only
    place a redemption is ever written:

    * `pos.coupons.uses_count` — one redemption per coupon-tagged transaction.
      The write path (`generate_pos_transactions`) increments it as it goes;
      this pass recomputes the *absolute* value from `pos.transaction_items`,
      which is the source of truth — so a regenerated backfill day or a
      deleted item cannot leave a drifting counter behind. Before t_01b4fe4f
      nothing ever wrote it, so every coupon read 0 uses while tens of
      thousands of line items referenced it.
    * `valid_from` / `valid_until` — widened to cover usage that already falls
      outside the window. Seeding only stamps the window from *now* forward,
      so a database generated before the windowing fix keeps its out-of-window
      redemptions. This repairs those rows in place instead of requiring a
      wipe. It is idempotent: the generator no longer tags outside the window
      (`_promo_applies_on`), so after the first pass there is nothing to widen.

    Cheap enough for a per-simulated-day lifecycle step; commits its own work
    and returns the row counts touched, for logging.
    """
    touched = {'coupons': 0, 'deals': 0, 'coupons_zeroed': 0}
    with conn.cursor() as cur:
        # Coupons: window + redemption count in one aggregate pass.
        cur.execute("""
            WITH usage AS (
                SELECT ti.coupon_id,
                       count(DISTINCT ti.transaction_id) AS redemptions,
                       min(t.transaction_dt)::date AS min_used,
                       max(t.transaction_dt)::date AS max_used
                FROM pos.transaction_items ti
                JOIN pos.transactions t ON t.transaction_id = ti.transaction_id
                WHERE ti.coupon_id IS NOT NULL
                GROUP BY ti.coupon_id
            )
            UPDATE pos.coupons c
               SET valid_from  = LEAST(c.valid_from, u.min_used),
                   valid_until = GREATEST(c.valid_until, u.max_used),
                   uses_count  = u.redemptions
              FROM usage u
             WHERE u.coupon_id = c.coupon_id
               AND (c.valid_from > u.min_used
                    OR c.valid_until < u.max_used
                    OR c.uses_count IS DISTINCT FROM u.redemptions)
        """)
        touched['coupons'] = cur.rowcount

        # Combo deals have no counter column — windows only.
        cur.execute("""
            WITH usage AS (
                SELECT ti.deal_id,
                       min(t.transaction_dt)::date AS min_used,
                       max(t.transaction_dt)::date AS max_used
                FROM pos.transaction_items ti
                JOIN pos.transactions t ON t.transaction_id = ti.transaction_id
                WHERE ti.deal_id IS NOT NULL
                GROUP BY ti.deal_id
            )
            UPDATE pos.combo_deals d
               SET valid_from  = LEAST(d.valid_from, u.min_used),
                   valid_until = GREATEST(d.valid_until, u.max_used)
              FROM usage u
             WHERE u.deal_id = d.deal_id
               AND (d.valid_from > u.min_used OR d.valid_until < u.max_used)
        """)
        touched['deals'] = cur.rowcount

        # A coupon whose redemptions were removed (API item delete) must not
        # keep a stale count. Bounded by the distinct coupon ids in usage.
        cur.execute("""
            WITH used AS (
                SELECT DISTINCT coupon_id FROM pos.transaction_items
                WHERE coupon_id IS NOT NULL
            )
            UPDATE pos.coupons c
               SET uses_count = 0
             WHERE c.uses_count <> 0
               AND NOT EXISTS (SELECT 1 FROM used u WHERE u.coupon_id = c.coupon_id)
        """)
        touched['coupons_zeroed'] = cur.rowcount
    conn.commit()
    if any(touched.values()):
        log.info("Promotion reconcile: %d coupons, %d deals, %d counters zeroed",
                 touched['coupons'], touched['deals'], touched['coupons_zeroed'])
    return touched


def seed_loyalty_members(conn, cfg: Config) -> List[Dict]:
    """
    Seed initial loyalty members with varied tiers and matching bonus point
    transactions. Idempotent — skips if members already exist.
    Returns the list of newly-created members.
    """
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM pos.loyalty_members")
        if cur.fetchone()[0] > 0:
            return _fetch_loyalty_members(cur)

    log.info("Seeding %d initial loyalty members...", cfg.loyalty.initial_member_count)
    today = date.today()
    TIER_DIST = [('bronze', 0, 0.40), ('silver', 500, 0.35),
                 ('gold', 2000, 0.17), ('platinum', 5000, 0.08)]

    member_records = []
    pt_records = []

    for i in range(cfg.loyalty.initial_member_count):
        first = fake.first_name()
        last = fake.last_name()
        email = f"{first.lower()}.{last.lower()}{random.randint(1, 99999)}@email.com"
        phone = fake.numerify('(###) ###-####')
        signup_date = today - timedelta(days=random.randint(1, 180))

        tier_name, tier_min, _ = random.choices(
            TIER_DIST,
            weights=[w for _, _, w in TIER_DIST],
            k=1
        )[0]
        # Starting balance includes a welcome bonus plus some random points
        bonus_points = random.randint(0, 300)
        points_balance = tier_min + bonus_points

        member_id = str(uuid4())
        member_records.append(
            (member_id, first, last, email, phone, signup_date, points_balance, tier_name))

        if points_balance > 0:
            pt_records.append((
                member_id, None, points_balance, 0, 'bonus', points_balance
            ))

    with conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO pos.loyalty_members
                (member_id, first_name, last_name, email, phone,
                 signup_date, points_balance, tier)
            VALUES %s
        """, member_records,
        template="(%s::uuid,%s,%s,%s,%s,%s,%s,%s)")

        if pt_records:
            execute_values(cur, """
                INSERT INTO pos.loyalty_point_transactions
                    (member_id, transaction_id, points_earned, points_redeemed,
                     reason, balance_after)
                VALUES %s
            """, pt_records,
            template="(%s::uuid,%s::uuid,%s,%s,%s,%s)")
        conn.commit()

    log.info("Seeded %d loyalty members with %d bonus point transactions",
             len(member_records), len(pt_records))
    return fetch_loyalty_members(conn)


def _fetch_loyalty_members(cur) -> List[Dict]:
    cur.execute("SELECT member_id FROM pos.loyalty_members")
    return [{'member_id': str(r[0])} for r in cur.fetchall()]


def fetch_loyalty_members(conn) -> List[Dict]:
    with conn.cursor() as cur:
        cur.execute("SELECT member_id FROM pos.loyalty_members")
        return [{'member_id': str(r[0])} for r in cur.fetchall()]


# ---------------------------------------------------------------------------
# Price history seeding (for price-elasticity analysis)
# ---------------------------------------------------------------------------

def seed_price_history(conn, cfg: Config, products: List[Dict]) -> None:
    """Bootstrap N days of price_history — once, on an EMPTY table.

    This is the only writer in the generator that dates a row *before* today:
    `maybe_update_product_prices` stamps `changed_at` with the insert clock,
    so the seed is the only path that can write below the retention contract's
    floor (t_6bd8199e). That is deliberate — elasticity analysis needs history
    deeper than a source retention window keeps — and it is exactly why the
    seed must be a one-time bootstrap: most of what it writes is older than a
    31-day source prune is allowed to keep.

    The guard is therefore "the table has no rows at all", NOT "no row is
    older than the backfill window". The old predicate made the table
    unprunable: a source retention delete removes exactly the rows older than
    its cutoff, which leaves the table with no row older than the 90-day
    window — the one state that re-triggered this function — so every
    generator restart re-created the history the delete had just removed.
    Measured on dev/106, 2026-12-07: retention deleted 4,455 rows older than
    the 2026-11-06 cutoff at 13:03 EST; a 13:32 EST restart (`first_run=0`,
    data dir untouched) had all 4,455 back by 13:50, on the 7-day walk grid
    from `today - 90` to `today - 34`. A prune leaves the window's own rows
    behind, so with this guard an empty table means a genuinely fresh database
    — the only state in which seeding is correct — and a restart after a prune
    changes nothing.

    Rows are stamped with explicit historical `changed_at` values (the column
    defaults to NOW(), which would erase the signal). The walk ends at each
    product's current `price` so realtime continues smoothly from the seeded
    history.
    """
    if not products:
        return

    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pos.price_history LIMIT 1")
        if cur.fetchone():
            log.info("price_history is not empty; skipping bootstrap seed.")
            return

    log.info("Seeding %d days of price_history for %d products...",
             cfg.pricing.price_history_backfill_days, len(products))
    today = date.today()
    n_days = cfg.pricing.price_history_backfill_days
    steps = 12  # ~12 price points spread across the window

    # The walk itself lives in `elasticity.sample_price_paths` so the history
    # written here and the curve that reads it cannot drift apart. What
    # changed at t_08deeddf is the shape of the walk, not its destination: it
    # is still `price_history` for elasticity analysis, but it now carries a
    # store-wide market factor, so a product's own price move is separable
    # from the market's. Under the old independent-per-product walk the two
    # were the same thing, which is exactly why the elasticity downstream came
    # out coincidental.
    skus = [(str(p['product_id']), float(p['price'])) for p in products]
    records = []
    for point in sample_price_paths(skus, n_days, steps, cfg):
        ts = datetime(today.year, today.month, today.day) - timedelta(days=point['days_ago'])
        records.append((point['product_id'], point['old_price'], point['price'], ts))

    if records:
        # NOTE: the read cursor from the idempotency check above is closed
        # once its `with` block exits, so use a fresh cursor for the bulk insert.
        with conn.cursor() as ins_cur:
            execute_values(ins_cur, """
                INSERT INTO pos.price_history (product_id, old_price, new_price, changed_at)
                VALUES %s
            """, records, template="(%s::uuid,%s,%s,%s)")
        conn.commit()
        log.info("Seeded %d price_history rows", len(records))


# ---------------------------------------------------------------------------
# Transaction generation
# ---------------------------------------------------------------------------

def generate_pos_transactions(
    conn,
    cfg: Config,
    simulation_dt: datetime,
    count: int,
    scenario: ScenarioContext,
    store_locations: List[Dict],
    products: List[Dict],
    employees: List[Dict],
    members: List[Dict],
    coupons: List[Dict],
    deals: List[Dict],
    ad_prices: Optional[Dict[str, float]] = None,
    stock_allowance=None,
) -> List[Dict]:
    """
    Generate `count` POS transactions. Returns depletion info for inventory.

    `ad_prices` maps product_id -> the weekly-ad `promoted_price` for the
    simulated date, i.e. the price of record for that SKU this tick. It is
    what makes an ad item sell through the price-elasticity curve instead of
    being decoration on a shelf nobody reorders (t_08deeddf); it defaults to
    None so an existing caller that has no ad context keeps working.

    `stock_allowance` is the tick's shared `inventory.StockAllowance` (t_959cd040).
    Every line is capped at what the shelf can actually cover and the shortfall
    is recorded as a lost sale, so `pos.transaction_items.quantity` is what the
    shopper actually got. main.py builds ONE allowance per tick and passes it to
    both channels, because POS and online sell the same shelf. When it is None
    (or cfg.inventory.enforce_stock_availability is false) nothing is capped and
    this is the pre-t_959cd040 generator — the regression test uses that to
    demonstrate the old behaviour rather than only asserting the new one.
    """
    if count <= 0 or not store_locations or not products:
        return []

    cashiers = [e for e in employees if e['department'] in
                ('store', 'produce', 'deli', 'bakery', 'meat', 'management')
                and e['location_type'] == 'store']

    # Promotions are only applied inside their own validity window. The
    # candidate list is fetched against *today*, so during a backfill it also
    # contains promos that were not on the books yet on the simulated date;
    # tagging those onto a back-dated transaction is what put 24k coupon /
    # 7k deal items outside their promo's window (card t_01b4fe4f). Filtering
    # on the simulated date makes `transaction_dt between valid_from and
    # valid_until` hold by construction.
    txn_date = simulation_dt.date()
    active_coupons = [c for c in coupons if _promo_applies_on(c, txn_date)]
    active_deals = [d for d in deals if _promo_applies_on(d, txn_date)]

    # Active promotions by department name
    promo_dept_discount = {dept: disc for dept, disc in scenario.active_promotions}

    txn_records = []
    item_records = []
    new_members = []
    depletion_info = []
    # Redemptions served by this batch, per coupon. `pos.coupons.uses_count` is
    # incremented once per coupon-tagged transaction (the same definition
    # reconcile_promotions() recomputes), so the counter stays live instead of
    # going stale between reconcile passes.
    coupon_uses: Dict[str, int] = {}

    # The price each SKU is being sold at today: the weekly-ad promoted price
    # where one applies, the shelf price otherwise. Computed ONCE per tick, not
    # per line — it is a property of the date, and recomputing it inside the
    # loop would be both wasteful and a chance for the two to disagree.
    price_record = price_of_record(products, ad_prices or {})

    # Stock-aware capping (t_959cd040). No allowance, or the config switch off,
    # reproduces the old "sell whatever the basket asked for" behaviour.
    enforce_stock = stock_allowance is not None and getattr(
        cfg.inventory, 'enforce_stock_availability', True)

    # Which store each sale lands at. `None` is the unarmed regime (no scenario
    # names a store) — then the draw stays exactly the plain uniform choice it
    # has always been. A `regional_peak` returns one weight per store, and the
    # weighted draw is what puts the scenario's effect on
    # `pos.transactions.location_id` instead of only on a tag (t_0d4f0365).
    store_weights = store_volume_weights(scenario, store_locations)

    for _ in range(count):
        if store_weights is None:
            loc = random.choice(store_locations)
        else:
            loc = random.choices(store_locations, weights=store_weights, k=1)[0]
        loc_cashiers = [e for e in cashiers if e['location_id'] == loc['location_id']]
        employee_id = random.choice(loc_cashiers)['employee_id'] if loc_cashiers else None

        # Loyalty
        member_id = None
        if members and random.random() < cfg.loyalty.loyalty_usage_rate:
            member_id = random.choice(members)['member_id']

        # Number of items
        num_items = random.choices(
            [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 15],
            weights=[5, 8, 12, 14, 13, 12, 10, 8, 6, 5, 4, 3]
        )[0]
        # WHICH products — the elasticity loop (t_08deeddf). Was
        # `random.choices(products, k=num_items)`, i.e. uniform: a 97%-off item
        # and a full-price item were exactly as likely to reach the basket,
        # which is why the 90-day price_history backfill could not explain any
        # demand. The ad price is also what makes an ad item actually sell.
        cart = draw_cart(products, num_items, cfg, ad_prices)

        txn_id = str(uuid4())
        item_recs = []

        # The line-grain key each transaction_items row will carry, generated
        # BEFORE the resolve step (t_09e8b318). inv.stockout_events needs to
        # name the exact rung-up line a loss belongs to, and the only honest way
        # to have that id is to have minted it before the line is written — not
        # to look one up afterwards on (transaction, product), which is not a
        # key: `draw_cart` draws WITH replacement, so a basket routinely holds
        # the same product twice and any lookup on that pair is ambiguous.
        item_ids = [str(uuid4()) for _ in cart]

        # The demand this basket represents, before the shelf has its say.
        # `line_id` only has to be unique within the batch; txn_id already is,
        # so the position in the basket disambiguates a repeated product.
        demand_lines = [
            {
                'line_id': f'{txn_id}:{position}',
                'location_id': loc['location_id'],
                'product_id': product['product_id'],
                'parent_id': txn_id,
                'parent_item_id': item_ids[position],
                'quantity': (
                    round(random.uniform(0.2, 3.5), 3)
                    if product['uom'] == 'lb'
                    else random.choices([1, 2, 3], weights=[78, 17, 5])[0]
                ),
                'unit_price': price_record.get(product['product_id'], product['price']),
                'department': product['department'],
            }
            for position, product in enumerate(cart)
        ]

        # Resolve the basket against the shelf. Everything downstream —
        # subtotal, tax, the coupon/deal caps, loyalty points — prices what the
        # shopper actually got, so revenue, stock and the loss record all
        # describe the same transaction (t_959cd040).
        if enforce_stock:
            granted = stock_allowance.take(demand_lines)
            keep = [line for line in demand_lines
                    if granted.get(line['line_id'], 0.0) > 0]
            # Narrow `cart` to the lines that survived, preserving order and
            # duplicates, so the promo-scoping helpers below still see the
            # basket as it will be written.
            surviving = {line['line_id'] for line in keep}
            demand_lines = [
                {**line, 'quantity': granted[line['line_id']]}
                for line in demand_lines if line['line_id'] in surviving
            ]
            cart = [
                product for position, product in enumerate(cart)
                if f'{txn_id}:{position}' in surviving
            ]

        if not demand_lines:
            # Every line was out of stock: the shopper leaves with nothing, so
            # there is no transaction to write. The loss is recorded against the
            # tick by main.commit_sales from the uncapped lines.
            continue

        # The line is where the money has to be (t_0a72c6a5).
        #
        # `transaction_items.discount` is a LINE-LEVEL dollar amount and
        # `line_total = quantity * unit_price - discount`. Before this card the
        # only thing that ever reached it was a scenario department promotion,
        # so a normal backfill wrote 0 on every one of 7.7 M rows while the
        # header carried $5.1 M of coupon/deal savings — a permanently-zero
        # money column that four marts published as if it were a measurement.
        #
        # `transactions.subtotal` keeps its old meaning: the line net BEFORE the
        # transaction-level coupon/deal, i.e.
        #   subtotal = sum(line_total) + coupon_savings + deal_savings
        # so data-lab's `total = subtotal + tax - coupon/deal_savings` is
        # untouched. The gross a line was sold at is `quantity * unit_price`.
        subtotal_c = 0
        for line in demand_lines:
            qty = line['quantity']
            unit_price = line['unit_price']
            gross_c = _line_gross_cents(qty, unit_price)
            discount_c = 0
            promo_pct = promo_dept_discount.get(line['department'])
            if promo_pct:
                # A department promotion the scenario switched on. A line keeps
                # at least one cent, as the old per-unit floor did.
                discount_c = min(
                    int((Decimal(gross_c) * Decimal(str(promo_pct)))
                        .quantize(Decimal('1'), rounding=ROUND_HALF_UP)),
                    max(0, gross_c - 1))
            net_c = gross_c - discount_c
            subtotal_c += net_c
            # `item_id` LAST in the tuple (t_09e8b318), not first: the
            # coupon/deal tagging below rewrites this row positionally at index
            # 5 and 6 (`rec[5] = coupon_id`, `rec[6] = deal_id`), so prepending
            # would silently shift those onto line_total. Appending keeps every
            # existing index — and its test (test_promo_linkage) — exactly where
            # it was.
            item_recs.append([txn_id, line['product_id'], qty, unit_price,
                              discount_c / 100.0, None, None, net_c / 100.0,
                              line['parent_item_id']])
        subtotal = subtotal_c / 100.0

        # Apply a coupon to the whole transaction (loyalty members only).
        # Scope is resolved FIRST: a "10% off produce" coupon rung on a basket
        # with no produce is not a redemption, and a saving that cannot reach a
        # line is exactly the unattributable money this card removes.
        coupon_savings = 0.0
        coupon = None
        coupon_scope: List[int] = []
        loyalty_eng = getattr(scenario, 'loyalty_engagement_modifier', 1.0)
        if (member_id and active_coupons and random.random() <
                cfg.coupons.coupon_use_rate * scenario.coupon_multiplier * loyalty_eng):
            coupon = random.choice(active_coupons)
            coupon_scope = _promo_line_indices(cart, coupon, 'coupon')
            scoped_c = _line_room_cents(item_recs, coupon_scope)
            if scoped_c > 0:
                # The saving is computed against the coupon's OWN scope, not the
                # whole basket: a percentage off produce must not discount the
                # beer, and pro-rating a basket-wide figure onto the produce
                # lines would write a discount larger than its own terms.
                scoped_value = scoped_c / 100.0
                if coupon['coupon_type'] == 'percent_off':
                    coupon_savings = round(
                        scoped_value * coupon['discount_value'] * scenario.coupon_multiplier, 2)
                elif coupon['coupon_type'] == 'dollar_off':
                    coupon_savings = round(
                        min(scoped_value, coupon['discount_value'] * scenario.coupon_multiplier), 2)
            if coupon_savings < 0.01:
                # A redemption worth nothing is not recorded. A `bogo` coupon
                # carries no line amount, and a cents-level saving would leave a
                # coupon-tagged line at discount = 0 — the defect this card is
                # about.
                coupon, coupon_savings, coupon_scope = None, 0.0, []

        # Apply a combo deal
        deal_savings = 0.0
        deal = None
        deal_scope: List[int] = []
        if active_deals and random.random() < cfg.combo_deals.combo_use_rate:
            candidate = random.choice(active_deals)
            scope = _promo_line_indices(cart, candidate, 'deal')
            if len(scope) >= candidate['trigger_qty']:
                # Saving = sum of trigger_qty items minus deal_price. Priced
                # off the price OF RECORD (t_08deeddf): comparing a deal
                # against the pre-ad shelf price would book a saving the
                # customer never received, and `mart_promotion_effectiveness`
                # would credit the deal for the weekly ad's discount.
                trigger = sorted(scope,
                                 key=lambda i: _price_of(cart[i], price_record),
                                 reverse=True)[:candidate['trigger_qty']]
                original = sum(_price_of(cart[i], price_record) for i in trigger)
                # Never book more than the lines it applies to can absorb.
                saving = min(max(0.0, round(original - candidate['deal_price'], 2)),
                             _line_room_cents(item_recs, scope) / 100.0)
                if saving >= 0.01:
                    deal, deal_savings, deal_scope = candidate, round(saving, 2), scope

        # Coupons and combo deals are computed independently and can STACK
        # past the subtotal (seen 2026-08-24/25 in prod: 2 rush_hour txns with
        # coupon+deal > subtotal). Floor the combined discounts so the pre-tax
        # total is never negative: coupons take precedence, deal savings are
        # reduced to whatever room remains. Previously the max(0.01, ...)
        # clamp below silently absorbed this, which broke dbt's
        # assert_e2e_revenue_consistency formula check.
        if coupon_savings > subtotal - 0.01:
            coupon_savings = max(0.0, round(subtotal - 0.01, 2))
            if coupon_savings < 0.01:
                coupon, coupon_savings, coupon_scope = None, 0.0, []
        max_deal_savings = round(subtotal - coupon_savings - 0.01, 2)
        if deal_savings > max_deal_savings:
            deal_savings = max(0.0, max_deal_savings)
            if deal_savings < 0.01:
                deal, deal_savings, deal_scope = None, 0.0, []

        # Put the promo money on the lines, and book on the header exactly what
        # landed — `_apply_line_discount` returns the amount it could place, so
        # `sum(discount) = coupon_savings + deal_savings` (to the cent) for
        # every transaction, and `sum(line_total) = subtotal - coupon - deal`.
        if coupon is not None and coupon_savings:
            coupon_savings = _apply_line_discount(
                item_recs, coupon_scope, coupon_savings,
                coupon_id=coupon['coupon_id'])
            if coupon_savings <= 0.0:
                coupon = None
        if deal is not None and deal_savings:
            deal_savings = _apply_line_discount(
                item_recs, deal_scope, deal_savings, deal_id=deal['deal_id'])
            if deal_savings <= 0.0:
                deal = None

        # Only a redemption that reached a line item counts as a use — which is
        # now every redemption the header records, since the money cannot be
        # booked without a line to carry it.
        if coupon is not None:
            cid = coupon['coupon_id']
            coupon_uses[cid] = coupon_uses.get(cid, 0) + 1

        total_before_tax = max(0.01, round(subtotal - coupon_savings - deal_savings, 2))
        tax = round(total_before_tax * cfg.pricing.tax_rate, 2)
        total = round(total_before_tax + tax, 2)

        methods = PAYMENT_METHODS if member_id else [m for m in PAYMENT_METHODS if m != 'loyalty_points']
        weights = PAYMENT_WEIGHTS if member_id else PAYMENT_WEIGHTS[:-1]
        payment = random.choices(methods, weights=weights[:len(methods)])[0]

        txn_records.append((
            txn_id, loc['location_id'], employee_id, member_id,
            simulation_dt, subtotal, coupon_savings, deal_savings, tax, total,
            payment, scenario.scenario_tag
        ))
        # Update item_recs with txn_id (already has it in first position)
        item_records.extend(item_recs)
        depletion_info.append({
            'transaction_id': txn_id,
            'items': [{'product_id': line['product_id'],
                       'quantity': line['quantity']} for line in demand_lines],
        })

        if random.random() < cfg.loyalty.signup_rate:
            first, last = fake.first_name(), fake.last_name()
            email = f"{first.lower()}.{last.lower()}{random.randint(1, 9999)}@email.com"
            new_members.append((first, last, email,
                                 fake.numerify('(###) ###-####'),
                                 simulation_dt.date(), 0, 'bronze'))

    with conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO pos.transactions
                (transaction_id, location_id, employee_id, member_id,
                 transaction_dt, subtotal, coupon_savings, deal_savings, tax, total,
                 payment_method, scenario_tag)
            VALUES %s
        """, txn_records,
        template="(%s::uuid,%s::uuid,%s::uuid,%s::uuid,%s,%s,%s,%s,%s,%s,%s,%s)")

        execute_values(cur, """
            INSERT INTO pos.transaction_items
                (transaction_id, product_id, quantity, unit_price, discount,
                 coupon_id, deal_id, line_total, item_id)
            VALUES %s
        """, item_records,
        template="(%s::uuid,%s::uuid,%s,%s,%s,%s::uuid,%s::uuid,%s,%s::uuid)")

        if new_members:
            execute_values(cur, """
                INSERT INTO pos.loyalty_members
                    (first_name, last_name, email, phone, signup_date, points_balance, tier)
                VALUES %s ON CONFLICT (email) DO NOTHING
            """, new_members)

        # Counter for the redemptions this batch attributed, so the API's
        # uses_count is current rather than waiting for the next reconcile.
        # One statement per touched coupon (the promo set is a handful of
        # rows), and reconcile_promotions() still recomputes the absolute value
        # from the items table, so any drift from a regenerated day self-heals.
        for coupon_id, uses in coupon_uses.items():
            cur.execute(
                "UPDATE pos.coupons SET uses_count = uses_count + %s "
                "WHERE coupon_id = %s::uuid",
                (uses, coupon_id),
            )

    conn.commit()

    # Record loyalty point transactions and update tiers (outside the main insert)
    if txn_records:
        _record_loyalty_points(conn, txn_records, cfg, scenario)

    return depletion_info


# ---------------------------------------------------------------------------
# Loyalty points: earning, redeeming, tiers
# ---------------------------------------------------------------------------

# Tier thresholds: minimum points_balance to reach each tier
TIER_THRESHOLDS = {'bronze': 0, 'silver': 500, 'gold': 2000, 'platinum': 5000}
TIER_ORDER      = ['bronze', 'silver', 'gold', 'platinum']

# A member spends points at 100 points = $1 of basket. A program law, like
# TIER_THRESHOLDS, rather than an operator preference — which is why it lives
# here and not in config.yaml. It is half of what bounds a redemption: nobody
# pays for a $4 basket with 5,000 points.
REDEMPTION_POINTS_PER_DOLLAR = 100
# Redemptions are drawn in whole 100-point increments; a fraction of a point
# redemption is a ledger row no real program writes.
REDEMPTION_POINT_STEP = 100


def _draw_redemption(cfg: Config, scenario, transaction_total: float,
                     available: int) -> int:
    """Points this ticket spends, or 0 for the vast majority of them.

    Bounded three ways, and the bound that matters is the balance:

    * `loyalty.redemption_rate` × the scenario's `loyalty_redemption_modifier`
      — a few percent of member tickets by default, and the lever the
      `redemption_rush` scenario pulls for the A/B harness;
    * never more than `available`, the member's balance at this exact point in
      the ledger, so `balance_after` can never go negative;
    * never more than the ticket is worth (100 points = $1) and never more
      than `loyalty.redemption_points_max`.

    Returns 0 when the balance is below `loyalty.redemption_points_min`: a
    member who cannot afford the smallest redemption simply pays as usual.
    """
    floor = max(1, int(cfg.loyalty.redemption_points_min))
    if available < floor:
        return 0
    rate = (float(cfg.loyalty.redemption_rate)
            * float(getattr(scenario, 'loyalty_redemption_modifier', 1.0) or 1.0))
    if rate <= 0 or random.random() >= rate:
        return 0
    affordable = min(
        int(available),
        int(transaction_total * REDEMPTION_POINTS_PER_DOLLAR),
        int(cfg.loyalty.redemption_points_max),
    )
    steps = affordable // REDEMPTION_POINT_STEP
    if steps < 1:
        return 0
    floor_steps = max(1, floor // REDEMPTION_POINT_STEP)
    return random.randint(min(floor_steps, steps), steps) * REDEMPTION_POINT_STEP


# ---------------------------------------------------------------------------
# The loyalty ledger's chain (t_4df9f782)
# ---------------------------------------------------------------------------
#
# `pos.loyalty_point_transactions` carries no timestamp of its own: a row's
# INSTANT is its parent transaction's `transaction_dt`, and an opening-balance
# row (`reason = 'bonus'`, `transaction_id IS NULL`, written by
# `seed_loyalty_members`) precedes every transaction — it is pre-history, not
# "later than everything", which is why the instant coalesces to `-infinity`.
#
# `(instant, pt_id)` is the ledger's ONE canonical order, and two properties
# follow from it:
#
#     balance_after(row) == SUM(points_earned - points_redeemed) over that
#                           member's rows at or before it, and never negative.
#
# HARD-40 asserts the sign, HARD-42 the chain. `_record_loyalty_points` writes
# the chain forward, `settle_loyalty_ledger` re-derives it over a window it did
# not write — which is what a FORCED BACKFILL needs: the clear deletes one
# day's rows, so every row AFTER that day was funded by points that no longer
# exist.

# The instant of a ledger row. `-infinity` for an opening balance: a row that
# names no transaction is older than every transaction by definition.
_LOYALTY_INSTANT = "COALESCE(t.transaction_dt, TIMESTAMPTZ '-infinity')"

# What a member holds STRICTLY BEFORE `since`. This is the only anchor a writer
# may spend against — a whole-ledger SUM is what let a replayed day inherit a
# balance funded by rows written later (t_4df9f782).
_LOYALTY_ANCHOR_SQL = f"""
    SELECT lpt.member_id,
           COALESCE(SUM(lpt.points_earned - lpt.points_redeemed)::INT, 0) AS committed
    FROM pos.loyalty_point_transactions lpt
    LEFT JOIN pos.transactions t ON t.transaction_id = lpt.transaction_id
    WHERE lpt.member_id = ANY(%(members)s::uuid[])
      AND {_LOYALTY_INSTANT} < %(since)s::timestamptz
    GROUP BY lpt.member_id
"""

# Re-derive `balance_after` for every row at or after `since`, seeded with the
# anchor, in the canonical order. Set-based on purpose: one window function
# over the affected slice, not a row-by-row walk.
_LOYALTY_CHAIN_SQL = f"""
    WITH scoped AS (
        SELECT lpt.pt_id, lpt.member_id,
               lpt.points_earned - lpt.points_redeemed AS net,
               {_LOYALTY_INSTANT} AS instant,
               lpt.balance_after
        FROM pos.loyalty_point_transactions lpt
        LEFT JOIN pos.transactions t ON t.transaction_id = lpt.transaction_id
        WHERE {_LOYALTY_INSTANT} >= %(since)s::timestamptz
          AND (%(members)s::uuid[] IS NULL
               OR lpt.member_id = ANY(%(members)s::uuid[]))
    ), anchored AS (
        SELECT s.*, COALESCE(a.base, 0) AS base
        FROM scoped s
        LEFT JOIN (
            SELECT lpt.member_id,
                   SUM(lpt.points_earned - lpt.points_redeemed) AS base
            FROM pos.loyalty_point_transactions lpt
            LEFT JOIN pos.transactions t ON t.transaction_id = lpt.transaction_id
            WHERE {_LOYALTY_INSTANT} < %(since)s::timestamptz
              AND (%(members)s::uuid[] IS NULL
                   OR lpt.member_id = ANY(%(members)s::uuid[]))
            GROUP BY lpt.member_id
        ) a ON a.member_id = s.member_id
    ), chain AS (
        SELECT pt_id,
               base + SUM(net) OVER (
                   PARTITION BY member_id ORDER BY instant, pt_id
                   ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS balance_after
        FROM anchored
    )
    UPDATE pos.loyalty_point_transactions lpt
    SET balance_after = c.balance_after
    FROM chain c
    WHERE lpt.pt_id = c.pt_id
      AND lpt.balance_after <> c.balance_after
"""

# Members whose chain the re-derivation left below zero: the rows to walk.
_LOYALTY_NEGATIVE_SQL = f"""
    SELECT DISTINCT lpt.member_id
    FROM pos.loyalty_point_transactions lpt
    LEFT JOIN pos.transactions t ON t.transaction_id = lpt.transaction_id
    WHERE {_LOYALTY_INSTANT} >= %(since)s::timestamptz
      AND (%(members)s::uuid[] IS NULL
           OR lpt.member_id = ANY(%(members)s::uuid[]))
      AND lpt.balance_after < 0
"""

_LOYALTY_MEMBER_ROWS_SQL = f"""
    SELECT lpt.pt_id, lpt.points_earned, lpt.points_redeemed, lpt.balance_after
    FROM pos.loyalty_point_transactions lpt
    LEFT JOIN pos.transactions t ON t.transaction_id = lpt.transaction_id
    WHERE lpt.member_id = %(member)s::uuid
      AND {_LOYALTY_INSTANT} >= %(since)s::timestamptz
    ORDER BY {_LOYALTY_INSTANT}, lpt.pt_id
"""

# `points_balance` is DERIVED, not state: it is the end of the member's own
# ledger chain. Recomputed at the end of a pass so a replayed window cannot
# leave it disagreeing with the ledger by the whole of the deleted window.
_LOYALTY_MEMBER_SQL = """
    UPDATE pos.loyalty_members lm
    SET points_balance = t.total, updated_at = NOW()
    FROM (
        SELECT lm2.member_id,
               COALESCE(SUM(lpt.points_earned - lpt.points_redeemed)::INT, 0) AS total
        FROM pos.loyalty_members lm2
        LEFT JOIN pos.loyalty_point_transactions lpt
               ON lpt.member_id = lm2.member_id
        WHERE (%(members)s::uuid[] IS NULL
               OR lm2.member_id = ANY(%(members)s::uuid[]))
        GROUP BY lm2.member_id
    ) t
    WHERE lm.member_id = t.member_id
      AND lm.points_balance <> t.total
    RETURNING lm.member_id, lm.tier, lm.points_balance
"""


def _tier_for(balance: int) -> str:
    """The tier a balance has EARNED."""
    for tier in reversed(TIER_ORDER):
        if balance >= TIER_THRESHOLDS[tier]:
            return tier
    return 'bronze'


def _raise_tier(current: str, balance: int) -> str:
    """`current`, or the tier `balance` earns — never a demotion.

    A program that takes points back does not take the tier back, and a
    re-derived (lower) balance must not either: that is the rule the old inline
    threshold comparison in `_record_loyalty_points` encoded.
    """
    current = current or 'bronze'
    earned = _tier_for(balance)
    if TIER_THRESHOLDS.get(earned, 0) <= TIER_THRESHOLDS.get(current, 0):
        return current
    return earned


def _ordered_pt_ids(count: int) -> List[UUID]:
    """`count` pt_ids whose ASCENDING order is the order they are handed out.

    The DDL defaults `pt_id` to `gen_random_uuid()`, so sorting a member's
    same-instant rows by it sorts them by a random number — and then the chain
    on disk is a permutation of the chain the writer computed, which no later
    re-derivation can reproduce and data-lab's
    `assert_loyalty_points_balance` cannot read. Keep the 96 random high bits
    (uniqueness across batches, so a later batch never sorts below an earlier
    one) and count in the low 32: `(instant, pt_id)` becomes
    `(instant, write order)`, so a redemption written before its ticket's earn
    sorts before it.
    """
    base = uuid4().int & ~0xFFFFFFFF
    return [UUID(int=base | i) for i in range(count)]


def _clamp_unfundable_redemptions(conn, member_ids: List[str], since) -> int:
    """Cut back every redemption the re-derived chain cannot fund.

    A forced backfill of a window NARROWER than a member's history re-draws the
    window's earnings from new random baskets, so the rows written AFTER the
    window were funded by points that were just replaced. The redemption amount
    is the part that is now wrong — reduce it to what the chain affords, so
    `balance_after` stays a real balance instead of going negative (the defect
    HARD-40 caught: 0 offenders on one pass, 11 after a narrow replay).

    Sequential by nature (a clamped redemption moves every later balance), so
    this walks the members the set-based pass flagged — normally none at all.
    """
    reduced = 0
    updates = []
    for member_id in member_ids:
        params = {'since': since, 'members': [member_id], 'member': member_id}
        with conn.cursor() as cur:
            cur.execute(_LOYALTY_ANCHOR_SQL, params)
            row = cur.fetchone()
            running = int(row[1]) if row else 0
            cur.execute(_LOYALTY_MEMBER_ROWS_SQL, params)
            rows = cur.fetchall()
        for pt_id, earned, redeemed, old_balance in rows:
            before = running
            spent = redeemed
            if redeemed > before:
                spent = before
                reduced += 1
            running = before + earned - spent
            if running != old_balance or spent != redeemed:
                updates.append((str(pt_id), running, spent))
    if updates:
        with conn.cursor() as cur:
            execute_values(cur, """
                UPDATE pos.loyalty_point_transactions lpt
                SET balance_after = v.balance_after, points_redeemed = v.redeemed
                FROM (VALUES %s) AS v(pt_id, balance_after, redeemed)
                WHERE lpt.pt_id = v.pt_id::uuid
            """, updates, template="(%s::uuid,%s,%s)")
    return reduced


def settle_loyalty_ledger(conn, since, member_ids=None) -> Dict[str, int]:
    """Re-derive the loyalty chain from `since` and make the member columns agree.

    Three steps, in this order, because each depends on the one before:

    1. `balance_after` of every row at or after `since` = the anchor (what the
       member held strictly before `since`) plus the running sum in canonical
       order. This is what repairs the tail of a member history when an earlier
       window was cleared: those rows keep their amounts, and their balance is
       re-derived from the rows that survived.
    2. a redemption the new chain cannot fund is cut back to what it can (step
       1 leaves it negative, which is not a balance at all); see
       `_clamp_unfundable_redemptions`.
    3. `pos.loyalty_members.points_balance` = the end of the chain, and the
       tier is raised to match — never lowered.

    `member_ids=None` settles every member with a row at or after `since`; pass
    a list for the members a single batch just wrote (that is what keeps a
    forward tick free — its tail is empty, so the pass changes nothing).

    Idempotent. Callers: `_record_loyalty_points` (one batch) and
    `run_backfill` (a whole pass, which is what covers a member whose rows in
    the replayed window were deleted and never re-written).
    """
    members = None if member_ids is None else sorted({str(m) for m in member_ids})
    stats = {'rows_rechained': 0, 'redemptions_reduced': 0,
             'members_rebalanced': 0, 'tier_changes': 0}
    if members is not None and not members:
        return stats
    params = {'since': since, 'members': members}

    with conn.cursor() as cur:
        cur.execute(_LOYALTY_CHAIN_SQL, params)
        # `rowcount` is telemetry, not correctness: a stub cursor that does not
        # model it must not take the tick loop down (a real cursor always has it).
        stats['rows_rechained'] = max(0, getattr(cur, 'rowcount', 0) or 0)
        cur.execute(_LOYALTY_NEGATIVE_SQL, params)
        negative_members = [str(r[0]) for r in cur.fetchall()]

    if negative_members:
        stats['redemptions_reduced'] = _clamp_unfundable_redemptions(
            conn, negative_members, since)

    with conn.cursor() as cur:
        cur.execute(_LOYALTY_MEMBER_SQL, params)
        rebalanced = cur.fetchall()
        stats['members_rebalanced'] = len(rebalanced)
        tier_rows = []
        for member_id, tier, balance in rebalanced:
            wanted = _raise_tier(tier, int(balance or 0))
            if wanted != tier:
                tier_rows.append((str(member_id), wanted))
        if tier_rows:
            execute_values(cur, """
                UPDATE pos.loyalty_members lm
                SET tier = v.tier, updated_at = NOW()
                FROM (VALUES %s) AS v(member_id, tier)
                WHERE lm.member_id = v.member_id::uuid
            """, tier_rows, template="(%s::uuid,%s)")
            stats['tier_changes'] = len(tier_rows)
    conn.commit()
    return stats


# --------------------------------------------------------------------------- #
# The published source-side re-derive (t_fc63e4f3)
# --------------------------------------------------------------------------- #
# `balance_after` (HARD-42) and `pos.loyalty_members.points_balance` (HARD-43)
# are DERIVED from a member's whole chain, and until this card only the batch
# writer above could re-derive them — for the members a batch happened to touch.
# An external pruner therefore could not delete a ledger row without stranding a
# PERMANENT drift: delete a member's OLDEST row and every survivor is wrong by
# that row's net, which is a legitimate PREFIX — the survivors stay
# pairwise-perfect, so no step/chain-suffix assertion can see it (data-lab's
# `assert_loyalty_points_balance` carves out each member's first surviving row
# by construction). Measured by data-lab on dev/106, 2026-12-07: one 42-point
# row took HARD-42 from 0 to 76 offenders on one member and HARD-43 to 1 member
# (`points_balance` 4,940 vs a ledger total of 4,898).
#
# data-lab responded by HOLDING the relation at the source (`SOURCE_HELD`,
# data-lab 6e55c7d) — never pruning it, at any grain or window — while the EDW's
# raw copy is still pruned. The hold is correct but unbounded, because
# `control.generator_contract.min_source_retention_days` still advertised the
# delete as supported for every relation.
#
# `pos.rechain_loyalty_ledger(member_ids uuid[])` is the missing half: delete
# the rows, call this for the members the delete touched (in the same
# transaction), and HARD-40/42/43 are green again. It is the
# `scripts/fix_loyalty_balance_after_source.sql` closed form — the same walk
# `settle_loyalty_ledger` does, including the unfundable-redemption clamp —
# restricted to a member set, so a handful of members costs a handful of rows.
#
# THREE COPIES OF THIS DDL, ONE GATE. Here (the installation path for a
# dev-stack volume that predates the card, via
# `ensure_loyalty_rechain_function`), `schema.sql` (a fresh bootstrap, and the
# schema-prefix sandbox the tests apply) and
# `standalone/migrations/009_loyalty_rechain.sql` (every boot of the shipped
# image, as `postgres`). `tests/test_loyalty_rechain.py` compares the three
# bodies, so changing one copy without the others fails the suite.
LOYALTY_RECHAIN_DDL = """
CREATE OR REPLACE FUNCTION pos.rechain_loyalty_ledger(member_ids uuid[] DEFAULT NULL)
RETURNS TABLE (rows_rechained integer, redemptions_reduced integer, members_rebalanced integer)
LANGUAGE plpgsql
AS $rechain$
DECLARE
    v_rows    integer := 0;
    v_reduced integer := 0;
    v_members integer := 0;
BEGIN
    -- The chain of every SURVIVING row, from zero, in the ledger's one
    -- canonical order. Closed form of the row-by-row walk in
    -- `settle_loyalty_ledger` / `fix_loyalty_balance_after_source.sql`:
    --     b_i = s_i + GREATEST(0, MAX over j<=i of (earned_j - s_j))
    -- with `s` the running sum of nets and `base` 0 (a re-derive from the rows
    -- that remain). A redemption the chain cannot fund is cut back to what it
    -- can, exactly as `_clamp_unfundable_redemptions` does.
    WITH scoped AS (
        SELECT lpt.pt_id,
               lpt.member_id,
               COALESCE(t.transaction_dt, TIMESTAMPTZ '-infinity') AS instant,
               lpt.points_earned AS earned,
               lpt.points_redeemed AS redeemed,
               lpt.points_earned - lpt.points_redeemed AS net
        FROM pos.loyalty_point_transactions lpt
        LEFT JOIN pos.transactions t ON t.transaction_id = lpt.transaction_id
        WHERE member_ids IS NULL
           OR lpt.member_id = ANY(member_ids)
    ), cum AS (
        SELECT scoped.*,
               SUM(net) OVER w AS running
        FROM scoped
        WINDOW w AS (PARTITION BY member_id ORDER BY instant, pt_id
                     ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
    ), walk AS (
        SELECT cum.*,
               running + GREATEST(0, MAX(earned - running) OVER w) AS balance_after
        FROM cum
        WINDOW w AS (PARTITION BY member_id ORDER BY instant, pt_id
                     ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
    ), fixed AS (
        SELECT walk.*,
               CASE WHEN redeemed = 0 THEN 0
                    ELSE earned + LAG(balance_after, 1, 0) OVER w - balance_after
               END AS redeemed_after
        FROM walk
        WINDOW w AS (PARTITION BY member_id ORDER BY instant, pt_id)
    ), updated AS (
        UPDATE pos.loyalty_point_transactions lpt
        SET balance_after   = fixed.balance_after,
            points_redeemed = fixed.redeemed_after
        FROM fixed
        WHERE lpt.pt_id = fixed.pt_id
          AND (lpt.balance_after <> fixed.balance_after
               OR lpt.points_redeemed <> fixed.redeemed_after)
        RETURNING (fixed.redeemed <> fixed.redeemed_after) AS clamped
    )
    SELECT count(*)::integer,
           (count(*) FILTER (WHERE clamped))::integer
    INTO v_rows, v_reduced
    FROM updated;

    -- `points_balance` is DERIVED, not state: the member's ledger total, 0 when
    -- no row remains. Driven from `pos.loyalty_members` (LEFT JOIN,
    -- COALESCE(..., 0)) so a member whose rows were ALL deleted is zeroed
    -- rather than skipped — the population bug
    -- `fix_loyalty_balance_after_source.sql` step 2 had to be taught. `tier` is
    -- deliberately untouched: a delete can only LOWER a balance and the
    -- generator's tier rule is raise-only (`_raise_tier`).
    WITH totals AS (
        SELECT m.member_id,
               COALESCE(SUM(l.points_earned - l.points_redeemed)::integer, 0) AS total
        FROM pos.loyalty_members m
        LEFT JOIN pos.loyalty_point_transactions l ON l.member_id = m.member_id
        WHERE member_ids IS NULL
           OR m.member_id = ANY(member_ids)
        GROUP BY m.member_id
    ), updated AS (
        UPDATE pos.loyalty_members m
        SET points_balance = totals.total,
            updated_at     = NOW()
        FROM totals
        WHERE m.member_id = totals.member_id
          AND m.points_balance <> totals.total
        RETURNING m.member_id
    )
    SELECT count(*)::integer INTO v_members FROM updated;

    rows_rechained      := v_rows;
    redemptions_reduced := v_reduced;
    members_rebalanced  := v_members;
    RETURN NEXT;
    RETURN;
END;
$rechain$;
"""


def ensure_loyalty_rechain_function(conn) -> bool:
    """Install `pos.rechain_loyalty_ledger` on a data dir that predates it.

    Same trap, same remedy as `customers.ensure_tables` and
    `weather.ensure_table`: `schema.sql` only reaches a FRESH bootstrap, so a
    dev-stack bind mount generated before this card has no function, and the
    pruner's documented call would fail `function ... does not exist` at the
    moment it matters. Idempotent and additive — one catalog probe per boot.

    CREATE only when ABSENT, never REPLACE: on the shipped image the function is
    created (and kept current) by `009_loyalty_rechain.sql` as `postgres`, and
    the generator's role is not its owner — a REPLACE from here would raise
    `must be owner of function` and take the boot down for no reason.

    Returns True when it created the function on this call.
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT to_regprocedure('pos.rechain_loyalty_ledger(uuid[])')"
            " IS NOT NULL")
        if cur.fetchone()[0]:
            return False
        cur.execute(LOYALTY_RECHAIN_DDL)
    conn.commit()
    log.info("Installed pos.rechain_loyalty_ledger on a data dir that "
             "predated it (t_fc63e4f3)")
    return True


def rechain_loyalty_ledger(conn, member_ids=None) -> Dict[str, int]:
    """Re-derive the loyalty chain of `member_ids` from the rows that remain.

    THE PUBLISHED SOURCE-SIDE ENTRY POINT for an external pruner. A caller that
    deletes `pos.loyalty_point_transactions` rows (data-lab's
    `apply_retention.py --target source`) must call this for the members the
    delete touched, in the same transaction, or the two derived columns it
    orphaned stay drifted forever. `control.generator_contract` publishes that
    requirement as `source_delete_requires_rederive`; the SQL signature is
    `pos.rechain_loyalty_ledger(member_ids uuid[])` and this wrapper is the
    same call for Python callers (the generator, the tests).

    What it does, in the ledger's one canonical order
    `(COALESCE(t.transaction_dt, '-infinity'), pt_id)`:

    1. `balance_after` of every SURVIVING row of the named members = the running
       sum from zero, with a redemption the chain cannot fund cut back to what
       it can (deleting an opening row lowers every later balance, so a
       redemption that was funded can become unfundable);
    2. `pos.loyalty_members.points_balance` = the member's ledger total, 0 when
       no row remains, and `updated_at` bumped only where it changed.

    `member_ids=None` re-derives EVERY member (a whole-ledger repair); an empty
    list is a no-op. Scoped and set-based: one window pass over the named
    members' rows, so a handful of members is cheap.

    Idempotent — a second call writes nothing (both UPDATEs skip equal rows), so
    it is safe to run on a clean ledger as well as after a delete. The DB
    function runs in the caller's transaction and cannot commit; this wrapper
    commits, like its neighbours in this module.
    """
    members = None if member_ids is None else sorted({str(m) for m in member_ids})
    stats = {'rows_rechained': 0, 'redemptions_reduced': 0,
             'members_rebalanced': 0}
    if members is not None and not members:
        return stats
    with conn.cursor() as cur:
        cur.execute(
            "SELECT rows_rechained, redemptions_reduced, members_rebalanced"
            "  FROM pos.rechain_loyalty_ledger(%(members)s::uuid[])",
            {'members': members})
        row = cur.fetchone()
    conn.commit()
    if row is not None:
        stats = dict(zip(stats, (int(value or 0) for value in row)))
    return stats


def _record_loyalty_points(conn, txn_records: list, cfg: Config,
                           scenario=None) -> None:
    """
    For each transaction that had a loyalty member, earn 1 point per dollar and,
    for `loyalty.redemption_rate` of them, spend points at the till — one
    `pos.loyalty_point_transactions` row per event.

    `balance_after` is the running sum of the member's own ledger rows UP TO the
    row's own instant (t_4df9f782). The anchor is `_LOYALTY_ANCHOR_SQL` — what
    the member held strictly before this batch — plus what this batch has queued
    so far, never a whole-ledger SUM. The old SUM was unbounded in time, so a
    forced backfill of a day that is narrower than a member's history re-derived
    the replayed rows against rows that came later and were funded by the rows
    the clear had just deleted: `balance_after` went negative on the fully
    supported force-backfill path (11 offenders, one member at -399).

    Why both directions exist (t_74280120): the ledger only ever CREDITED —
    534,250 earn rows, zero redemption rows, `sum(points_redeemed) = 0` — so
    `int_loyalty_enriched.points_redeemed`,
    `mart_loyalty_rfm.lifetime_points_redeemed` and both
    redemption-rate marts published 0 or NULL. A points program that never
    pays out is not a program.
    """
    # txn_records cols: txn_id[0], location_id[1], employee_id[2], member_id[3],
    #                   transaction_dt[4], ..., total[9], ...
    member_txns = [(r[0], str(r[3]), float(r[9]), r[4])
                   for r in txn_records if r[3] is not None]
    if not member_txns:
        return
    # One batch is one simulated instant (an hour of realtime ticks, or one
    # backfilled hour) — take the earliest in case a caller ever mixes them.
    batch_instant = min(t[3] for t in member_txns)
    member_ids = sorted({t[1] for t in member_txns})

    with conn.cursor() as cur:
        cur.execute(_LOYALTY_ANCHOR_SQL,
                    {'members': member_ids, 'since': batch_instant})
        anchors = {str(r[0]): int(r[1]) for r in cur.fetchall()}
        cur.execute("SELECT member_id, tier FROM pos.loyalty_members"
                    " WHERE member_id = ANY(%(members)s::uuid[])",
                    {'members': member_ids})
        tiers = {str(r[0]): r[1] for r in cur.fetchall()}

    pt_records = []
    running: Dict[str, int] = {}
    pt_ids = iter(_ordered_pt_ids(len(member_txns) * 2))
    for txn_id, member_id, total, _instant in member_txns:
        if member_id not in tiers:
            continue                  # a card with no member row cannot be posted to
        points_earned = max(0, int(total))
        if points_earned == 0:
            continue

        # The member's balance at this point in the ledger: everything before
        # this instant (the anchor), advanced by the rows this batch has already
        # queued. `running` holds the ABSOLUTE balance, seeded from the anchor
        # on the member's first row — adding the anchor on every row would
        # count it once per ticket.
        available = running.get(member_id)
        if available is None:
            available = anchors.get(member_id, 0)

        # Spend points FIRST, then credit the sale. The shopper pays with
        # points at the till and the purchase credits points afterwards, so
        # the ledger's balance_after chain rises across the pair. That order
        # is load-bearing: data-lab's `assert_loyalty_points_balance` orders
        # same-instant rows by balance_after, and an earn-then-redeem pair
        # reads as a chain break because the redeem row lands lower.
        redeemed = _draw_redemption(cfg, scenario, total, available)
        if redeemed:
            running[member_id] = available - redeemed
            pt_records.append((
                next(pt_ids), member_id, txn_id, 0, redeemed, 'redemption',
                running[member_id],
            ))

        current_tier = tiers[member_id]
        running[member_id] = available + points_earned
        tiers[member_id] = _raise_tier(current_tier, running[member_id])

        pt_records.append((
            next(pt_ids), member_id, txn_id, points_earned, 0,
            'tier_upgrade' if tiers[member_id] != current_tier else 'purchase',
            running[member_id],
        ))

    if pt_records:
        with conn.cursor() as cur:
            execute_values(cur, """
                INSERT INTO pos.loyalty_point_transactions
                    (pt_id, member_id, transaction_id, points_earned,
                     points_redeemed, reason, balance_after)
                VALUES %s
            """, pt_records,
            template="(%s::uuid,%s::uuid,%s::uuid,%s,%s,%s,%s)")
    conn.commit()

    # The chain the batch wrote is authoritative going forward; this settles it
    # (and the rows after it, which a replay of an earlier window may have
    # under-funded) by the same rule. On a forward tick the tail is empty and
    # the arithmetic above already IS the chain, so the pass writes nothing.
    settle_loyalty_ledger(conn, batch_instant, member_ids)


def _promo_line_indices(cart: List[Dict], promo: Dict, kind: str) -> List[int]:
    """Indices (into `cart`, hence into `item_recs`) of the lines a promo covers.

    Mirrors the scope rules used when computing the savings: a product-scoped
    promo covers only that product's lines; a department-scoped promo covers
    every line in that department; a promo with no scope covers the basket.
    Returns positions, not product ids, because the same product can appear on
    two lines and each of them has to carry its own share of the money.
    """
    if kind == 'coupon':
        pid = promo.get('product_id')
        did = promo.get('department_id')
    else:
        pid = promo.get('trigger_product_id')
        did = promo.get('trigger_department_id')
    if pid:
        return [i for i, product in enumerate(cart) if product['product_id'] == pid]
    if did:
        return [i for i, product in enumerate(cart)
                if product.get('department_id') == did]
    return list(range(len(cart)))


# ---------------------------------------------------------------------------
# Price changes
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# The live shelf-price walk (t_e58b4d3a)
# ---------------------------------------------------------------------------
SECONDS_PER_DAY = 86400.0

# Above this expectation the count is drawn from a normal approximation of the
# Poisson instead of the exact product-of-exponentials loop. At 30 the exact
# loop still terminates in ~30 iterations, and the approximation's error is far
# below the sampling noise any single tick carries.
_POISSON_EXACT_LIMIT = 30.0


def expected_price_changes(n_products: int, cfg: Config, sim_seconds: float) -> float:
    """How many SKU price changes a tick covering `sim_seconds` should write.

    THE config contract is per SKU per DAY: `product_price_change_frequency_days`
    says a given SKU changes its shelf price about once every N days. A tick that
    covers `sim_seconds` of simulated time therefore owes

        len(products) / frequency_days * (sim_seconds / 86400)

    changes — on every path. Before this, the code hardcoded
    `ticks_per_day = (24 * 60) / 15` (96 — a 15-minute cadence nothing uses) and,
    having drawn one event, always changed five SKUs. The config therefore
    governed nothing: realtime (2880 ticks/day) over-fired ~34x and a backfill
    (one call per simulated day) under-fired ~19x. The same simulated day wrote
    a different price history depending on which writer produced it, which is
    why test/107 (long realtime) sat at 7.3x `reference_price` while dev/106
    (fresh seed + one day) was at 1.08x.
    """
    if n_products <= 0 or sim_seconds is None or float(sim_seconds) <= 0.0:
        return 0.0
    frequency = float(getattr(cfg.pricing,
                              'product_price_change_frequency_days', 0.0) or 0.0)
    if frequency <= 0.0:
        # A non-positive period means "no price walk at all" rather than a
        # division by zero at 30 s cadence; the demand curve keeps working on
        # whatever prices are on file.
        return 0.0
    return (float(n_products) / frequency) * (float(sim_seconds) / SECONDS_PER_DAY)


def draw_change_count(expected: float, rng=random) -> int:
    """A Poisson draw with mean `expected` — how many SKUs change this tick.

    Poisson, not "always five": the count is what the config implies, so a 30 s
    tick that owes 0.012 changes usually changes none and occasionally one, and a
    backfilled day that owes 35 writes about 35. A *drawn* number also keeps the
    catalogue's changes independent of one another, which is what lets a
    per-SKU elasticity regression tell a product's own price move from the
    market's.
    """
    if expected <= 0.0:
        return 0
    if expected > _POISSON_EXACT_LIMIT:
        return max(0, int(round(rng.gauss(expected, math.sqrt(expected)))))
    limit = math.exp(-expected)
    k, p = 0, 1.0
    while True:
        k += 1
        p *= rng.random()
        if p <= limit:
            return k - 1


def next_shelf_price(price: float, reference: Optional[float], cfg: Config,
                     price_mod: float = 1.0, rng=random) -> float:
    """One mean-reverting step of a SKU's shelf price around its reference.

    The walk is in log space, so a change is a percentage whatever the price:

        log(price/reference) += U(-vol, +vol) * price_mod
        log(price/reference) *= (1 - mean_reversion)

    The draw is symmetric. The old step was `uniform(-0.06, +0.08)` — a **+1 %
    mean per change** — which at ~11 changes a SKU a day compounded to +11 %/day,
    so 22 days put the median SKU at 7.3x `reference_price` with a 60x outlier.

    The reversion term is what makes `reference_price` an anchor rather than a
    birthmark: the ratio is pulled back toward 1.0 (the SKU's everyday shelf
    price) on every change, so it is bounded by the ratio of step size to pull
    instead of growing with the catalogue's age. With the shipped defaults
    (0.06, 0.25) the stationary spread is `vol / sqrt(3 * (1 - (1-k)^2))` ~= 5.2 %
    in log terms: a median ratio of 1.00 and ~95 % of SKUs inside +/-10 %,
    however long the generator has been running. That band is also what the
    demand curve needs — `elasticity.DEMAND_WEIGHT_CLIP` and
    `mart_product_price_elasticity` are both meaningless once `price/reference`
    walks out of it.

    `price_max_ratio` / `price_min_ratio` are a hard stop on top of the walk, not
    the mechanism: a reverting walk never approaches them, so a SKU that does is
    a configuration or arithmetic defect made visible instead of a silent 60x.
    """
    current = float(price)
    pivot = float(reference) if reference else current
    if pivot <= 0.0:
        pivot = max(current, 1.0)

    volatility = abs(float(getattr(cfg.pricing, 'price_change_volatility', 0.0)))
    volatility *= max(float(price_mod), 0.0)
    reversion = min(max(float(getattr(cfg.pricing, 'price_mean_reversion', 0.0)),
                        0.0), 1.0)

    log_ratio = math.log(max(current, 1e-6) / pivot)
    if volatility > 0.0:
        log_ratio += rng.uniform(-volatility, volatility)
    log_ratio *= (1.0 - reversion)

    floor_ratio = max(float(getattr(cfg.pricing, 'price_min_ratio', 0.0)), 1e-6)
    ceiling_ratio = max(float(getattr(cfg.pricing, 'price_max_ratio', 0.0) or 0.0),
                        floor_ratio)
    log_ratio = min(max(log_ratio, math.log(floor_ratio)),
                    math.log(ceiling_ratio))

    # 0.10 is a *cent* floor, not an economics one: a $0.01 SKU times a 5 %
    # step rounds to zero, and `price NUMERIC(8,2)` with a zero price makes the
    # demand ratio undefined.
    return round(max(0.10, pivot * math.exp(log_ratio)), 2)


def maybe_update_product_prices(conn, cfg: Config, products: List[Dict],
                                scenario=None,
                                sim_seconds: Optional[float] = None) -> int:
    """Change a drawn number of product prices, anchored to `reference_price`.

    `sim_seconds` is how much SIMULATED time this tick writes: 30 s for a
    realtime tick at the default cadence, 3600 for one hour of a backfill. It is
    the argument that makes the two paths agree — both are just "how many of the
    catalogue's ~1-change-per-fortnight events fall inside this window" (see
    `expected_price_changes`). It defaults to the configured realtime cadence, so
    a caller that forgets to pass it under-writes history rather than 30x
    over-writing it.

    When `scenario.price_modifier != 1.0` the step SIZE is scaled (e.g.
    inflation_pressure=1.15 → 15 % wider swings), never the direction: the mean
    of the step stays zero, so a scenario cannot restart the runaway drift.

    Returns the number of SKUs changed.
    """
    if not products:
        return 0
    if sim_seconds is None:
        sim_seconds = cfg.generator.tick_interval_seconds
    expected = expected_price_changes(len(products), cfg, sim_seconds)
    count = min(len(products), draw_change_count(expected))
    if count <= 0:
        return 0

    price_mod = 1.0
    if scenario is not None:
        price_mod = getattr(scenario, 'price_modifier', 1.0)

    to_change = random.sample(products, count)
    changed = 0
    with conn.cursor() as cur:
        for p in to_change:
            raw_price = p.get('price')
            if raw_price is None:
                raw_price = p.get('current_price')
            if raw_price is None:
                continue                       # a row with no usable price
            try:
                old_price = float(raw_price)
            except (TypeError, ValueError):
                continue
            if old_price <= 0.0:
                continue
            reference = p.get('reference_price') or old_price
            new_price = next_shelf_price(old_price, reference, cfg, price_mod)
            cur.execute("""
                UPDATE pos.products SET current_price = %s, updated_at = NOW()
                WHERE product_id = %s::uuid
            """, (new_price, p['product_id']))
            cur.execute("""
                INSERT INTO pos.price_history (product_id, old_price, new_price)
                VALUES (%s::uuid, %s, %s)
            """, (p['product_id'], old_price, new_price))
            # `price` and `current_price` are two keys for ONE column
            # (`pos.products.current_price`): `pos`/`online` ring the till from
            # `price`, while `promotions.ensure_current_ad` prices an ad from
            # `current_price`. Moving only one left an ad created on day 10 of a
            # backfill priced off the PASS-START shelf price, and left the till
            # and the online channel quoting different prices for the same SKU
            # in the same hour (t_e58b4d3a).
            p['price'] = new_price
            p['current_price'] = new_price
            changed += 1
    conn.commit()
    return changed

