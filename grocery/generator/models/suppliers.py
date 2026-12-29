"""
Vendors, and the shortage → credit-memo lifecycle (t_57b1a1ab).

WHAT WAS MISSING
----------------
`inv.products.supplier_name` was a free-text string and `lead_time_days` a
static integer; `fulfillment.items` recorded `pick_status = 'short'` and
`transport.receive_delivered_loads` silently EXCLUDED those lines from the
receipt:

    SELECT fi.product_id, fi.quantity_picked
    FROM transport.load_items li
    JOIN fulfillment.items fi ON fi.fulfillment_id = li.fulfillment_id
    WHERE li.load_id = %s::uuid AND fi.pick_status = 'picked'

So a vendor who could not fill a line left no trace: the store's shelf came up
short, nothing recorded it, nobody was blamed, and no money came back. The
ordering → fulfillment → transport → receipt chain was closed and stopped one
step short of the vendor relationship. This module is that step.

WHAT IT DOES NOW
----------------
1. `seed_suppliers` — first-class vendor rows with promised lead time + spread,
   a short-ship rate, credit terms, and (for the DSD vendors) a delivery
   schedule per store. `inv.products.supplier_id` is a real FK.
2. `draw_lead_time_days` — the realised lead time is drawn around the vendor's
   PROMISE, per product per event. This is what makes `lead_time_mean_days` and
   `lead_time_stddev_days` mean something: before, every product had one
   constant integer and there was no promise to be late against.
3. `short_probability_for` — a short is drawn around the VENDOR's rate, so a
   good vendor is genuinely better than a bad one.
4. `record_short_ships` — the receipt-time path: turn the short-picks that
   `receive_delivered_loads` already excluded into `inv.short_ship_events`.
5. `open_credit_memo` / `advance_credit_memos` — the claim and its lifecycle:
   open → submitted → paid | rejected, with expiry against the vendor's claim
   window and a settlement delay drawn from the vendor's payment terms. A claim
   the store decides not to pursue is WRITTEN OFF instead (see
   `WRITE_OFF_REASONS` below); `open` → `written_off` is the only transition the
   schema's `credit_terminal_has_no_vendor_resolution` CHECK allows for it.
6. `generate_dsd_deliveries` — DSD vendors deliver to the shelf on their own
   truck: `inv.dsd_deliveries` + items, stock on hand, and their own short-ship
   → credit path.
7. `advance_vendor_lifecycle` — the vendor wind-down (t_92b4e8b9): a DSD vendor
   can be configured to stand down late in the simulated window. Its delivery
   schedules close first, its old schedules keep receiving its drops for a
   short wind-down, and only then is the supplier row itself deactivated — the
   only way `inv.suppliers.is_active` and
   `inv.supplier_delivery_schedules.is_active` ever become FALSE, and the reason
   `dsd_deliveries_on_inactive_schedule` is measurable on generated data.

PLACEMENT IN THE TICK
---------------------
Short-ships are recorded inside `transport.receive_delivered_loads` (the moment
the load is found short, so the store and the load are both known). Credit-memo
advancement runs AFTER `returns.generate_returns` in the same daily block — the
phase where every other *follow-up* event already runs — so a memo is submitted
and resolved by simulated days, not by ticks. DSD deliveries run in the same
daily block, just before the credit pass, because a DSD line's short-ship is
detected at delivery and must be creditable from the same day.

WHY NOT A BOOLEAN
-----------------
A credit memo gets a table of its own rather than `short_ship_events.is_credited`
because the question a vendor-performance mart answers is not "was it credited"
but "how long did it take to be paid, and did it get paid at all". Those need a
lifecycle with its own timestamps and a terminal state, and a memo that never
resolves is a real finding rather than a missing value.
"""
import hashlib
import logging
import random
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple
from uuid import uuid4

from psycopg2.extras import execute_values

import contract
from config import Config
from models import ordering

log = logging.getLogger(__name__)

# The caller may pass a private `random.Random` (for a deterministic test) or
# nothing at all, in which case the module-level `random` is used so a test's
# `random.seed(...)` governs the draw. Both expose the surface used below, so
# the union is widened the same way `elasticity.RNG` is.
RNG = Any

# Where a shortfall is noticed. A warehouse line is found at the receiving dock;
# a DSD line is found on the shelf when the vendor's truck has been and gone.
DETECTED_RECEIVING = 'receiving'
DETECTED_DSD = 'dsd_delivery'

# Why the vendor did not fill the line. The mix is what decides whether a
# claim is worth filing and whether the vendor pays, so it is drawn per event
# rather than assumed.
# (reason, weight)
SHORT_REASONS = [
    ('warehouse_shortage', 0.40),
    ('out_of_stock', 0.25),
    ('weather_carrier_delay', 0.15),
    ('delivery_missed', 0.12),
    # Ours, not theirs: the goods were picked and then rejected at our dock.
    ('quality_reject', 0.08),
]

# How a vendor answers a claim. Keyed to the reason: our own quality rejection
# is rarely credited, the vendor's own stock-out usually is.
#
# The second element is the text the vendor gives when it DISPUTES the claim,
# and it is not decoration: `rejection_reason` is the only explanation the
# analyst deciding whether to escalate ever gets. So the pairing is a rule, not
# a habit — a profile that can reject (pay_rate < 1.0) must carry the text, and
# one that is always paid must not (a paid row carrying a rejection reason reads
# as both paid and disputed). Three of these five used to reject with NULL,
# which was half of every rejection on a 30-day seed (t_ec78f608).
#
# Enforced in three places on purpose: `_validate_reason_pay_profile` at import
# (the generator will not start with a broken profile), `schema.sql`'s
# `credit_rejected_requires_reason` at the row, and SEMA-31 across a seed.
# (reason -> (pay probability, rejection reason or None))
REASON_PAY_PROFILE = {
    'warehouse_shortage':    (0.92, "Vendor's own warehouse shortage — claim disputed"),
    'out_of_stock':          (0.88, 'Vendor could not restock — claim disputed'),
    'weather_carrier_delay': (0.70, 'Weather / carrier delay — claim disputed'),
    'delivery_missed':       (0.55, 'Delivery window missed — claim disputed'),
    'quality_reject':        (0.30, 'Goods rejected at our dock — claim denied'),
}

# Which short reasons the store does NOT chase, and the memo it writes when it
# passes on the claim (t_92b4e8b9).
#
# `memo_status = 'written_off'` was in the schema CHECK and in the API docs
# from the start, and NOTHING ever wrote it: `advance_credit_memos` had only
# open→submitted, open→expired and submitted→paid|rejected, so
# `mart_vendor_performance.memos_written_off` counted a state the source could
# not produce and read 0 on every dataset (671 memos on pr-1, 0 written off).
#
# A `quality_reject` is OUR fault — the goods were picked and rejected at our
# own dock — so it is not a claim worth filing with the vendor; the store
# absorbs it. The transition is `open` → `written_off`, and it is the ONLY
# transition the schema allows: `credit_terminal_has_no_vendor_resolution`
# requires a written-off memo to carry neither `submitted_dt` nor `resolved_dt`
# (it was never sent and never answered — it was settled by not paying), and
# data-lab's `assert_credit_memo_timeline_is_coherent` restates the same rule.
# So the rejection path (submitted→rejected→...) can never be written off.
#
# The trigger is the same claim decision that decides submission: when the
# store passes on filing a claim (`credit_claim_rate`), a reason in this tuple
# is written off instead of being left open for a later pass. A reason NOT in
# the tuple is left open, exactly as before.
WRITE_OFF_REASONS = ('quality_reject',)


def _validate_reason_pay_profile(profile=None):
    """A profile that can reject must say why; one that is always paid must not.

    Run at import because the alternative is a NULL `rejection_reason` on the
    first dispute after a bad edit — by then the generator is up, the tick has
    written the row, and the only thing that notices is a mart nobody is
    reading yet (t_ec78f608). A profile whose pay rate is 1.0 has nothing to
    explain, so carrying text there is the opposite mistake and equally caught:
    `rejection_reason` sits next to `memo_status` in an aging mart.
    """
    for reason, (pay_rate, rejection) in (profile or REASON_PAY_PROFILE).items():
        if pay_rate < 1.0 and not (rejection or '').strip():
            raise ValueError(
                f'{reason} rejects {100 * (1 - pay_rate):.0f}% of its claims '
                f'but carries no rejection reason ({rejection!r})')
        if pay_rate >= 1.0 and rejection is not None:
            raise ValueError(
                f'{reason} is always paid but carries the rejection text '
                f'{rejection!r}')


_validate_reason_pay_profile()

# Resolved by whom, for the paid / rejected pair.
RESOLVER_VENDOR = 'vendor'
RESOLVER_STORE = 'store'

# Row templates for the batched writes, named so a test can assert each one has
# exactly as many slots as its INSERT has columns and its row tuple has fields.
# (The stockout template in `inventory` shipped with 11 placeholders for 12
# columns and only failed on the first tick whose shelf ran short — found by the
# wipe+reseed probe, t_959cd040. Same class of bug, same guard.)
SHORT_SHIP_ROW_TEMPLATE = (
    "(%s::uuid,%s::uuid,%s::uuid,%s::uuid,%s::uuid,"
    "%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
)
# No credit-memo template: a memo is written by a single-row `cur.execute` with
# named columns and `RETURNING`, because the caller needs the new id to link
# the next lifecycle step to it. An execute_values template would be a constant
# nothing reads.
DSD_DELIVERY_ROW_TEMPLATE = (
    "(%s::uuid,%s::uuid,%s::uuid,%s::uuid,%s,%s,%s::time,%s,%s,%s)"
)
DSD_ITEM_ROW_TEMPLATE = "(%s::uuid,%s::uuid,%s,%s,%s)"

# One slot per column of the INSERT each template feeds. These counts are the
# parity guard's other half (the tests assert slots == count AND that the row
# tuple `record_short_ships` builds has exactly `count` fields), because a
# template with one slot fewer than the row tuple has fields is invisible until
# a real short-ship fires — which is how the stockout template in `inventory`
# shipped with 11 placeholders for 12 columns and only failed on the first tick
# whose shelf ran short (t_959cd040). A short-ship is far rarer than a stockout,
# so a mismatch here would have stayed dark for weeks.
#
# Each count matches the INSERT it feeds:
#   short_ship_events  16 columns   dsd_deliveries  10 columns
#   dsd_delivery_items  5 columns
SHORT_SHIP_COLUMN_COUNT = 16
DSD_DELIVERY_COLUMN_COUNT = 10
DSD_ITEM_COLUMN_COUNT = 5

# A short-ship cannot fill more than the whole line, and a line below this is
# not worth the paperwork of a claim — the vendor's terms decide that, not us,
# so this is only the floor below which we stop generating a line at all.
MIN_SHORT_UNITS = 1.0


# ---------------------------------------------------------------------------
# The pure laws (no database — testable directly)
# ---------------------------------------------------------------------------

def draw_lead_time_days(vendor: Dict, rng: Optional[RNG] = None) -> int:
    """
    A realised lead time, in whole days, drawn around the vendor's PROMISE.

    `vendor` needs `lead_time_mean_days` and `lead_time_stddev_days`. The
    result is clamped to >= 0 because a gaussian can go negative and a negative
    lead time is not a thing.

    This is the function that makes the two columns worth having. The old model
    shipped `lead_time_days` as one static integer per product, so a
    vendor-performance mart had nothing to compare an actual delivery against —
    the "promise" and the "reality" were the same number by construction. Here
    they are two numbers with a distribution between them, which is the whole
    reason a fill-rate / on-time-delivery mart is possible.
    """
    rng = rng or random
    mean = float(vendor.get('lead_time_mean_days', 2.0) or 0.0)
    stddev = max(0.0, float(vendor.get('lead_time_stddev_days', 0.0) or 0.0))
    if stddev <= 0.0:
        return max(0, int(round(mean)))
    return max(0, int(round(rng.gauss(mean, stddev))))


def short_probability_for(vendor: Dict, cfg: Any,
                          detected_source: str = DETECTED_RECEIVING) -> float:
    """
    P(this line comes up short) for `vendor`, bounded to [0, 1].

    Drawn from the VENDOR's rate rather than a flat 5% for every line, so a
    vendor with `short_ship_rate: 0.15` really is worse than one at 0.04 and a
    fill-rate mart can tell them apart. A DSD line gets the configured bonus on
    top: a vendor truck that misses the window leaves the shelf empty that
    morning, which is the perishable version of the same problem.

    Bounded because a config with a nonsense rate must clamp rather than
    produce `random.random() < 3.0`, which would short 100% of lines without
    anyone noticing the typo.
    """
    rate = float(vendor.get('short_ship_rate') or 0.05)
    if detected_source == DETECTED_DSD:
        rate += float(getattr(cfg.vendors, 'dsd_short_ship_bonus', 0.0) or 0.0)
    return min(1.0, max(0.0, rate))


def draw_short_reason(rng: Optional[RNG] = None) -> str:
    """One reason from the weighted mix."""
    rng = rng or random
    reasons = [r for r, _ in SHORT_REASONS]
    weights = [w for _, w in SHORT_REASONS]
    return rng.choices(reasons, weights=weights, k=1)[0]


def claim_deadline_days(vendor: Dict) -> int:
    """The vendor's claim window, never below one day."""
    try:
        window = int(vendor.get('credit_window_days', 14) or 0)
    except (TypeError, ValueError):
        window = 14
    return max(1, window)


def settlement_days(vendor: Dict, rng: Optional[RNG] = None) -> int:
    """
    Days from a submitted claim to the vendor paying it.

    Drawn from the vendor's own terms (mean + stddev). The memo lifecycle's
    "days to pay" is then a real distribution whose shape a manager controls
    by editing one vendor's config, rather than a constant this module invented.
    """
    rng = rng or random
    mean = float(vendor.get('credit_settle_mean_days', 10) or 0.0)
    stddev = max(0.0, float(vendor.get('credit_settle_stddev_days', 4) or 0.0))
    if stddev <= 0.0:
        return max(0, int(round(mean)))
    return max(0, int(round(rng.gauss(mean, stddev))))


def short_quantity(requested: float, picked: float,
                   rng: Optional[random.Random] = None) -> float:
    """
    The shortfall on one line, to 3dp (the precision of every quantity column
    here). Never negative and never more than was asked for — the same
    arithmetic `inv.short_ship_events`' CHECK constraints enforce, done in
    Python so the caller can skip a line rather than fail an INSERT.
    """
    return max(0.0, round(float(requested) - float(picked), 3))


def as_naive(dt):
    """
    A timestamp with its tzinfo dropped, for comparing a SIMULATED clock with a
    timestamp that came back from Postgres.

    Every simulated time in this generator is a naive local `datetime`; a
    `TIMESTAMPTZ` column comes back tz-aware (`+00:00`), and Python refuses to
    order the two — `TypeError: can't compare offset-naive and offset-aware
    datetimes`. That is not hypothetical: `advance_credit_memos` compares
    `sim_dt` with `submitted_dt + settlement`, and it raised on the first memo
    that reached the paid stage (measured on a fresh 8-day backfill,
    t_d74d67a3). The book had always been empty, so the comparison never ran —
    one more defect the empty memo book was hiding.

    Dropping tzinfo is right HERE because both sides were written in the same
    session's timezone (the generator writes `submitted_dt` as a naive local
    value and reads it back in that timezone); converting instead would need a
    tz argument this module does not have.
    """
    return dt.replace(tzinfo=None) if getattr(dt, 'tzinfo', None) else dt


def claim_is_filed(short_ship_id: str, claim_rate: float) -> bool:
    """
    Does THIS shortfall get a claim filed, at `claim_rate` over the book?

    The decision is a pure function of the short-ship id, not a coin toss,
    because the same simulated day gets replayed: a backfill re-runs a day whose
    rows exist (a generator that died mid-day), and `random.random()` made the
    claim book depend on how many times a day had been generated — the same
    event claimed on the second pass and not the first. A per-event draw keeps
    `credit_claim_rate` meaning "share of creditable shorts we claim" on every
    seed and every replay.

    Bounded to [0, 1] for the same reason `short_probability_for` clamps: a
    config with `credit_claim_rate: 3.0` must not mean "claim everything"
    without the typo being visible.
    """
    rate = min(1.0, max(0.0, float(claim_rate)))
    if rate >= 1.0:
        return True
    if rate <= 0.0:
        return False
    digest = hashlib.sha256(str(short_ship_id).encode('utf-8')).digest()
    return int.from_bytes(digest[:4], 'big') / float(1 << 32) < rate


def claim_window_days(vendors: Optional[List[Dict]]) -> int:
    """
    How far back a claim can still be filed, in days: the LONGEST claim window
    on the vendor book.

    This is the bounded window the daily claim pass scans. It is derived rather
    than configured because a shortfall older than its own vendor's window can
    no longer be submitted — it would be born expired — so there is nothing
    beyond the longest term to look for, and a separate dial could only ever be
    set wrong (too small silently drops claims, too large re-scans rows that
    cannot produce one).
    """
    windows = [claim_deadline_days(v) for v in (vendors or []) if v]
    return max(windows) if windows else 14


def dsd_delivery_weekdays(per_week: int, rng: Optional[RNG] = None
                          ) -> List[int]:
    """
    The weekdays a DSD vendor visits, chosen without replacement.

    `per_week` is clamped to 0..7 — 0 means "once a week" (a single weekday
    chosen at random), because a vendor that never delivers is a config error,
    not a behaviour worth modelling. Python's weekday is Monday=0, matching the
    `delivery_weekday` CHECK of 0..6.
    """
    rng = rng or random
    try:
        count = int(per_week)
    except (TypeError, ValueError):
        count = 4
    count = max(0, min(7, count))
    if count == 0:
        return [rng.randrange(0, 7)]
    return sorted(rng.sample(range(0, 7), count))


# ---------------------------------------------------------------------------
# Seeding
# ---------------------------------------------------------------------------

def seed_suppliers(conn, cfg: Config) -> List[Dict]:
    """
    Create `inv.suppliers` from `config.vendors`. Idempotent.

    The table is the source of truth once written: re-running with a changed
    config UPDATES the vendor's behaviour columns rather than adding a second
    copy, because a config change must not orphan the products already pointing
    at a supplier_id. Name and code are unique keys, so the update is keyed on
    whichever one the config carries.

    `is_active` IS NOT TOUCHED ON CONFLICT (t_92b4e8b9). It is LIFECYCLE state,
    owned by `advance_vendor_lifecycle` (a retired vendor is deactivated there),
    and reviving it here would undo every retirement on the next container
    start. A row this seed inserts defaults to TRUE; an existing row keeps
    whatever the lifecycle left it at.

    Returns EVERY vendor row — inactive ones included — because the seeding
    path still has to resolve the incumbent vendor of a department whose
    supplier has retired (a list of active vendors only would re-draw that
    department onto another vendor and re-point the whole catalogue).
    """
    entries = [v for v in (cfg.vendors.vendors or []) if v and v.get('name')]
    if not entries:
        log.warning("No vendors configured — inv.suppliers will be empty and "
                    "inv.products.supplier_id stays NULL")
        return []

    rows = []
    for entry in entries:
        rows.append((
            str(entry['name']),
            str(entry.get('code') or _code_for(str(entry['name']))),
            str(entry.get('fulfillment_model') or 'warehouse'),
            float(entry.get('lead_time_mean_days') or 2.0),
            max(0.0, float(entry.get('lead_time_stddev_days') or 0.0)),
            min(1.0, max(0.0, float(entry.get('short_ship_rate') if
                                     entry.get('short_ship_rate') is not None
                                     else 0.05))),
            bool(entry.get('credit_eligible', True)),
            max(1, int(entry.get('credit_window_days') or 14)),
            max(0, int(entry.get('credit_settle_mean_days', 10) or 0)),
            max(0, int(entry.get('credit_settle_stddev_days', 4) or 0)),
        ))

    with conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO inv.suppliers
                (supplier_name, supplier_code, fulfillment_model,
                 lead_time_mean_days, lead_time_stddev_days, short_ship_rate,
                 credit_eligible, credit_window_days,
                 credit_settle_mean_days, credit_settle_stddev_days)
            VALUES %s
            ON CONFLICT (supplier_name) DO UPDATE SET
                supplier_code = EXCLUDED.supplier_code,
                fulfillment_model = EXCLUDED.fulfillment_model,
                lead_time_mean_days = EXCLUDED.lead_time_mean_days,
                lead_time_stddev_days = EXCLUDED.lead_time_stddev_days,
                short_ship_rate = EXCLUDED.short_ship_rate,
                credit_eligible = EXCLUDED.credit_eligible,
                credit_window_days = EXCLUDED.credit_window_days,
                credit_settle_mean_days = EXCLUDED.credit_settle_mean_days,
                credit_settle_stddev_days = EXCLUDED.credit_settle_stddev_days,
                updated_at = NOW()
        """, rows, template=(
            "(%s,%s,%s,%s::numeric,%s::numeric,%s::numeric,%s,%s,%s,%s)"))
    conn.commit()

    vendors = fetch_suppliers(conn, include_inactive=True)
    log.info("Seeded %d vendors (%d DSD, %d inactive)", len(vendors),
             sum(1 for v in vendors if v['fulfillment_model'] == 'dsd'),
             sum(1 for v in vendors if not v.get('is_active', True)))
    return vendors


def _code_for(name: str) -> str:
    """A vendor code from its name when the config does not carry one."""
    letters = ''.join(ch for ch in name.upper() if ch.isalnum())
    return (letters[:8] or 'VEN').upper()


def fetch_suppliers(conn, include_inactive: bool = False) -> List[Dict]:
    """
    Vendors, with every column the inbound path draws from.

    One read per seed / per daily pass — not one per line — so a 500-SKU
    backfill day is not 500 lookups.

    Default is ACTIVE ONLY — what the inbound path (receiving short-ships,
    product→vendor attribution) must see, because a retired vendor's SKUs are
    nobody's DSD channel any more. The vendor phase asks for
    `include_inactive=True` so it can still see the vendor behind a wind-down
    schedule it is delivering against (t_92b4e8b9).
    """
    where = "" if include_inactive else "WHERE is_active"
    with conn.cursor() as cur:
        cur.execute(f"""
            SELECT supplier_id::text, supplier_name, supplier_code,
                   fulfillment_model, lead_time_mean_days,
                   lead_time_stddev_days, short_ship_rate, credit_eligible,
                   credit_window_days, credit_settle_mean_days,
                   credit_settle_stddev_days, is_active
            FROM inv.suppliers
            {where}
            ORDER BY supplier_name
        """)
        columns = ['supplier_id', 'supplier_name', 'supplier_code',
                   'fulfillment_model', 'lead_time_mean_days',
                   'lead_time_stddev_days', 'short_ship_rate',
                   'credit_eligible', 'credit_window_days',
                   'credit_settle_mean_days', 'credit_settle_stddev_days',
                   'is_active']
        return [dict(zip(columns, row)) for row in cur.fetchall()]


def seed_dsd_schedules(conn, cfg: Config, suppliers: List[Dict],
                       store_locations: List[Dict]) -> int:
    """
    Give every DSD vendor a delivery schedule at every store.

    Which weekdays is drawn once per (vendor, store) and then stored, so the
    schedule is stable across ticks and across a restart — a schedule that
    changed every boot would make "did the vendor deliver on schedule?"
    unanswerable, which is the only question a delivery schedule exists to
    answer. Idempotent on (supplier, location, weekday).

    A retired vendor (`is_active = FALSE`) gets no NEW schedules — its old rows
    stay on disk for its wind-down and for the delivery history that points at
    them.
    """
    dsd = [s for s in suppliers if s['fulfillment_model'] == 'dsd'
           and s.get('is_active', True)]
    if not dsd or not store_locations:
        return 0

    records = []
    for vendor in dsd:
        for store in store_locations:
            for weekday in dsd_delivery_weekdays(
                    getattr(cfg.vendors, 'dsd_deliveries_per_week', 4)):
                start_hour = random.choice([5, 6, 7, 8])
                records.append((
                    vendor['supplier_id'],
                    store['location_id'],
                    weekday,
                    f'{start_hour:02d}:00:00',
                    f'{start_hour + 2:02d}:00:00',
                ))

    if not records:
        return 0

    with conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO inv.supplier_delivery_schedules
                (supplier_id, location_id, delivery_weekday,
                 delivery_window_start, delivery_window_end)
            VALUES %s
            ON CONFLICT (supplier_id, location_id, delivery_weekday)
            DO NOTHING
        """, records, template="(%s::uuid,%s::uuid,%s,%s::time,%s::time)")
    conn.commit()
    log.info("Seeded %d DSD delivery schedules", len(records))
    return len(records)


# ---------------------------------------------------------------------------
# Vendor wind-down (t_92b4e8b9)
# ---------------------------------------------------------------------------
# WHY THIS EXISTS
# ---------------
# `inv.suppliers.is_active` and `inv.supplier_delivery_schedules.is_active`
# were both seeded TRUE and nothing ever set either FALSE, so
# `mart.mart_vendor_performance.dsd_deliveries_on_inactive_schedule` — a
# delivery joined to a schedule whose `is_active` is false — could only ever
# read 0 on generated data. The column is a real measure for a vendor that
# retires, so the source has to be able to retire one.
#
# HOW A VENDOR RETIRES
# --------------------
# A vendor's `vendors.vendors[]` config entry may carry two integers:
#
#   retires_after_days   the simulated day, counted from the OLDEST WRITABLE
#                        DAY (`contract.oldest_writable_day` = today minus
#                        `generator.backfill_window_days`), on which the
#                        vendor's delivery schedules are closed.
#   wind_down_days       days after that on which the vendor's truck still
#                        lands against its OLD, now-inactive schedules; the
#                        supplier row itself is deactivated the day after the
#                        wind-down ends.
#
# Both are optional; an entry that omits them never retires, which is every
# vendor's behaviour before this card.
#
# WHY TWO STAGES, IN THIS ORDER
# -----------------------------
# The schedule closes BEFORE the supplier does. While the supplier is still
# `is_active`, `ordering.check_and_create_orders` still treats its SKUs as DSD
# and does not raise a store order for them — so the wind-down drops landing on
# the closed schedule remain the shelf's ONE replenishment channel (t_d59b551f).
# Closing the supplier first would let the warehouse start ordering the same
# SKUs while the old schedule was still delivering: two channels on one shelf.
# The supplier row goes inactive only once the wind-down has ended, at which
# point its SKUs fall back to the warehouse exactly as `ordering.py` already
# anticipates for a deactivated DSD vendor.
#
# The dates are a pure function of (config, backfill window, today) — not of
# row history a retention trim could delete — so a replayed backfill day
# resolves the same closure date and a replay of a pre-retirement day still
# produces that day's DSD deliveries.

def _retirement_policy(entry: Optional[Dict]) -> Optional[Tuple[int, int]]:
    """`(retires_after_days, wind_down_days)` for a config entry, or None.

    A malformed value is ignored rather than raising: a config typo must not
    stop the vendor phase (which is non-raising by design) on every tick.
    """
    if not entry:
        return None
    raw = entry.get('retires_after_days')
    if raw is None:
        return None
    try:
        after = int(raw)
    except (TypeError, ValueError):
        log.warning("Vendor %s: retires_after_days=%r is not an integer — "
                    "ignored", entry.get('name'), raw)
        return None
    if after < 0:
        log.warning("Vendor %s: retires_after_days=%d is negative — ignored",
                    entry.get('name'), after)
        return None
    try:
        down = int(entry.get('wind_down_days') or 0)
    except (TypeError, ValueError):
        down = 0
    return after, max(0, down)


def vendor_config_entry(cfg: Config, *keys: Optional[str]) -> Optional[Dict]:
    """The `vendors.vendors[]` entry for a supplier row, or None.

    Matched on the seeded supplier code first, then on the supplier name, so a
    caller can pass whichever the row it holds carries. The code of an entry
    that omits `code` is derived exactly as `seed_suppliers` derives it.
    """
    wanted = {str(k) for k in keys if k}
    if not wanted:
        return None
    for entry in (getattr(getattr(cfg, 'vendors', None), 'vendors', None) or []):
        if not entry or not entry.get('name'):
            continue
        code = str(entry.get('code') or _code_for(str(entry['name'])))
        if code in wanted or str(entry['name']) in wanted:
            return entry
    return None


def vendor_schedule_closed_on(entry: Optional[Dict], cfg: Config,
                              today: Optional[date] = None) -> Optional[date]:
    """The simulated day the vendor's delivery schedules close, or None."""
    policy = _retirement_policy(entry)
    if policy is None:
        return None
    return (contract.oldest_writable_day(cfg, today)
            + timedelta(days=policy[0]))


def vendor_wind_down_until(entry: Optional[Dict], cfg: Config,
                           today: Optional[date] = None) -> Optional[date]:
    """The last simulated day a closed schedule still receives deliveries."""
    policy = _retirement_policy(entry)
    closed = vendor_schedule_closed_on(entry, cfg, today)
    if policy is None or closed is None:
        return None
    return closed + timedelta(days=policy[1])


def vendor_supplier_inactive_on(entry: Optional[Dict], cfg: Config,
                                today: Optional[date] = None) -> Optional[date]:
    """The simulated day the supplier row itself goes inactive, or None."""
    until = vendor_wind_down_until(entry, cfg, today)
    return None if until is None else until + timedelta(days=1)


def advance_vendor_lifecycle(conn, cfg: Config, sim_dt: datetime,
                             today: Optional[date] = None) -> Dict[str, int]:
    """
    Close the schedule, then the contract, for a vendor that is retiring.

    Runs once per simulated day in the vendor phase, BEFORE the day's drops, so
    a day on which the schedule closes already delivers against the closed one.

    `sim_dt` is the simulated day being advanced. `today` anchors the
    retirement calendar (the contract floor is `today -
    generator.backfill_window_days`); it defaults to the wall-clock day, which
    is what a realtime or backfill run uses. It exists so a test can pin the
    reference day instead of depending on the date the suite happens to run.

    Idempotent: each step is a conditional UPDATE on `is_active`, so a
    replayed day updates nothing it already updated and a retired vendor is
    never revived (the supplier is only ever set FALSE here, and
    `seed_suppliers` no longer touches `is_active` on conflict).

    Returns `{'schedules_closed': n, 'suppliers_retired': m}` — the rows this
    pass flipped, which is 0 on every day that is not a retirement day.
    """
    day = sim_dt.date() if hasattr(sim_dt, 'date') else sim_dt
    counts = {'schedules_closed': 0, 'suppliers_retired': 0}

    with conn.cursor() as cur:
        cur.execute("""
            SELECT supplier_id::text, supplier_code, supplier_name, is_active
            FROM inv.suppliers
            WHERE fulfillment_model = 'dsd'
            ORDER BY supplier_name
        """)
        rows = cur.fetchall()

    for supplier_id, supplier_code, supplier_name, is_active in rows:
        entry = vendor_config_entry(cfg, supplier_code, supplier_name)
        closed_on = vendor_schedule_closed_on(entry, cfg, today)
        until = vendor_wind_down_until(entry, cfg, today)
        if closed_on is None or until is None:
            continue
        with conn.cursor() as cur:
            if day >= closed_on:
                cur.execute("""
                    UPDATE inv.supplier_delivery_schedules
                    SET is_active = FALSE
                    WHERE supplier_id = %s::uuid AND is_active
                """, (supplier_id,))
                counts['schedules_closed'] += cur.rowcount
            if day > until and is_active:
                cur.execute("""
                    UPDATE inv.suppliers
                    SET is_active = FALSE, updated_at = NOW()
                    WHERE supplier_id = %s::uuid AND is_active
                """, (supplier_id,))
                counts['suppliers_retired'] += cur.rowcount
        conn.commit()

    if any(counts.values()):
        log.info("Vendor lifecycle: %d schedule row(s) closed, %d supplier(s) "
                 "retired", counts['schedules_closed'],
                 counts['suppliers_retired'])
    return counts


def _stable_rng(*parts) -> random.Random:
    """
    A private RNG keyed by the DECISION, not by the process.

    `random.choice` off the module-level RNG made the department→vendor map
    depend on when the process happened to start: each boot drew again,
    re-pointed `inv.products.supplier_id`, and left every `short_ship_events`
    row already written against the previous vendor with a supplier that is no
    longer the product's (SEMA-14, t_e57e4397 — 17,412 orphans on dev/106, all
    of them written before the 2026-11-28 re-seed). A stored catalogue property
    has to be reproducible from its inputs, so the draw is keyed by them.
    """
    key = ":".join(str(p) for p in parts)
    return random.Random(
        int(hashlib.sha256(key.encode('utf-8')).hexdigest()[:16], 16))


def _pool_key(pool: List[Dict]) -> str:
    """The stable identity of a vendor pool for the assignment RNG.

    Sorted by code (name when a row carries no code) so the order the catalogue
    rows arrived in is not part of the decision.
    """
    return '|'.join(sorted(str(v.get('supplier_code') or v.get('supplier_name'))
                           for v in pool))


def _seat_departments(pool: List[Dict], departments: List[str],
                      incumbent_by_department: Dict[str, str],
                      by_id: Dict[str, Dict]) -> Dict[str, Dict]:
    """
    Map every department in `departments` to one vendor in `pool` (t_b5339905).

    Two passes:

    1. **The preference.** The incumbent wins when it is legal for the pool
       (what `inv.products` already carries — a restart must read the stored
       decision, not re-draw it; a re-draw orphans the short-ship history
       SEMA-14 measures). Otherwise the department's draw is keyed by the
       department and the pool, so a fresh catalogue is reproducible.

    2. **Every vendor gets a department (t_b5339905).** The per-department
       draw is INDEPENDENT per department, so on the default catalogue both DSD
       departments drew FreshFields Produce and KeHE Distributors — two DSD
       vendors configured, 21 active `inv.supplier_delivery_schedules` rows on
       test/107, zero SKUs and zero `inv.dsd_delivery_items`, so the supplier
       columns downstream of that drop were single-valued by construction. The
       same draw gave McLane Company none of the nine warehouse departments.
       Whenever the catalogue holds at least as many departments as vendors in
       this pool, an empty vendor therefore takes ONE department from the
       vendor holding the most (ties: earliest vendor code; the department
       moved is the first by name, both deterministic). Every vendor that the
       preferences already covered is untouched — on an existing data dir only
       the surplus moves, and re-planning a covered map moves nothing.

    With fewer departments than vendors, coverage is impossible: the
    preferences stand as they always did (a single DSD department is not
    forced off its incumbent because a second DSD vendor exists).
    """
    pool_key = _pool_key(pool)
    preferred: Dict[str, Dict] = {}
    for department in departments:
        incumbent = by_id.get(incumbent_by_department.get(department))
        if incumbent is not None and any(vendor is incumbent for vendor in pool):
            preferred[department] = incumbent
        else:
            preferred[department] = _stable_rng(
                'verisim-vendor-assignment',
                department.strip().lower(),
                pool_key,
            ).choice(pool)

    chosen: Dict[str, Dict] = dict(preferred)
    if len(departments) < len(pool):
        return chosen

    counts = {v['supplier_id']: 0 for v in pool}
    for vendor in chosen.values():
        counts[vendor['supplier_id']] += 1

    # Code order is the tie-break: it is part of the catalogue, not of the
    # process (the pool is already sorted by it, but sorting here keeps the
    # helper safe for a caller that hands over an unsorted list).
    pool_by_code = sorted(pool, key=lambda v: (str(v.get('supplier_code') or ''),
                                               str(v.get('supplier_name') or '')))
    while True:
        empty = [v for v in pool_by_code if counts[v['supplier_id']] == 0]
        if not empty:
            break
        donors = [v for v in pool_by_code if counts[v['supplier_id']] > 1]
        if not donors:
            # Unreachable while sum(counts) == len(departments) >= len(pool):
            # an empty vendor with no multi-department vendor would need more
            # vendors than departments. Bail out instead of looping forever so
            # a malformed caller gets a partial map, not a hung generator.
            log.warning(
                'Cannot give every vendor a department: %d department(s) over '
                '%d vendor(s) left %d vendor(s) empty',
                len(departments), len(pool), len(empty))
            break
        donor = max(donors, key=lambda v: counts[v['supplier_id']])
        moved = sorted(dept for dept, vendor in chosen.items()
                       if vendor['supplier_id'] == donor['supplier_id'])[0]
        target = empty[0]
        chosen[moved] = target
        counts[donor['supplier_id']] -= 1
        counts[target['supplier_id']] += 1
    return chosen


def plan_supplier_assignments(vendors: List[Dict], products: List[Dict],
                              incumbent_by_department: Optional[Dict[str, str]] = None,
                              dsd_departments: Optional[List[str]] = None
                              ) -> Dict[str, Dict]:
    """
    The pure decision behind `seed_supplier_assignments` — no database.

    Returns `{product_id: vendor}`. The rules, in this order:

    1. **The incumbent wins.** If the department's products already point at a
       vendor that is still in the catalogue and still legal for that
       department (DSD departments buy from a DSD vendor, the rest from a
       warehouse vendor), that vendor is re-used verbatim. `inv.products` IS
       the persisted decision, so a restart must read it rather than re-draw it
       — a re-draw is what orphans a short-ship history.
    2. **Otherwise the draw is deterministic.** It is keyed by the department
       and the vendor pool (sorted by code), so a fresh catalogue gets the same
       map on every install and on every boot, and a changed catalogue is the
       only thing that moves it.
    3. **No vendor is left dead (t_b5339905).** Every configured vendor in a
       pool is given at least one department whenever the catalogue holds at
       least as many departments as that pool has vendors — a vendor with a
       delivery schedule and no SKUs never delivers. See `_seat_departments`
       for the repair rule (one department moves from the most-loaded vendor
       to each empty one; a map that already covers every vendor is untouched).

    `incumbent_by_department` maps a department NAME to the `supplier_id` its
    products currently carry (`_fetch_incumbent_vendors` builds it).
    """
    by_model: Dict[str, List[Dict]] = {'warehouse': [], 'dsd': []}
    for vendor in vendors:
        by_model.setdefault(vendor['fulfillment_model'], []).append(vendor)

    # A draw may not depend on the order the catalogue happened to arrive in.
    for pool in by_model.values():
        pool.sort(key=lambda v: (str(v.get('supplier_code') or ''),
                                 str(v.get('supplier_name') or '')))

    dsd_names = {str(d).strip().lower() for d in (dsd_departments or [])}
    incumbent_by_department = incumbent_by_department or {}
    by_id = {vendor['supplier_id']: vendor for vendor in vendors}

    # Resolve every department to the pool that serves it first: coverage has
    # to be decided over the whole pool, or a DSD department falling back to
    # the warehouse pool would be balanced separately from the warehouse
    # departments sharing that same pool.
    depts_by_model: Dict[str, List[str]] = {}
    for department in sorted({str(p.get('department') or '') for p in products}):
        if not department:
            continue
        wants_dsd = department.strip().lower() in dsd_names
        model = 'dsd' if wants_dsd else 'warehouse'
        if not by_model.get(model):
            # No DSD vendor configured for a perishable department: fall back to
            # the warehouse pool rather than leaving those SKUs vendorless.
            model = 'warehouse'
        if not by_model.get(model):
            continue
        depts_by_model.setdefault(model, []).append(department)

    dept_vendor: Dict[str, Dict] = {}
    for model in sorted(depts_by_model):
        dept_vendor.update(_seat_departments(
            by_model[model], sorted(depts_by_model[model]),
            incumbent_by_department, by_id))

    planned: Dict[str, Dict] = {}
    for product in products:
        vendor = dept_vendor.get(str(product.get('department') or ''))
        if vendor:
            planned[str(product['product_id'])] = vendor
    return planned


def _fetch_incumbent_vendors(conn) -> Dict[str, str]:
    """
    The vendor each department's products already point at, modal first.

    Read through `pos.products` because the department lives on the catalogue
    row, not on `inv.products`. `ORDER BY products DESC, supplier_id` makes the
    tie-break deterministic, so a department that is somehow split resolves to
    the same vendor on every boot instead of flip-flopping between them.
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT pd.name, ip.supplier_id::text, count(*) AS products
            FROM inv.products ip
            JOIN pos.products pp ON pp.product_id = ip.product_id
            JOIN pos.departments pd ON pd.department_id = pp.department_id
            WHERE ip.supplier_id IS NOT NULL
              AND pd.name IS NOT NULL
            GROUP BY 1, 2
            ORDER BY 1, 3 DESC, 2
        """)
        incumbent: Dict[str, str] = {}
        for name, supplier_id, _ in cur.fetchall():
            incumbent.setdefault(name, supplier_id)
        return incumbent


def _fetch_product_assignment(conn) -> Dict[str, tuple]:
    """`{product_id: (supplier_id, supplier_name, lead_time_days)}` as stored."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT product_id::text, supplier_id::text,
                   supplier_name, lead_time_days
            FROM inv.products
        """)
        return {row[0]: (row[1], row[2], row[3]) for row in cur.fetchall()}


# The assignment write.
#
# `supplier_assigned_at` is the seam SEMA-14 scopes to: the instant THIS row's
# current vendor became its vendor. It moves only when the statement actually
# re-points `supplier_id` — a lead-time (or denormalised-name) restatement
# rewrites the row and leaves it alone — so restating a promise cannot silently
# narrow the window SEMA-14 checks (t_b6a60132). `updated_at` keeps its ordinary
# meaning: the row was written.
#
# The CASE reads the PRE-update row (all SET expressions see the old tuple), so
# the decision is made per row by the database, against the vendor actually on
# disk — not by a Python-side guess that a future edit could get wrong.
ASSIGN_PRODUCTS_SQL = """
    UPDATE inv.products ip
    SET supplier_id = v.supplier_id,
        supplier_name = v.supplier_name,
        lead_time_days = v.lead_time_days,
        updated_at = NOW(),
        supplier_assigned_at = CASE
            WHEN ip.supplier_id IS DISTINCT FROM v.supplier_id::uuid
            THEN NOW() ELSE ip.supplier_assigned_at END
    FROM (VALUES %s) AS v(supplier_id, supplier_name, lead_time_days, product_id)
    WHERE ip.product_id = v.product_id::uuid
"""


def seed_supplier_assignments(conn, cfg: Config, vendors: List[Dict],
                              products: List[Dict]) -> int:
    """
    Point `inv.products` at a vendor, and set its lead time from that vendor.

    Assignment is by DEPARTMENT, not per product: a real catalogue is bought
    from a handful of vendors, each covering whole departments or the whole
    store. Random-per-product would give a warehouse-supplied department a
    dozen one-off DSD vendors and make every vendor's fill rate statistically
    meaningless.

    A DSD vendor serves a perishable department (Produce, Deli by default); a
    warehouse vendor serves the rest.

    EVERY CONFIGURED VENDOR CARRIES A DEPARTMENT (t_b5339905). The per-
    department draw is independent per department, so two DSD departments could
    both draw the same vendor and leave the other DSD vendor with 21 active
    delivery schedules and zero SKUs — no `inv.dsd_deliveries`, no
    `inv.dsd_delivery_items`, and the supplier columns downstream single-valued
    by construction. `plan_supplier_assignments` now gives every vendor in a
    pool at least one department whenever the catalogue has as many departments
    as that pool has vendors; on an existing data dir only the surplus above a
    covered map moves.

    IDEMPOTENT ACROSS A BOOT (t_e57e4397). The decision is read back from
    `inv.products` and only the rows whose vendor/lead time actually differ are
    written, so a restart is a no-op. It has to be: `inv.short_ship_events`
    records the vendor that failed at the moment of the short, and re-pointing
    the catalogue re-points history's parent without touching history — the
    orphan class SEMA-14 measures.

    TWO TIMESTAMPS, TWO MEANINGS (t_b6a60132). `updated_at` is the ordinary
    row-write clock. `supplier_assigned_at` is when THIS product's current
    vendor was installed: it moves only when the seed actually re-points
    `supplier_id`, never when it restates the promised lead time or the
    denormalised vendor name. That column is the seam SEMA-14 scopes itself to,
    so a lead-time restatement cannot narrow the assertion's window to an empty,
    passing set.

    `inv.products.lead_time_days` is left as the vendor's PROMISED time for that
    product — it is what the reorder lead-time math and the API's existing
    column both mean. The REALISED time lands per event in
    `inv.short_ship_events`, because one product has many arrivals and one
    integer cannot hold them all. The promise is drawn per product from the
    vendor's distribution with a key that does not change between boots, so a
    restart does not restate a promise it already made.
    """
    if not vendors or not products:
        return 0

    planned = plan_supplier_assignments(
        vendors, products,
        incumbent_by_department=_fetch_incumbent_vendors(conn),
        dsd_departments=getattr(cfg.vendors, 'dsd_departments', None) or [])

    current = _fetch_product_assignment(conn)
    assignments = []
    for product_id, vendor in planned.items():
        lead_time = int(draw_lead_time_days(
            vendor,
            _stable_rng('verisim-lead-time', vendor['supplier_id'], product_id)))
        wanted = (vendor['supplier_id'], vendor['supplier_name'], lead_time)
        if current.get(product_id) == wanted:
            continue
        assignments.append((vendor['supplier_id'], vendor['supplier_name'],
                            lead_time, product_id))

    with conn.cursor() as cur:
        if assignments:
            execute_values(cur, ASSIGN_PRODUCTS_SQL, assignments,
                template="(%s::uuid,%s,%s::int,%s::uuid)")

        # A data dir seeded before this table has inv.products rows but no
        # suppliers; backfill any that are still unassigned so a stock image
        # does not leave the vendor columns permanently NULL.
        cur.execute("""
            UPDATE inv.products ip
            SET supplier_name = COALESCE(ip.supplier_name, sup.supplier_name)
            FROM inv.suppliers sup
            WHERE ip.supplier_id IS NULL
              AND sup.fulfillment_model = 'warehouse'
            AND NOT EXISTS (
                SELECT 1 FROM inv.products other
                WHERE other.supplier_id = sup.supplier_id)
        """)
    conn.commit()
    if assignments:
        # A rewritten row is not always a MOVED vendor: the promise
        # (`lead_time_days`) is drawn per product, so the first boot on this
        # code restates it for every product whose draw differs — which on
        # dev/106 was 283 rows across the same five vendors, no department
        # re-pointed. Saying "re-pointed" for that would mislead exactly the
        # person reading this line to find a vendor change.
        moved = sum(1 for supplier_id, _, _, product_id in assignments
                    if (current.get(product_id) or (None,))[0] != supplier_id)
        log.info("Supplier assignment: %d product(s) rewritten — %d vendor "
                 "change(s), %d promise restatement(s); %d already correct",
                 len(assignments), moved, len(assignments) - moved,
                 len(planned) - len(assignments))
    else:
        log.info("Supplier assignment: %d product(s) already at their vendor — "
                 "nothing rewritten", len(planned))
    return len(assignments)



# ---------------------------------------------------------------------------
# Short-ships (the receiving-dock path)
# ---------------------------------------------------------------------------

def record_short_ships(conn, cfg: Any, sim_dt: datetime,
                       store_location_id: str,
                       vendor_by_product: Dict[str, Dict],
                       short_rows: List[Dict], scenario=None) -> int:
    """
    Write `inv.short_ship_events` for the short lines of ONE delivered load.

    Called by `transport.receive_delivered_loads`, which has just excluded
    those lines from the receipt — so this is the exact moment the vendor's
    failure becomes visible, with the store and the load both known.

    `short_rows` is what the caller already SELECTed, one dict per short line:
        {'item_id', 'fulfillment_id', 'product_id',
         'quantity_requested', 'quantity_picked', 'unit_cost'}

    `fulfillment_id` is per ROW, not a single argument: one truck load groups
    several store orders by destination, so its short lines can belong to
    different `fulfillment.orders` — and the event has to point at the pick
    that was actually short, or the row cannot be reconciled against the
    fulfillment it came from.

    A line with no vendor on disk cannot be blamed on anyone, so it is skipped
    rather than written with a NULL supplier_id (the column is NOT NULL): the
    pre-t_57b1a1ab data dirs produce exactly that, and skipping is the honest
    answer — there is no vendor to credit.
    """
    if not short_rows:
        return 0

    tag = getattr(scenario, 'scenario_tag', None) if scenario else None
    records = []
    for row in short_rows:
        vendor = vendor_by_product.get(str(row['product_id']))
        if not vendor:
            continue
        requested = float(row['quantity_requested'])
        picked = float(row['quantity_picked'])
        short = short_quantity(requested, picked)
        if short < MIN_SHORT_UNITS:
            continue
        unit_cost = round(float(row['unit_cost']), 4)
        promised = max(0, int(round(float(vendor['lead_time_mean_days']))))
        records.append((
            str(row['item_id']),
            str(row['fulfillment_id']),
            vendor['supplier_id'],
            str(row['product_id']),
            str(store_location_id),
            DETECTED_RECEIVING,
            round(requested, 3),
            round(picked, 3),
            short,
            unit_cost,
            round(short * unit_cost, 2),
            promised,
            # The realised lead time of THIS arrival: the promise plus the
            # vendor's own spread. Recorded on the event rather than read back
            # off the product because one product arrives many times.
            draw_lead_time_days(vendor),
            bool(vendor['credit_eligible']),
            sim_dt,
            tag,
        ))

    if not records:
        return 0

    with conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO inv.short_ship_events
                (fulfillment_item_id, fulfillment_id, supplier_id, product_id,
                 location_id, detected_source, quantity_requested,
                 quantity_picked, quantity_short, unit_cost, short_value,
                 promised_lead_time_days, realized_lead_time_days,
                 is_creditable, event_dt, scenario_tag)
            VALUES %s
        """, records, template=SHORT_SHIP_ROW_TEMPLATE)
    conn.commit()
    log.info("Short-ships: %d line(s) at store %s", len(records),
             store_location_id)
    return len(records)


# ---------------------------------------------------------------------------
# Credit memos
# ---------------------------------------------------------------------------

def open_credit_memo(conn, cfg: Config, short_ship_id: str,
                     vendor: Dict, sim_dt: datetime,
                     rng: Optional[RNG] = None) -> Optional[str]:
    """
    Decide whether a short-ship becomes a CLAIM, and file it.

    Returns the memo id, or None when no claim is filed — which is a legitimate
    outcome, not a failure: the vendor's terms do not credit it, or the store
    decided the paperwork was not worth it. Both are real procurement
    decisions, and a mart that only ever saw filed claims would rate every
    vendor as perfect.

    One memo per short-ship, enforced by the UNIQUE on `short_ship_id`, so this
    is safe to call again for the same event (the second call finds no row and
    returns None rather than double-crediting).

    CLAIM DEADLINE COMES FROM THE EVENT, NOT FROM `sim_dt` (t_d74d67a3). The
    pass that files claims also repairs days it missed, so `sim_dt` can be weeks
    after the shortfall: dating the deadline from the pass would move a
    three-week-old claim's window into the future and make a vendor look
    responsive that never was. `sim_dt` is only the clock the claim is filed
    against — an event whose own window has already closed is not claimed at all
    (a memo born expired is noise, not a finding: `advance_credit_memos` would
    expire it on its first pass).
    """
    if not vendor.get('credit_eligible'):
        return None
    if not claim_is_filed(short_ship_id,
                          float(getattr(cfg.vendors, 'credit_claim_rate', 0.7))):
        return None

    with conn.cursor() as cur:
        cur.execute("""
            SELECT se.short_ship_id::text, se.product_id::text, se.location_id::text,
                   se.quantity_short, se.unit_cost, se.short_value,
                   se.event_dt::date
            FROM inv.short_ship_events se
            WHERE se.short_ship_id = %s::uuid
              AND se.is_creditable
              AND NOT EXISTS (
                    SELECT 1 FROM inv.supplier_credit_memos m
                    WHERE m.short_ship_id = se.short_ship_id)
        """, (short_ship_id,))
        row = cur.fetchone()

    if not row:
        return None

    (short_ship_id, product_id, location_id, quantity, unit_cost, short_value,
     event_date) = row
    if float(quantity) <= 0:
        return None

    deadline = event_date + timedelta(days=claim_deadline_days(vendor))
    today = sim_dt.date() if hasattr(sim_dt, 'date') else sim_dt
    if deadline <= today:
        # The vendor's window on THIS shortfall has closed. Filing it now would
        # write a memo that cannot be submitted, so it is left unclaimed — the
        # honest record is the short-ship event itself.
        log.info("No claim on short-ship %s: the vendor's %d-day window closed "
                 "on %s", short_ship_id, claim_deadline_days(vendor), deadline)
        return None

    reason = draw_short_reason(rng)
    memo_number = 'CM-%s' % uuid4().hex[:10].upper()

    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO inv.supplier_credit_memos
                (credit_memo_number, short_ship_id, supplier_id, product_id,
                 location_id, credit_quantity, unit_cost, credit_amount,
                 short_reason, memo_status, claim_deadline, scenario_tag)
            VALUES (%s, %s::uuid, %s::uuid, %s::uuid, %s::uuid, %s, %s, %s,
                    %s, 'open', %s::date, %s)
            RETURNING credit_memo_id::text
        """, (memo_number, short_ship_id, vendor['supplier_id'], product_id,
              location_id, round(float(quantity), 3), round(float(unit_cost), 4),
              round(float(short_value), 2), reason, deadline,
              getattr(rng, '_scenario_tag', None) if rng else None))
        memo_id = cur.fetchone()[0]
    conn.commit()
    log.info("Credit memo %s opened: %.2f on %s (%s)",
             memo_number, float(short_value), vendor['supplier_name'], reason)
    return memo_id


def advance_credit_memos(conn, cfg: Config, sim_dt: datetime,
                         scenario=None) -> Dict[str, int]:
    """
    One daily pass over the open claims: submit, chase, pay or dispute.

    Runs once per simulated day, in the same block as `returns`, because the
    memo lifecycle is a days-long process — advancing it per tick would resolve
    a 10-day settlement inside 10 ticks and make the "days to pay" column
    meaningless.

    The transitions:
      open       -> submitted  inside the claim window (usually)
      open       -> written_off  a reason the store does not chase
                                 (`WRITE_OFF_REASONS`) when the claim decision
                                 passes on filing it, or when it is still open
                                 and its deadline arrives
      open       -> expired    any other reason whose claim window closed
                                 unfiled
      submitted  -> paid | rejected  once the vendor's settlement time has
                                    passed and the chase delay is up

    An `open` memo past its deadline EXPIRES rather than being submitted: the
    vendor's terms have closed the window, which is exactly the finding a
    claims-aging mart exists to surface, so it is recorded instead of being
    silently prevented from ever existing. A `quality_reject` is the exception:
    it is our own fault, not a claim the store pursues, so it is written off
    rather than left to look like a lapsed vendor window (t_92b4e8b9 — see
    `WRITE_OFF_REASONS`). The schema's `credit_terminal_has_no_vendor_resolution`
    CHECK forbids a `submitted_dt` / `resolved_dt` on a written-off memo, so
    `open` is the only status it can be reached from.
    """
    today = sim_dt.date() if hasattr(sim_dt, 'date') else sim_dt
    chase_after = max(0, int(getattr(cfg.vendors, 'credit_chase_after_days', 3)))
    tag = getattr(scenario, 'scenario_tag', None) if scenario else None
    counts = {'submitted': 0, 'paid': 0, 'rejected': 0, 'expired': 0,
              'written_off': 0}

    # 1) open -> submitted, or open -> written_off | expired
    with conn.cursor() as cur:
        cur.execute("""
            SELECT m.credit_memo_id::text, m.claim_deadline, m.created_at,
                   m.short_reason
            FROM inv.supplier_credit_memos m
            JOIN inv.suppliers s ON s.supplier_id = m.supplier_id
            WHERE m.memo_status = 'open'
              AND s.is_active
              AND m.claim_deadline <= %s::date
        """, (today,))
        expired = cur.fetchall()
        for memo_id, deadline, _created, short_reason in expired:
            # Our own quality rejection is written off, not described as a
            # vendor window that lapsed — the store never meant to file it.
            status = ('written_off' if short_reason in WRITE_OFF_REASONS
                      else 'expired')
            cur.execute("""
                UPDATE inv.supplier_credit_memos
                SET memo_status = %s, updated_at = NOW()
                WHERE credit_memo_id = %s::uuid AND memo_status = 'open'
            """, (status, memo_id))
            counts[status] += cur.rowcount

        cur.execute("""
            SELECT m.credit_memo_id::text, m.claim_deadline, m.short_reason
            FROM inv.supplier_credit_memos m
            JOIN inv.suppliers s ON s.supplier_id = m.supplier_id
            WHERE m.memo_status = 'open'
              AND s.is_active
              AND m.claim_deadline > %s::date
        """, (today,))
        # Only claim what the vendor's terms actually credit — and a claim is
        # filed the same day the short-ship was found, so these are all fresh.
        for memo_id, deadline, short_reason in cur.fetchall():
            if random.random() >= float(getattr(cfg.vendors, 'credit_claim_rate', 0.7)):
                # The store passed on this claim. When the reason is one it
                # does not chase, that is a write-off decision, recorded now
                # rather than left as an open memo that would only age out.
                # Any other reason stays open and gets another pass tomorrow.
                if short_reason in WRITE_OFF_REASONS:
                    cur.execute("""
                        UPDATE inv.supplier_credit_memos
                        SET memo_status = 'written_off', updated_at = NOW()
                        WHERE credit_memo_id = %s::uuid AND memo_status = 'open'
                    """, (memo_id,))
                    counts['written_off'] += cur.rowcount
                continue
            cur.execute("""
                UPDATE inv.supplier_credit_memos
                SET memo_status = 'submitted', submitted_dt = %s,
                    scenario_tag = COALESCE(scenario_tag, %s), updated_at = NOW()
                WHERE credit_memo_id = %s::uuid AND memo_status = 'open'
            """, (sim_dt, tag, memo_id))
            counts['submitted'] += cur.rowcount

    # 2) submitted -> paid | rejected. Only claims past the chase delay are
    #    resolved, so a vendor who answers in two days looks responsive.
    #
    #    The resolution runs on its OWN cursor: the read above closes with its
    #    `with` block, and resolving on that one raises
    #    `psycopg2.InterfaceError: cursor already closed` on the first claim that
    #    actually reaches this stage (t_d74d67a3 — never fired while the memo
    #    book was empty, which is the only reason it was never seen).
    with conn.cursor() as cur:
        cur.execute("""
            SELECT m.credit_memo_id::text, m.short_reason, m.submitted_dt,
                   s.credit_settle_mean_days, s.credit_settle_stddev_days
            FROM inv.supplier_credit_memos m
            JOIN inv.suppliers s ON s.supplier_id = m.supplier_id
            WHERE m.memo_status = 'submitted'
              AND s.is_active
              AND m.submitted_dt <= %s
        """, (sim_dt - timedelta(days=chase_after),))
        pending = cur.fetchall()

        for memo_id, reason, submitted_dt, mean, stddev in pending:
            vendor = {'credit_settle_mean_days': mean,
                      'credit_settle_stddev_days': stddev}
            settle_at = submitted_dt + timedelta(days=settlement_days(vendor))
            # `submitted_dt` came back from a TIMESTAMPTZ column and `sim_dt` is
            # a naive simulated clock: compare them as naive local time or
            # Python raises on the first claim that reaches this stage.
            if as_naive(sim_dt) < as_naive(settle_at):
                continue  # still inside the vendor's payment terms

            pay_rate, rejection_reason = REASON_PAY_PROFILE.get(
                reason, REASON_PAY_PROFILE['warehouse_shortage'])
            if random.random() < pay_rate:
                cur.execute("""
                    UPDATE inv.supplier_credit_memos
                    SET memo_status = 'paid', resolved_dt = %s,
                        resolved_by = %s, updated_at = NOW()
                    WHERE credit_memo_id = %s::uuid AND memo_status = 'submitted'
                """, (sim_dt, RESOLVER_VENDOR, memo_id))
                counts['paid'] += cur.rowcount
            else:
                cur.execute("""
                    UPDATE inv.supplier_credit_memos
                    SET memo_status = 'rejected', resolved_dt = %s,
                        resolved_by = %s, rejection_reason = %s, updated_at = NOW()
                    WHERE credit_memo_id = %s::uuid AND memo_status = 'submitted'
                """, (sim_dt, RESOLVER_VENDOR, rejection_reason, memo_id))
                counts['rejected'] += cur.rowcount

    conn.commit()
    if any(counts.values()):
        log.info("Credit memos: %d submitted, %d paid, %d rejected, "
                 "%d expired, %d written off",
                 counts['submitted'], counts['paid'], counts['rejected'],
                 counts['expired'], counts['written_off'])
    return counts


# ---------------------------------------------------------------------------
# The daily claim pass
# ---------------------------------------------------------------------------

def open_pending_credit_memos(conn, cfg: Config, sim_dt: datetime,
                              vendors: Optional[List[Dict]] = None) -> int:
    """
    File the claims the day's shortfalls are owed — one pass over unclaimed events.

    THE DEFECT THIS CLOSES (t_d74d67a3). `record_short_ships` (the receiving
    dock, i.e. every warehouse vendor) wrote `inv.short_ship_events` and stopped:
    `open_credit_memo` was called only from `generate_dsd_deliveries`, and
    `advance_credit_memos` only advances memos that already exist. So 147
    shortfalls over an 8-day backfill produced ZERO claims — green, silent, and
    `inv.supplier_credit_memos` empty on every seed. A procurement mart built on
    it had no days-to-pay, no credited dollars and no rejection mix, not because
    no vendor ever shorted us but because nobody ever filed the paperwork.

    WHICH EVENTS. Creditable, unclaimed, from an ACTIVE vendor, dated inside the
    vendor book's longest claim window (`claim_window_days`) and not after
    `sim_dt`'s day. The window is a bound, not a rule: `open_credit_memo` refuses
    any event whose own window has closed, so a gap-fill pass that lands weeks
    later cannot re-date an old shortfall into the future — it simply claims the
    events that can still be claimed. The NOT EXISTS is what makes a replayed
    day idempotent; `open_credit_memo` re-checks it under the UNIQUE on
    `short_ship_id`.

    Note the date is compared to the day, not the instant: the backfill writes a
    day's receiving short-ships at 23:59 while the vendor phase runs at 23:30, so
    an instant-bounded pass would leave the backfill's own day unclaimed.

    Returns the number of memos opened.
    """
    today = sim_dt.date() if hasattr(sim_dt, 'date') else sim_dt
    if vendors is None:
        vendors = fetch_suppliers(conn)
    if not vendors:
        return 0

    window = claim_window_days(vendors)
    by_id = {str(v['supplier_id']): v for v in vendors}
    with conn.cursor() as cur:
        cur.execute("""
            SELECT se.short_ship_id::text, se.supplier_id::text
            FROM inv.short_ship_events se
            JOIN inv.suppliers s ON s.supplier_id = se.supplier_id
            WHERE se.is_creditable
              AND s.is_active
              AND se.event_dt::date > (%s::date - %s::int)
              AND se.event_dt::date <= %s::date
              AND NOT EXISTS (
                    SELECT 1 FROM inv.supplier_credit_memos m
                    WHERE m.short_ship_id = se.short_ship_id)
            ORDER BY se.event_dt, se.short_ship_id
        """, (today, window, today))
        pending = cur.fetchall()

    opened = 0
    for short_ship_id, supplier_id in pending:
        vendor = by_id.get(str(supplier_id))
        if not vendor:
            continue
        if open_credit_memo(conn, cfg, str(short_ship_id), vendor, sim_dt):
            opened += 1

    if opened:
        log.info("Credit memos: %d of %d unclaimed short-ship(s) inside the "
                 "claim window filed", opened, len(pending))
    return opened


# ---------------------------------------------------------------------------
# Direct Store Delivery
# ---------------------------------------------------------------------------

def dsd_visit_quantity(reorder_qty: int, demand_per_day: Optional[float],
                       visits_per_week: int, safety_pct: float,
                       max_multiple: float) -> int:
    """
    How many units a DSD vendor brings for ONE shelf line on ONE visit.

    Pure, so the sizing rule is testable without a database.

    A DSD visit is the only replenishment its SKUs get (t_d59b551f), so the line
    has to cover the shelf until the NEXT visit — `7 / visits_per_week` days of
    measured demand — plus the configured safety fraction. Sizing it off one
    day's demand, which is what the warehouse's daily order does, starves every
    DSD shelf between visits: 4 visits a week means a 1.75-day gap, so a trader
    bringing one day's worth runs the shelf dry the day after the drop.

    The demand figure goes through `ordering.reorder_quantity`, so the clamp to
    `max_multiple` × the seeded `reorder_qty` and the "no measured demand yet"
    fallback to `reorder_qty` are the same rules the warehouse channel uses —
    one sizing contract, two cadences.
    """
    visits = max(1, int(visits_per_week or 1))
    # `reorder_qty` can arrive as a Decimal from a NUMERIC/INTEGER column.
    seeded = int(reorder_qty or 0)
    per_visit_demand = (float(demand_per_day) * (7.0 / visits)
                        if demand_per_day else None)
    return int(ordering.reorder_quantity(
        seeded, per_visit_demand, safety_pct, max_multiple))


def generate_dsd_deliveries(conn, cfg: Config, sim_dt: datetime,
                            vendors: List[Dict], store_locations: List[Dict],
                            products: List[Dict], scenario=None
                            ) -> Dict[str, int]:
    """
    Run the DSD vendors' drops for one simulated day.

    A DSD vendor restocks the shelf directly on its own schedule
    (`inv.supplier_delivery_schedules`), so this is a DELIVERY — there is no
    pallet on one of our `transport.loads`, no receiving dock, and deliberately
    no `inv.receipts` row. Modelling it as a receipt would double-count the
    goods once on our truck and once on the vendor's.

    WHICH LINES (t_d59b551f). The drop covers THIS STORE'S shelf lines for this
    vendor that are below their reorder point — the same trigger the warehouse
    uses — because this is now the only channel that replenishes them
    (`ordering.check_and_create_orders` skips a DSD vendor's SKUs). It used to
    be a random 2-6 line slice of the vendor's whole catalogue, which was
    survivable only while the warehouse was covering the same shelves every
    night. A visit whose shelf is entirely above its reorder points carries
    nothing, and writes no delivery row: an empty delivery is an anomaly to
    data-lab (`assert_dsd_delivery_reconciles_with_items`), not a normal visit.

    It also runs the DSD half of the short-ship path: a line the vendor did not
    bring is found on the shelf (detected_source = 'dsd_delivery'), credited
    against the vendor's terms on the spot, and restocked only for what
    actually arrived.

    Each drop records `scheduled_window`, copied from the `delivery_window_start`
    of the schedule it references. That is what makes a drop and its schedule
    comparable at all: "did the truck arrive inside the window it promised" is
    the only question the pair exists to answer, and while this column was never
    written every row read NULL and the comparison was not computable
    (t_120b25b0). The ARRIVAL is drawn from the morning delivery band and is
    deliberately not pinned inside the window — a truck that always landed
    inside its own window would make the on-time rate a constant, which is a
    measurement of nothing.

    Idempotent per (schedule, delivery_date) — the UNIQUE is not on the delivery
    table, so idempotence is enforced by a NOT EXISTS on the schedule's weekday,
    which is what a re-run of the same day re-derives.

    WIND-DOWN DELIVERIES (t_92b4e8b9). A schedule whose `is_active` is false is
    normally skipped, with one exception: a vendor configured to retire
    (`retires_after_days` / `wind_down_days` — see `advance_vendor_lifecycle`)
    keeps delivering against its OLD, closed schedules until its wind-down
    ends. That is what makes `inv.dsd_deliveries` rows exist against a schedule
    with `is_active = FALSE` — `mart_vendor_performance.dsd_deliveries_on_
    inactive_schedule` before this could only ever be 0 — and the date bound is
    a pure function of the config and the window, so replaying a day still
    produces the deliveries that day had.
    """
    today = sim_dt.date() if hasattr(sim_dt, 'date') else sim_dt
    weekday = today.weekday()
    tag = getattr(scenario, 'scenario_tag', None) if scenario else None
    counts = {'deliveries': 0, 'lines': 0, 'short_lines': 0}
    skipped = 0

    if not vendors or not store_locations or not products:
        return counts

    vendor_by_id = {str(v['supplier_id']): v for v in vendors}

    with conn.cursor() as cur:
        cur.execute("""
            SELECT ds.schedule_id::text, ds.supplier_id::text,
                   ds.location_id::text, s.fulfillment_model, s.supplier_name,
                   ds.delivery_window_start, ds.is_active, s.is_active
            FROM inv.supplier_delivery_schedules ds
            JOIN inv.suppliers s ON s.supplier_id = ds.supplier_id
            WHERE ds.delivery_weekday = %s
            ORDER BY ds.schedule_id
        """, (weekday,))
        candidates = cur.fetchall()

    drops = []
    for row in candidates:
        (schedule_id, supplier_id, location_id, model, supplier_name,
         window_start, schedule_active, supplier_active) = row
        if schedule_active and supplier_active:
            drops.append(row[:6])
            continue
        # A closed schedule is dead unless its vendor is winding down (see the
        # docstring). `vendor_wind_down_until` is None for every vendor that is
        # not configured to retire, so an ordinary deactivated schedule is
        # still skipped.
        vendor = vendor_by_id.get(str(supplier_id))
        if vendor is None:
            continue
        entry = vendor_config_entry(cfg, vendor.get('supplier_code'),
                                    vendor.get('supplier_name'), supplier_name)
        until = vendor_wind_down_until(entry, cfg)
        if until is not None and today <= until:
            drops.append(row[:6])

    if not drops:
        return counts

    # WHAT THIS DROP IS FOR (t_d59b551f). `ordering.check_and_create_orders` no
    # longer raises a store order for a DSD vendor's SKUs, so this pass is the
    # ONLY replenishment those shelves get. It therefore has to restock what the
    # shelf actually needs, not a random 2-6 line slice of the vendor's whole
    # catalogue.
    #
    # Random slicing looked harmless while the warehouse was quietly covering
    # the same SKUs every night: 90 DSD SKUs per store against 4 visits a week
    # of ~4 lines each meant each shelf line was visited by its own vendor once
    # every five weeks. That is not a replenishment channel, and once the
    # warehouse stops covering for it, it is a permanent stockout. The trigger
    # is the SAME one the warehouse uses (`quantity_on_hand < reorder_point`);
    # only the cadence differs — a vendor visits `dsd_deliveries_per_week`
    # times, a truck was ordered every night — which is why the line size is
    # scaled by the gap between visits in `dsd_visit_quantity`.
    with conn.cursor() as cur:
        cur.execute("""
            SELECT sl.location_id::text, ip.product_id::text,
                   ip.supplier_id::text, ip.reorder_qty, p.cost
            FROM inv.stock_levels sl
            JOIN inv.products ip ON ip.product_id = sl.product_id
            JOIN pos.products p ON p.product_id = sl.product_id
            JOIN inv.suppliers s ON s.supplier_id = ip.supplier_id
            WHERE s.fulfillment_model = 'dsd'
              AND sl.quantity_on_hand < ip.reorder_point
        """)
        shelf = cur.fetchall()

    # One read for the whole pass, keyed by the shelf the drop serves.
    by_shelf: Dict[Tuple[str, str], List[Tuple[str, str, int, float]]] = {}
    for location_id, product_id, supplier_id, reorder_qty, cost in shelf:
        by_shelf.setdefault((str(location_id), str(supplier_id)), []).append(
            (str(product_id), str(supplier_id), int(reorder_qty), float(cost)))

    # How often each (vendor, store) is actually visited, from the schedules
    # themselves rather than the config: the cadence the drop is sized for must
    # be the cadence the schedule keeps, or a config change silently restocks
    # too little for the gap it just widened. Counted over ALL schedule rows,
    # closed or not: a wind-down drop is still sized against the weekdays the
    # schedule was seeded with (t_92b4e8b9), and a closed row has not forgotten
    # its cadence.
    with conn.cursor() as cur:
        cur.execute("""
            SELECT supplier_id::text, location_id::text, COUNT(*)::int
            FROM inv.supplier_delivery_schedules
            GROUP BY 1, 2
        """)
        visits = {(supplier_id, location_id): int(per_week)
                  for supplier_id, location_id, per_week in cur.fetchall()}

    # Demand is measured the same way the warehouse sizes its orders
    # (`ordering.expected_daily_demand`), from COMPLETED days only.
    inventory_cfg = getattr(cfg, 'inventory', None)
    window_days = int(getattr(inventory_cfg, 'reorder_demand_window_days', 1) or 1)
    safety_pct = float(getattr(inventory_cfg, 'restock_threshold_pct', 0.25) or 0.0)
    max_multiple = float(
        getattr(inventory_cfg, 'reorder_qty_max_multiple', 4.0) or 4.0)
    demand = ordering.expected_daily_demand(
        conn, window_days, today - timedelta(days=1))

    already = set()
    with conn.cursor() as cur:
        cur.execute("""
            SELECT d.schedule_id::text
            FROM inv.dsd_deliveries d
            WHERE d.delivery_date = %s
        """, (today,))
        already = {row[0] for row in cur.fetchall()}

    for (schedule_id, supplier_id, location_id, model, supplier_name,
         window_start) in drops:
        if schedule_id in already:
            continue
        vendor = vendor_by_id.get(str(supplier_id))
        if not vendor:
            continue
        shelf_lines = by_shelf.get((str(location_id), str(supplier_id)))
        if not shelf_lines:
            # Nothing on this vendor's shelf is below its reorder point: the
            # truck has nothing to bring, and a delivery with no lines is not a
            # delivery. `inv.dsd_deliveries` is read by data-lab's
            # `assert_dsd_delivery_reconciles_with_items`, which fails an
            # 'empty_delivery' as the anomaly it is — so a visit that carried
            # nothing is not recorded at all. In steady state this only happens
            # at the start of a fresh seed, where every shelf begins at
            # `initial_stock_per_product`.
            skipped += 1
            continue

        per_week = visits.get((str(supplier_id), str(location_id)), 1)

        delivery_id = str(uuid4())
        delivered_hour = random.choice([5, 6, 7, 8, 9])
        delivered_at = datetime(today.year, today.month, today.day,
                                delivered_hour, 0, 0)
        # P(a LINE on this drop comes up short). `dsd_short_ship_bonus` is
        # exactly what `short_probability_for` adds for a DSD line — a vendor
        # truck that misses its window leaves the shelf short the same morning.
        #
        # It used to be read as "the whole drop is missed", and the shortfall it
        # then computed was `short_quantity(quantity, quantity)` on both
        # branches — i.e. identically zero — so no DSD line could ever be short
        # and `dsd_short_ship_bonus` was a dial nothing listened to (t_d74d67a3).
        short_rate = short_probability_for(vendor, cfg, DETECTED_DSD)

        delivery_items = []
        short_rows = []
        total_units = 0.0
        total_value = 0.0
        for product_id, supplier_id_ref, reorder_qty, cost in shelf_lines:
            unit_cost = round(cost, 4)
            # What the vendor's drop sheet SAYS it is bringing, then what it
            # actually brought. A short line arrives with anything from nothing
            # to all-but-one unit, so a missed line (picked = 0) and a partial
            # one are the same arithmetic rather than two branches.
            promised_qty = float(dsd_visit_quantity(
                reorder_qty, demand.get((str(location_id), str(product_id))),
                per_week, safety_pct, max_multiple))
            if random.random() < short_rate:
                picked_qty = float(random.randint(0, int(promised_qty) - 1))
            else:
                picked_qty = promised_qty
            short = short_quantity(promised_qty, picked_qty)

            if picked_qty > 0:
                line_total = round(picked_qty * unit_cost, 2)
                total_units += picked_qty
                total_value += line_total
                delivery_items.append((delivery_id, product_id, picked_qty,
                                       unit_cost, line_total))

            if short >= MIN_SHORT_UNITS:
                # `dsd_delivery_items` records what ARRIVED, so a fully missed
                # line writes no item row — its whole promise lives in the
                # short-ship event below.
                short_rows.append({
                    'product_id': product_id,
                    'quantity_requested': round(promised_qty, 3),
                    'quantity_picked': round(picked_qty, 3),
                    'unit_cost': unit_cost,
                    'promised': draw_lead_time_days(vendor),
                })

        with conn.cursor() as cur:
            # A drop whose every line was missed arrives with nothing, and an
            # empty delivery row is a data-lab test failure ('empty_delivery'),
            # not a record of a visit. The miss still lands below, as short-ship
            # events, which is where a vendor's missed drop belongs.
            if delivery_items:
                cur.execute("""
                    INSERT INTO inv.dsd_deliveries
                        (dsd_delivery_id, schedule_id, supplier_id, location_id,
                         delivery_date, delivered_at, scheduled_window, total_units,
                         total_value, line_count)
                    VALUES (%s::uuid, %s::uuid, %s::uuid, %s::uuid, %s::date,
                            %s, %s::time, %s, %s, %s)
                """, (delivery_id, schedule_id, supplier_id, location_id, today,
                      delivered_at, window_start, round(total_units, 3),
                      round(total_value, 2), len(delivery_items)))

                execute_values(cur, """
                    INSERT INTO inv.dsd_delivery_items
                        (dsd_delivery_id, product_id, quantity_delivered,
                         unit_cost, line_total)
                    VALUES %s
                """, delivery_items, template=DSD_ITEM_ROW_TEMPLATE)

                # Stock the shelf for what actually arrived. A DSD line has no
                # load_id and no receipt, so this is where a DSD restock happens.
                #
                # The location travels INSIDE the row, not as a second `%s` in the
                # statement: `execute_values` substitutes the `(VALUES %s)` slot
                # itself, and psycopg2's `_split_sql` refuses any statement that
                # carries another placeholder (t_5a16106b — the daily vendor phase
                # raised on every simulated day and was swallowed by its caller, so
                # inv.dsd_deliveries was empty on every seed). Same shape as
                # `returns.restock_returns`.
                if total_units > 0:
                    execute_values(cur, """
                        UPDATE inv.stock_levels sl
                        SET quantity_on_hand = sl.quantity_on_hand + v.qty,
                            last_updated = NOW()
                        FROM (VALUES %s) AS v(product_id, qty, location_id)
                        WHERE sl.product_id = v.product_id::uuid
                          AND sl.location_id = v.location_id::uuid
                    """, [(item[1], item[2], location_id) for item in delivery_items
                          if item[2] > 0],
                        template="(%s::uuid,%s::numeric,%s::uuid)")

                counts['deliveries'] += 1
                counts['lines'] += len(delivery_items)

        # 2) The DSD short-ship path.
        #
        # A DSD drop has NO fulfillment behind it: no pallet on one of our
        # `transport.loads`, no `fulfillment.orders` row. So both parent columns
        # are honestly NULL here and `short_ship_requires_its_parents` ties that
        # to `detected_source = 'dsd_delivery'`. The previous revision wrote
        # fabricated `00000000-0000-0000-0000-<random>` uuids, which the FKs
        # rejected — and because the whole phase is wrapped in a non-raising
        # `except`, that INSERT failure is what kept this path dark (t_d74d67a3).
        #
        # The claim is NOT filed here: `open_pending_credit_memos` files it in
        # the same vendor phase, a few lines later, from the events that exist.
        # One writer for the memo book is what keeps the receiving path (which
        # has no other way to reach `open_credit_memo`) and this one identical.
        for row in short_rows:
            short = short_quantity(row['quantity_requested'],
                                   row['quantity_picked'])
            if short < MIN_SHORT_UNITS:
                continue
            unit_cost = row['unit_cost']
            with conn.cursor() as cur2:
                cur2.execute("""
                    INSERT INTO inv.short_ship_events
                        (fulfillment_item_id, fulfillment_id, supplier_id,
                         product_id, location_id, detected_source,
                         quantity_requested, quantity_picked, quantity_short,
                         unit_cost, short_value, promised_lead_time_days,
                         realized_lead_time_days, is_creditable, event_dt,
                         scenario_tag)
                    VALUES (NULL, NULL, %s::uuid, %s::uuid, %s::uuid,
                            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (supplier_id, row['product_id'], location_id,
                      DETECTED_DSD, row['quantity_requested'],
                      row['quantity_picked'], short, unit_cost,
                      round(short * unit_cost, 2), row['promised'],
                      draw_lead_time_days(vendor),
                      bool(vendor['credit_eligible']), delivered_at, tag))
            conn.commit()
            counts['short_lines'] += 1

    conn.commit()
    if counts['deliveries']:
        log.info("DSD: %d drop(s), %d line(s), %d short line(s) recorded",
                 counts['deliveries'], counts['lines'], counts['short_lines'])
    if skipped:
        log.info("DSD: %d scheduled visit(s) had nothing below its reorder "
                 "point — no delivery recorded", skipped)
    return counts


# ---------------------------------------------------------------------------
# Lookups shared with the receipt path
# ---------------------------------------------------------------------------

def vendor_by_product(conn) -> Dict[str, Dict]:
    """
    `{product_id: vendor_row}` for every product that has one.

    Read ONCE per receiving pass and handed to `record_short_ships`, rather
    than looked up per short line: a load can carry dozens of lines and this is
    the query that would otherwise run once per short one.
    """
    vendors = fetch_suppliers(conn)
    by_id = {str(v['supplier_id']): v for v in vendors}
    with conn.cursor() as cur:
        cur.execute("""
            SELECT product_id::text, supplier_id::text
            FROM inv.products
            WHERE supplier_id IS NOT NULL
        """)
        rows = cur.fetchall()
    return {
        product_id: by_id[supplier_id]
        for product_id, supplier_id in rows
        if supplier_id in by_id
    }


def credit_memo_summary(conn) -> List[Tuple[str, int, int]]:
    """
    Per supplier: (supplier_name, total credited, still open).

    The generator's own sanity check that the lifecycle produced something
    measurable — a mart can then be built on the same shape.
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT s.supplier_name,
                   COUNT(*) FILTER (WHERE m.memo_status = 'paid'),
                   COUNT(*) FILTER (WHERE m.memo_status IN ('open','submitted'))
            FROM inv.supplier_credit_memos m
            JOIN inv.suppliers s ON s.supplier_id = m.supplier_id
            GROUP BY s.supplier_name
            ORDER BY s.supplier_name
        """)
        return cur.fetchall()