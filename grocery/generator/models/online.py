"""
Online orders model — e-commerce channel (pickup + delivery) (t_24fae529).

Own source schema (`online`) like a real company's web-order platform.
Basket behavior is deliberately different from in-store POS:

  * bigger baskets (weekly haul: 8-30 lines vs 1-12 in store)
  * card/mobile payment only (no cash/EBT), no coupons or combo deals
  * ordering skews to browsing hours through the shared hourly weights (0.0008 at
    03:00 against 0.0938 at 18:00), and is lighter than the store peaks
  * service fee on delivery; pickup has a 2-hour pickup window
  * append-only lifecycle event stream; ~3-8% of orders never complete
    (cancel before ready, no_show after ready_for_pickup window closes)
  * the clock is monotonic and bounded: an order can only be advanced by a pass
    whose simulated instant is at or after it was placed, it cannot be completed
    before its promise (delivery) or its window (pickup) is nearly due, and it
    cannot be completed later than `online.max_fulfillment_hours` after it was
    placed — `placed_dt <= completed_dt <= placed_dt + 24 h` is asserted as well
    as tested (t_c9ea180f, t_e1278564)

Online demand depletes store stock exactly like POS does.

Volume is computed by the caller (`main.compute_online_count`) and passed in as
`count`, the same contract `pos.generate_pos_transactions()` has: the per-tick
budget is one law for the whole product, sized from the cadence the loop runs at
and from the date (`online.orders_per_day`) — see `main.per_tick_volume_expectation`.
Until t_eb31c99f this module carried its own private law that both ignored the
tick length and applied the hour weight a second time, which ran realtime online
days ~120x their configured volume.

WHICH products go in the basket is likewise no longer a private decision: the
draw goes through `elasticity.choose_products`, the same price-elasticity law
POS uses (t_08deeddf), so a weekly-ad price moves online demand the same way it
moves in-store demand. Two channels each owning a copy of the law is how the
volume defects above happened in the first place; this one is imported, not
reimplemented.
"""
import random
import logging
import uuid
from datetime import datetime, timedelta
from typing import Dict, List, Optional

from psycopg2.extras import execute_values

from config import Config
from elasticity import choose_products
from models import inventory
from scenarios.scenario_engine import store_volume_weights

log = logging.getLogger(__name__)

BASKET_WEIGHTS = [10, 12, 14, 13, 11, 9, 7, 6, 5]   # sizes 8..16+ (compressed)


def generate_online_orders(conn, cfg: Config, sim_dt: datetime, count: int, ctx,
                           store_locations: List[Dict], products: List[Dict],
                           members: List[Dict],
                           ad_prices: Optional[Dict[str, float]] = None,
                           stock_allowance=None,
                           ) -> List[Dict]:
    """Create `count` placed orders (status='placed', 'placed' event).

    `ad_prices` is the same weekly-ad price-of-record map POS receives
    (product_id -> promoted_price for this date), so both channels read one
    price of record per tick (t_08deeddf).

    `stock_allowance` is the SAME `inventory.StockAllowance` the POS pass just
    used this tick (t_959cd040): both channels sell the same shelf, so they must
    share one allowance or each would be told it could have the last unit. Lines
    are capped at on-hand before subtotal/fee/tax are computed, so an order that
    could only be partly filled is priced as partly filled.

    Returns depletion info.
    """
    n = max(0, int(count))
    if n <= 0 or not store_locations or not products:
        return []

    enforce_stock = stock_allowance is not None and getattr(
        cfg.inventory, 'enforce_stock_availability', True)

    order_records = []
    item_records = []
    depletion_info = []
    event_records = []

    member_ids = [m['member_id'] for m in members]
    # The price each SKU is being sold at today (ad price where one applies).
    # A product dict with no usable price falls back to 0.01 rather than
    # propagating None into `unit_price * qty` — the insert is NOT NULL and
    # a None would raise inside the tick.
    price_record: Dict[str, float] = {}
    for product in products:
        price = product.get('price')
        if price is None:
            price = product.get('current_price')
        price_record[str(product.get('product_id'))] = float(price) if price is not None else 0.01
    for product_id, promoted in (ad_prices or {}).items():
        if promoted is not None:
            price_record[product_id] = float(promoted)

    # Which store fills each order — the same draw POS makes, from the same
    # helper, so a per-store scenario (`regional_peak`) moves both channels'
    # `location_id` together instead of in-store demand alone (t_0d4f0365).
    # `None` is the unarmed regime: the plain uniform choice, unchanged.
    store_weights = store_volume_weights(ctx, store_locations)

    for _ in range(n):
        if store_weights is None:
            loc = random.choice(store_locations)
        else:
            loc = random.choices(store_locations, weights=store_weights, k=1)[0]
        ftype = 'pickup' if random.random() < cfg.online.pickup_share else 'delivery'

        # weekly-haul basket: 8-30 lines, mostly whole units. The mix is
        # price-elasticity weighted (t_08deeddf) — same law as POS.
        num_items = min(len(products), random.randint(8, 30))
        cart = choose_products(products, num_items, ad_prices, cfg)

        order_id = str(uuid.uuid4())
        demand_lines = []
        for position, product in enumerate(cart):
            qty = (
                round(random.uniform(0.5, 2.0), 3)
                if product['uom'] == 'lb'
                else random.choices([1, 2, 3, 4], weights=[60, 22, 12, 6])[0]
            )
            demand_lines.append({
                'line_id': f'{order_id}:{position}',
                'location_id': loc['location_id'],
                'product_id': product['product_id'],
                'parent_id': order_id,
                # Minted before the resolve step, for the same reason as the POS
                # path (t_09e8b318): online.order_items already has an `item_id`
                # primary key, and inv.stockout_events needs to name the exact
                # FILLED line rather than the order. 22,233 online stockouts on
                # CT107 are `fulfilled_quantity = 0` on an order that was filled
                # — the same basket-vs-line shape as POS, and this channel was
                # not measured by the card that filed the defect.
                'parent_item_id': str(uuid.uuid4()),
                'quantity': qty,
                'unit_price': price_record.get(str(product.get('product_id'))) or product['price'],
            })

        # Same shared allowance the POS pass used: an online order cannot be
        # filled with stock the in-store shopper already bought this tick.
        # Capped BEFORE the money is computed, so subtotal/fee/tax describe the
        # order as actually filled (t_959cd040).
        if enforce_stock:
            granted = stock_allowance.take(demand_lines, inventory.CHANNEL_ONLINE)
            demand_lines = [
                {**line, 'quantity': granted[line['line_id']]}
                for line in demand_lines
                if granted.get(line['line_id'], 0.0) > 0
            ]

        if not demand_lines:
            # Nothing on the shelf: the order cannot be placed at all. The loss
            # is journalled on the allowance and flushed by main.
            continue

        subtotal = 0.0
        item_recs = []
        for line in demand_lines:
            line_total = round(line['unit_price'] * line['quantity'], 2)
            subtotal += line_total
            item_recs.append((order_id, line['product_id'], line['quantity'],
                              line['unit_price'], line_total,
                              line['parent_item_id']))

        subtotal = round(subtotal, 2)
        service_fee = 0.0 if ftype == 'pickup' else cfg.online.service_fee_delivery
        tax = round(subtotal * cfg.pricing.tax_rate, 2)   # fee not taxed (grocery norm)
        total = round(subtotal + service_fee + tax, 2)

        payment = random.choices(['credit', 'debit', 'mobile_pay'],
                                 weights=[0.55, 0.30, 0.15])[0]
        member_id = (random.choice(member_ids)
                     if member_ids and random.random() < cfg.loyalty.loyalty_usage_rate
                     else None)

        window_start = sim_dt + timedelta(hours=2)
        window_start = window_start.replace(minute=random.choice([0, 15, 30, 45]))
        promised = None
        if ftype == 'delivery':
            promised = window_start + timedelta(hours=random.choice([2, 4]))

        order_records.append((
            order_id, loc['location_id'], member_id, sim_dt, ftype, 'placed',
            subtotal, service_fee, tax, total, payment,
            window_start if ftype == 'pickup' else None,
            (window_start + timedelta(hours=2)) if ftype == 'pickup' else None,
            promised, ctx.scenario_tag))
        item_records.extend(item_recs)
        event_records.append((order_id, 'placed', sim_dt,
                              f"Order placed via web/app — {ftype}"))
        depletion_info.append({
            'transaction_id': order_id,
            'items': [{'product_id': line['product_id'],
                       'quantity': line['quantity']} for line in demand_lines],
        })

    with conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO online.orders
                (order_id, location_id, member_id, placed_dt, fulfillment_type,
                 status, subtotal, service_fee, tax, total, payment_method,
                 pickup_window_start, pickup_window_end, promised_delivery_dt,
                 scenario_tag)
            VALUES %s
        """, order_records,
        template="(%s::uuid,%s::uuid,%s::uuid,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)")
        execute_values(cur, """
            INSERT INTO online.order_items
                (order_id, product_id, quantity, unit_price, line_total, item_id)
            VALUES %s
        """, item_records,
        template="(%s::uuid,%s::uuid,%s,%s,%s,%s::uuid)")
        execute_values(cur, """
            INSERT INTO online.order_events (order_id, event_type, event_dt, note)
            VALUES %s
        """, event_records,
        template="(%s::uuid,%s,%s,%s)")
        conn.commit()

    return depletion_info


def _lifecycle_instant(order_id: str, placed: datetime, sim_dt: datetime,
                       ceiling: timedelta,
                       floor: Optional[datetime] = None) -> datetime:
    """The instant this pass records for one order (t_e1278564).

    The pass clock while the order is still inside its own lifecycle window —
    that is every contiguous run, and it is unchanged. Past the window (a pass
    that arrives after a GAP in the timeline) the pass clock is meaningless for
    this row, so the instant is derived from the order instead, inside
    `[floor, placed + ceiling]`. `floor` is the branch's own earliest plausible
    instant (a promise, a pickup-window edge) and only ever moves forward, so
    an order recovered across a gap keeps its stages in order.
    """
    window_end = placed + ceiling
    if sim_dt <= window_end:
        return sim_dt
    lo = placed if floor is None else min(max(floor, placed), window_end)
    return _late_instant(order_id, lo, window_end)


def _late_instant(order_id: str, floor: datetime, window_end: datetime) -> datetime:
    """An instant inside `[floor, window_end]`, derived from the ORDER.

    Only used when a pass arrives after the order's own lifecycle window has
    already closed — a GAP in the generator's timeline (a retention hole, a
    month-old row replayed after a restart), not a slow order. There is no
    stored plan to consult, so the instant is derived from the order id: the
    same row answers the same thing on every pass, and no column, migration or
    future timestamp is needed. This is the pattern `fulfillment._pick_state`
    uses for its per-row pick schedule.

    The draw is the same fraction for every stage of one order, and the caller
    passes a floor that only ever moves forward (placement -> promise), so the
    stages of a recovered order stay in non-decreasing order inside its window
    instead of jumping to the replay date and coming back.
    """
    span = (window_end - floor).total_seconds()
    if span <= 0:
        return window_end
    return floor + timedelta(
        seconds=random.Random(f"online-late:{order_id}").random() * span)


def advance_online_lifecycle(conn, cfg: Config, sim_dt: datetime) -> int:
    """Move open orders through their lifecycle based on elapsed time.
    Each order advances at most one stage per tick. Returns events written.

    THE CLOCK LAW — an order cannot be completed before it was placed
    -----------------------------------------------------------------
    `completed_dt` is a wall-clock event, not a sampled duration: it is the
    `sim_dt` of the pass that completed the order. So the only way it can land
    before `placed_dt` is a pass whose clock is BEHIND the order — and that is
    exactly what used to happen (kanban t_c9ea180f: 988 orders on dev, worst
    -20 h 46 m, 2 already in the EDW).

    The mechanism was a replay. `advance_online_lifecycle` selected every open
    order with no bound on `placed_dt`, so a backfill replaying an early hour of
    a day whose later hours were already written (a restart, or a partial-day
    replay that starts at hour 0 for *today*) advanced orders that did not
    exist yet on its own clock. The `placed`/`confirmed`/`picking` branches are
    age-gated and were safe; `ready` and `out_for_delivery` completed on a bare
    dice roll with no age check at all, so an order placed at 13:00 and stamped
    00:00 by the hour-0 pass was routine.

    Three layers now hold the invariant:

    1. the SELECT refuses rows the clock has not reached (`placed_dt <= sim_dt`),
       which is the fix: a pass can only ever move rows that already exist in
       its own timeline;
    2. a row-level guard below (`sim_dt < placed`) skips and warns rather than
       raising, so a future caller with a bad clock cannot poison the batch;
    3. `schema.sql` carries `online_orders_completed_after_placed`, so the
       database itself rejects a completion before its placement
       (`standalone/migrations/005_online_order_clock.sql` carries it to a data
       dir that already exists, repairing the historical rows first).

    ...AND THE OTHER END IS BOUNDED TOO (t_e1278564)
    -------------------------------------------------
    The clock law above says a completion cannot precede its placement. It used
    to say nothing about the far end, and `sim_dt` is only the completion of an
    order when the pass that sees the row is near the row's own time. The test
    slot's timeline had a hole (the source retention window, partly re-created
    by a backfill), so the first pass to see a 2026-10-08 order again was
    2026-11-15 00:00 — and that became its completion: 37 days 02 h, 20 rows over
    48 h, and the only reason `mart_online_fulfillment`'s two duration bounds
    were red. A contiguous backfill never does this (its longest span is 17 h),
    so it is the clock jump, not the promise gate.

    A completion — and every other instant this pass writes for the same order —
    is therefore bounded to `placed_dt + online.max_fulfillment_hours` (24 h, 4x
    the longest promise). Inside the window the pass clock is still used
    unchanged, which is every contiguous run; outside it the instant is derived
    from the order (`_late_instant`), never from the replay date. The terminal
    event is stamped with the completion it records, so `order_events` cannot
    disagree with the order, and `standalone/migrations/006_online_order_
    ceiling.sql` clamps the rows a previous image already wrote.

    A long-tail delivery extends the completion FORWARD instead of sampling a
    duration that can go negative: a delivery completes no earlier than
    `promised_delivery_dt - delivery_early_grace_minutes`, and a pickup no
    earlier than `pickup_window_start - pickup_early_grace_minutes`. Both are
    config knobs (`config.yaml` -> `online:`) so the warehouse can be tuned
    without a code change.
    """
    pickup_grace = timedelta(minutes=cfg.online.pickup_early_grace_minutes)
    delivery_grace = timedelta(minutes=cfg.online.delivery_early_grace_minutes)
    ceiling = timedelta(hours=cfg.online.max_fulfillment_hours)

    with conn.cursor() as cur:
        cur.execute("""
            SELECT order_id::text, fulfillment_type, status, placed_dt::timestamp,
                   pickup_window_start::timestamp,
                   pickup_window_end::timestamp,
                   promised_delivery_dt::timestamp
            FROM online.orders
            WHERE status IN ('placed','confirmed','picking','ready','out_for_delivery')
              AND placed_dt <= %s
            ORDER BY placed_dt
            LIMIT 400
        """, (sim_dt,))
        rows = cur.fetchall()

        events = []
        updates = []
        skipped = 0
        late = 0
        for oid, ftype, status, placed, pws, pwe, promised in rows:
            # Layer 2 of the clock law. Unreachable while the SELECT above holds;
            # a skip keeps a bad clock from taking the whole batch down.
            # (`placed_dt` is NOT NULL; the None branch is for an untyped row.)
            if placed is None:
                continue
            if sim_dt < placed:
                skipped += 1
                continue
            age_min = (sim_dt - placed).total_seconds() / 60
            if sim_dt > placed + ceiling:
                late += 1

            def at(floor=None, _oid=oid, _placed=placed):
                """The instant this pass writes for THIS order."""
                return _lifecycle_instant(_oid, _placed, sim_dt, ceiling, floor)

            if status == 'placed':
                # cancelled-any-time before ready
                if random.random() < cfg.online.cancel_rate:
                    if age_min > 5:
                        updates.append(('cancelled', None, oid))
                        events.append((oid, 'cancelled', at(),
                                       'Customer cancelled from account page'))
                elif age_min >= random.randint(2, 10):
                    updates.append(('confirmed', None, oid))
                    events.append((oid, 'confirmed', at(),
                                   'Order accepted, queued for picker'))
            elif status == 'confirmed':
                if age_min >= random.randint(15, 45):
                    updates.append(('picking', None, oid))
                    events.append((oid, 'picking_started', at(), None))
            elif status == 'picking':
                if age_min >= random.randint(60, 120):
                    if ftype == 'pickup':
                        updates.append(('ready', None, oid))
                        events.append((oid, 'ready_for_pickup', at(),
                                       'Staged in pickup area; SMS sent'))
                    else:
                        updates.append(('out_for_delivery', None, oid))
                        events.append((oid, 'driver_assigned', at(), None))
                        events.append((oid, 'out_for_delivery', at(),
                                       'Route 12, ETA 45 min'))
            elif status == 'ready':
                if pwe and sim_dt > pwe:
                    # Window closed: late-comers mostly collect, the rest no-show
                    # (noshow_rate gates the uncalled share; restock happens in
                    # the shrinkage model as 'returned' goods implicitly).
                    if random.random() < (1.0 - cfg.online.noshow_rate * 4):
                        done = at(pwe)
                        updates.append(('completed', done, oid))
                        events.append((oid, 'picked_up', done,
                                       'Late pickup past window'))
                    else:
                        # no_show: window closed, goods go back to store stock
                        # later via shrinkage/restock review — completed_dt
                        # stays NULL (order was never completed).
                        updates.append(('no_show', None, oid))
                        events.append((oid, 'no_show', at(pwe),
                                       'Pickup window closed, no collection'))
                elif pws and sim_dt < pws - pickup_grace:
                    # The customer's window has not opened yet: the goods are
                    # staged but nothing has been collected. An unguarded
                    # dice roll here is what stamped a pickup completed at an
                    # hour that precedes its own placement (t_c9ea180f).
                    continue
                elif random.random() < 0.35:
                    done = at(pws - pickup_grace if pws else None)
                    updates.append(('completed', done, oid))
                    events.append((oid, 'picked_up', done, None))
            elif status == 'out_for_delivery':
                if promised and sim_dt < promised - delivery_grace:
                    # Still on the road. The promise is the earliest a driver
                    # can plausibly arrive, so the long tail extends FORWARD
                    # from it instead of completing before the order left.
                    continue
                if random.random() < 0.6:
                    done = at(promised - delivery_grace if promised else None)
                    updates.append(('completed', done, oid))
                    events.append((oid, 'delivered', done, 'Left at door'))

        if skipped:
            log.warning(
                "online lifecycle: skipped %d order(s) whose placed_dt is after "
                "the pass clock %s — a caller is passing a sim_dt behind the "
                "rows it is asked to advance", skipped, sim_dt)
        if late:
            log.warning(
                "online lifecycle: %d order(s) were already past their %d h "
                "fulfillment window when the pass clock reached %s — a GAP in "
                "the timeline (a retention hole or a replay). Their instants are "
                "derived from the order, inside [placed_dt, placed_dt + %d h], "
                "not stamped with the pass clock (t_e1278564)",
                late, cfg.online.max_fulfillment_hours, sim_dt,
                cfg.online.max_fulfillment_hours)

        if updates:
            execute_values(cur, """
                UPDATE online.orders AS o
                SET status = v.st,
                    completed_dt = NULLIF(v.cd, '')::timestamptz,
                    updated_at = NOW()
                FROM (VALUES %s) AS v(st, cd, id)
                WHERE o.order_id = v.id::uuid
            """, [(st, cd.isoformat(sep=' ') if cd else '', oid)
                  for st, cd, oid in updates])
        if events:
            execute_values(cur, """
                INSERT INTO online.order_events (order_id, event_type, event_dt, note)
                VALUES %s
            """, events,
            template="(%s::uuid,%s,%s,%s)")
        conn.commit()
    return len(events)


def fetch_open_online_orders(conn) -> List[Dict]:
    with conn.cursor() as cur:
        cur.execute("""
            SELECT order_id::text, fulfillment_type, status, placed_dt
            FROM online.orders
            WHERE status IN ('placed','confirmed','picking','ready','out_for_delivery')
        """)
        return [{'order_id': r[0], 'fulfillment_type': r[1], 'status': r[2],
                 'placed_dt': r[3]} for r in cur.fetchall()]
