"""
Cross-schema data connectivity & referential integrity harness (Verisim #11).

This module is the single source of truth for the cross-schema integrity
assertions that the grocery generator must satisfy. It is consumed by:

  * ``test_cross_schema_integrity.py``  — pytest runner (DB + DB-free checks)
  * ``grocery/generator/sql/check_cross_schema_integrity.sql`` — generated,
    human-readable copy for DBAs / manual runs via psql.

Two assertion classes
----------------------
* ``hard_fk``   — a child key references a parent row that does not exist.
  Postgres FK constraints already prevent these at write time, so these
  mostly confirm constraints are intact (and catch any table the FK graph
  missed). An orphan row == failure.
* ``semantic_type`` — the key *exists* (FK satisfied) but points at the wrong
  *kind* of parent. These are NOT FK-enforced and are the highest-risk gaps:
  e.g. ``ordering.store_orders.store_location_id`` must resolve to a location
  whose ``location_type = 'store'``, not a warehouse or DC. An orphan row ==
  failure.
* ``temporal`` — the key and its parent both exist, but the *window* on the
  parent does not cover the child's timestamp: a coupon/deal-tagged line item
  whose ``transaction_dt`` falls outside the promotion's
  ``valid_from``/``valid_until``. Also NOT FK-enforced, and the same invariant
  data-lab asserts with ``assert_coupon_dates_valid`` /
  ``assert_deal_dates_valid`` (verisim card t_01b4fe4f: 24k coupon + 7k deal
  items were outside their promo's window). An offending row == failure.

Partial-day tolerance
---------------------
The generator only runs the supply-chain block (orders -> fulfillment ->
transport -> receipts -> shrinkage) at the hour-0 midnight boundary. A
*partial* backfill day (today) therefore legitimately has downstream rows
missing. Every assertion below scopes to *completed* days
(``<ts>::date < CURRENT_DATE``) so a mid-generation snapshot does not produce
false orphans.

Run against a live grocery DB::

    python -m grocery.generator.tests.cross_schema_integrity \\
        postgresql://verisim:verisim@127.0.0.1:5499/grocery

Exit code is non-zero if any assertion returns orphan rows.
"""
from __future__ import annotations

import sys
from dataclasses import dataclass
from typing import List, Optional, Tuple


@dataclass(frozen=True)
class AssertionSpec:
    """One cross-schema integrity check."""

    id: str
    dimension: str  # 'hard_fk' or 'semantic_type'
    title: str
    sql: str  # SELECT returning orphan rows; 0 rows == pass
    # Why the assertion is shaped the way it is — carried into the committed
    # .sql copy so the scope of a check can never be read without its reason.
    note: str = ""


# ---------------------------------------------------------------------------
# Assertion definitions
# ---------------------------------------------------------------------------
# Convention: every query is a SELECT that returns the offending child rows.
# Empty result set == integrity holds. All time-bounded tables add a
# "completed day" filter (< CURRENT_DATE) so partial backfill days are skipped.

# ---- Retention floors: two closed residue bands, not a convenience --------
# The source DB is trimmed by data-lab's retention job (`apply_retention.py
# --target source`, 31 days today). Two deletes made before the guards that now
# prevent them landed left a band of rows that cannot be repaired from what
# survives, and both bands are closed: no run since the guards landed can add a
# row to them. These two assertions therefore start on the first business date
# after the residue, the way the warehouse's
# `assert_transaction_header_matches_lines` starts at its `pos_header_lines_since`
# var (2026-10-30, same floor as SEMA-33 below).
#
# Measured 2026-12-07 on dev/106: 60 half-deleted headers dated 2026-10-24..10-29
# (SEMA-33) and 13 punch-less days dated 2026-10-24..11-05 (SEMA-35), and 0 of
# either on or after these floors. Every surviving POS row in both bands is held
# by a `pos.returns` row dated 2026-11-06..11-17, still inside the 31-day window;
# under the family rule (t_713d0342) each family is deleted whole once its
# holding return ages out, so the bands themselves disappear on 2026-12-19.
# These constants are a quarantine for that closed band — lower them (the notes
# say how) once retention has removed it.
SEMA33_FLOOR = "2026-10-30"  # one day after the last half-deleted header
SEMA35_FLOOR = "2026-11-06"  # one day after the last punch-less trading day

ASSERTIONS: List[AssertionSpec] = [
    # ---- HARD FK ORPHANS (cross-schema) -----------------------------------
    AssertionSpec(
        id="HARD-01",
        dimension="hard_fk",
        title="inv.stock_levels.location_id → hr.locations",
        sql="""
            SELECT sl.stock_id, sl.location_id
            FROM inv.stock_levels sl
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = sl.location_id)
        """,
    ),
    AssertionSpec(
        id="HARD-02",
        dimension="hard_fk",
        title="inv.stock_levels.product_id → pos.products",
        sql="""
            SELECT sl.stock_id, sl.product_id
            FROM inv.stock_levels sl
            WHERE NOT EXISTS (
                SELECT 1 FROM pos.products p WHERE p.product_id = sl.product_id)
        """,
    ),
    AssertionSpec(
        id="HARD-03",
        dimension="hard_fk",
        title="inv.receipts.location_id → hr.locations",
        sql="""
            SELECT r.receipt_id, r.location_id
            FROM inv.receipts r
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = r.location_id)
              AND r.received_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-04",
        dimension="hard_fk",
        title="inv.receipts.load_id → transport.loads",
        sql="""
            SELECT r.receipt_id, r.load_id
            FROM inv.receipts r
            WHERE r.load_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM transport.loads l WHERE l.load_id = r.load_id)
              AND r.received_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-05",
        dimension="hard_fk",
        title="inv.receipt_items.product_id → pos.products",
        sql="""
            SELECT ri.receipt_item_id, ri.product_id
            FROM inv.receipt_items ri
            JOIN inv.receipts r ON r.receipt_id = ri.receipt_id
            WHERE NOT EXISTS (
                SELECT 1 FROM pos.products p WHERE p.product_id = ri.product_id)
              AND r.received_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-06",
        dimension="hard_fk",
        title="inv.shrinkage_events.product_id → pos.products",
        sql="""
            SELECT se.shrinkage_id, se.product_id
            FROM inv.shrinkage_events se
            WHERE NOT EXISTS (
                SELECT 1 FROM pos.products p WHERE p.product_id = se.product_id)
              AND se.recorded_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-07",
        dimension="hard_fk",
        title="inv.shrinkage_events.location_id → hr.locations",
        sql="""
            SELECT se.shrinkage_id, se.location_id
            FROM inv.shrinkage_events se
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = se.location_id)
              AND se.recorded_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-08",
        dimension="hard_fk",
        title="pos.transaction_items.product_id → pos.products",
        sql="""
            SELECT ti.item_id, ti.product_id
            FROM pos.transaction_items ti
            JOIN pos.transactions t ON t.transaction_id = ti.transaction_id
            WHERE NOT EXISTS (
                SELECT 1 FROM pos.products p WHERE p.product_id = ti.product_id)
              AND t.transaction_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-09",
        dimension="hard_fk",
        title="pos.transactions.location_id → hr.locations",
        sql="""
            SELECT t.transaction_id, t.location_id
            FROM pos.transactions t
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = t.location_id)
              AND t.transaction_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-10",
        dimension="hard_fk",
        title="pos.transactions.employee_id → hr.employees",
        sql="""
            SELECT t.transaction_id, t.employee_id
            FROM pos.transactions t
            WHERE t.employee_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM hr.employees e WHERE e.employee_id = t.employee_id)
              AND t.transaction_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-11",
        dimension="hard_fk",
        title="pos.transactions.member_id → pos.loyalty_members",
        sql="""
            SELECT t.transaction_id, t.member_id
            FROM pos.transactions t
            WHERE t.member_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM pos.loyalty_members m WHERE m.member_id = t.member_id)
              AND t.transaction_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-12",
        dimension="hard_fk",
        title="timeclock.events.employee_id → hr.employees",
        sql="""
            SELECT e.event_id, e.employee_id
            FROM timeclock.events e
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.employees emp WHERE emp.employee_id = e.employee_id)
              AND e.event_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-13",
        dimension="hard_fk",
        title="timeclock.events.location_id → hr.locations",
        sql="""
            SELECT e.event_id, e.location_id
            FROM timeclock.events e
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = e.location_id)
              AND e.event_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-14",
        dimension="hard_fk",
        title="ordering.store_orders.store_location_id → hr.locations",
        sql="""
            SELECT so.order_id, so.store_location_id
            FROM ordering.store_orders so
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = so.store_location_id)
              AND so.created_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-15",
        dimension="hard_fk",
        title="ordering.store_orders.warehouse_location_id → hr.locations",
        sql="""
            SELECT so.order_id, so.warehouse_location_id
            FROM ordering.store_orders so
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = so.warehouse_location_id)
              AND so.created_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-16",
        dimension="hard_fk",
        title="fulfillment.orders.store_order_id → ordering.store_orders",
        sql="""
            SELECT fo.fulfillment_id, fo.store_order_id
            FROM fulfillment.orders fo
            WHERE NOT EXISTS (
                SELECT 1 FROM ordering.store_orders so WHERE so.order_id = fo.store_order_id)
              AND fo.created_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-17",
        dimension="hard_fk",
        title="transport.load_items.store_order_id → ordering.store_orders",
        sql="""
            SELECT li.item_id, li.store_order_id
            FROM transport.load_items li
            WHERE li.store_order_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM ordering.store_orders so WHERE so.order_id = li.store_order_id)
              AND li.load_id IN (
                SELECT load_id FROM transport.loads WHERE created_at::date < CURRENT_DATE)
        """,
    ),
    AssertionSpec(
        id="HARD-18",
        dimension="hard_fk",
        title="transport.load_items.fulfillment_id → fulfillment.orders",
        sql="""
            SELECT li.item_id, li.fulfillment_id
            FROM transport.load_items li
            WHERE li.fulfillment_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM fulfillment.orders fo WHERE fo.fulfillment_id = li.fulfillment_id)
              AND li.load_id IN (
                SELECT load_id FROM transport.loads WHERE created_at::date < CURRENT_DATE)
        """,
    ),
    AssertionSpec(
        id="HARD-19",
        dimension="hard_fk",
        title="transport.loads.truck_id → transport.trucks",
        sql="""
            SELECT l.load_id, l.truck_id
            FROM transport.loads l
            WHERE NOT EXISTS (
                SELECT 1 FROM transport.trucks tr WHERE tr.truck_id = l.truck_id)
              AND l.created_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-20",
        dimension="hard_fk",
        title="hr.schedules.employee_id → hr.employees",
        sql="""
            SELECT s.schedule_id, s.employee_id
            FROM hr.schedules s
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.employees e WHERE e.employee_id = s.employee_id)
              AND s.scheduled_date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-21",
        dimension="hard_fk",
        title="hr.schedules.location_id → hr.locations",
        sql="""
            SELECT s.schedule_id, s.location_id
            FROM hr.schedules s
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = s.location_id)
              AND s.scheduled_date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-22",
        dimension="hard_fk",
        title="pricing.ad_items.product_id → pos.products",
        sql="""
            SELECT ai.ad_item_id, ai.product_id
            FROM pricing.ad_items ai
            WHERE NOT EXISTS (
                SELECT 1 FROM pos.products p WHERE p.product_id = ai.product_id)
        """,
    ),
    AssertionSpec(
        id="HARD-23",
        dimension="hard_fk",
        title="inv.stockout_events.product_id → pos.products",
        sql="""
            SELECT se.stockout_id, se.product_id
            FROM inv.stockout_events se
            WHERE NOT EXISTS (
                SELECT 1 FROM pos.products p WHERE p.product_id = se.product_id)
              AND se.event_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-24",
        dimension="hard_fk",
        title="inv.stockout_events.location_id → hr.locations",
        sql="""
            SELECT se.stockout_id, se.location_id
            FROM inv.stockout_events se
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = se.location_id)
              AND se.event_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-25",
        dimension="hard_fk",
        title="inv.stockout_events.pos_transaction_id → pos.transactions (when channel='pos')",
        sql="""
            SELECT se.stockout_id, se.pos_transaction_id
            FROM inv.stockout_events se
            WHERE se.channel = 'pos'
              AND se.pos_transaction_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM pos.transactions t
                WHERE t.transaction_id = se.pos_transaction_id)
              AND se.event_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-26",
        dimension="hard_fk",
        title="inv.stockout_events.online_order_id → online.orders (when channel='online')",
        sql="""
            SELECT se.stockout_id, se.online_order_id
            FROM inv.stockout_events se
            WHERE se.channel = 'online'
              AND se.online_order_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM online.orders o
                WHERE o.order_id = se.online_order_id)
              AND se.event_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-25b",
        dimension="hard_fk",
        title=("inv.stockout_events.pos_transaction_item_id → pos.transaction_items, "
               "and that line belongs to this row's OWN basket (t_09e8b318)"),
        note="""
Two distinct failures in one check, because they have opposite fixes: a
dangling id is a lost parent, while a line that exists but belongs to a
DIFFERENT transaction is a mismatched join — the generator handing one
basket's loss to another's line. The DB enforces the first with an FK, and
`stockout_line_parent_matches_basket` can only check that SOME basket is
named, not that it is the RIGHT one; a CHECK cannot join. So this is the only
place the cross-table half is verified.

The two LINE-grain columns arrive on an existing data dir through
`standalone/migrations/007_stockout_line_grain.sql`; on a volume that has never
run that file this block raises `UndefinedColumn`, which is why the pytest
harness registers HARD-25b in TABLE_OR_COLUMN_OPTIONAL (probe on the column).
        """,
        sql="""
            SELECT se.stockout_id, se.pos_transaction_item_id
            FROM inv.stockout_events se
            JOIN pos.transaction_items ti
              ON ti.item_id = se.pos_transaction_item_id
            WHERE ti.transaction_id IS DISTINCT FROM se.pos_transaction_id
              AND se.event_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-26b",
        dimension="hard_fk",
        title=("inv.stockout_events.online_order_item_id → online.order_items, "
               "and that line belongs to this row's OWN order"),
        note="""
Not symmetry for its own sake — online is the LARGER population of the
basket-vs-line shape (22,233 parented rows at `fulfilled_quantity = 0` on
CT107), so a POS-only check would leave the bigger channel unverified.
        """,
        sql="""
            SELECT se.stockout_id, se.online_order_item_id
            FROM inv.stockout_events se
            JOIN online.order_items oi
              ON oi.item_id = se.online_order_item_id
            WHERE oi.order_id IS DISTINCT FROM se.online_order_id
              AND se.event_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-27",
        dimension="hard_fk",
        title="inv.sku_demand_daily.product_id → pos.products",
        sql="""
            SELECT sd.product_id, sd.demand_date
            FROM inv.sku_demand_daily sd
            WHERE NOT EXISTS (
                SELECT 1 FROM pos.products p WHERE p.product_id = sd.product_id)
        """,
    ),
    AssertionSpec(
        id="HARD-28",
        dimension="hard_fk",
        title="inv.sku_demand_daily.location_id → hr.locations",
        sql="""
            SELECT sd.location_id, sd.demand_date
            FROM inv.sku_demand_daily sd
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = sd.location_id)
        """,
    ),
    # ---- VENDOR / SHORT-SHIP / CREDIT-MEMO FKs (t_57b1a1ab) -------------
    # The vendor relationship is a set of new foreign keys. They are all
    # NOT NULL on their child, so a live DB should never see an orphan — but
    # the point of listing them is that a future edit to one of these tables
    # cannot quietly drop the link the whole vendor-performance story rests on.
    AssertionSpec(
        id="HARD-29",
        dimension="hard_fk",
        title="inv.products.supplier_id → inv.suppliers",
        sql="""
            SELECT ip.inv_product_id, ip.supplier_id
            FROM inv.products ip
            WHERE ip.supplier_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM inv.suppliers s
                WHERE s.supplier_id = ip.supplier_id)
        """,
    ),
    AssertionSpec(
        id="HARD-30",
        dimension="hard_fk",
        title="inv.receipts.supplier_id → inv.suppliers",
        sql="""
            SELECT r.receipt_id, r.supplier_id
            FROM inv.receipts r
            WHERE r.supplier_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM inv.suppliers s
                WHERE s.supplier_id = r.supplier_id)
        """,
    ),
    AssertionSpec(
        id="HARD-31",
        dimension="hard_fk",
        title="inv.supplier_delivery_schedules.supplier_id → inv.suppliers",
        sql="""
            SELECT ds.schedule_id, ds.supplier_id
            FROM inv.supplier_delivery_schedules ds
            WHERE NOT EXISTS (
                SELECT 1 FROM inv.suppliers s
                WHERE s.supplier_id = ds.supplier_id)
        """,
    ),
    AssertionSpec(
        id="HARD-32",
        dimension="hard_fk",
        title="inv.short_ship_events.fulfillment_item_id → fulfillment.items",
        note="""
A DSD short-ship has NO fulfillment behind it (t_d74d67a3), so the column is
NULL for detected_source = 'dsd_delivery' and this anti-join must skip those
rows — otherwise every DSD short reads as an orphaned FK.
        """,
        sql="""
            SELECT se.short_ship_id, se.fulfillment_item_id
            FROM inv.short_ship_events se
            WHERE se.fulfillment_item_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM fulfillment.items fi
                WHERE fi.item_id = se.fulfillment_item_id)
              AND se.event_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-33",
        dimension="hard_fk",
        title="inv.short_ship_events.supplier_id → inv.suppliers",
        sql="""
            SELECT se.short_ship_id, se.supplier_id
            FROM inv.short_ship_events se
            WHERE NOT EXISTS (
                SELECT 1 FROM inv.suppliers s
                WHERE s.supplier_id = se.supplier_id)
              AND se.event_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-34",
        dimension="hard_fk",
        title="inv.short_ship_events.location_id → hr.locations",
        sql="""
            SELECT se.short_ship_id, se.location_id
            FROM inv.short_ship_events se
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = se.location_id)
              AND se.event_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-35",
        dimension="hard_fk",
        title="inv.supplier_credit_memos.short_ship_id → inv.short_ship_events",
        sql="""
            SELECT m.credit_memo_id, m.short_ship_id
            FROM inv.supplier_credit_memos m
            WHERE NOT EXISTS (
                SELECT 1 FROM inv.short_ship_events se
                WHERE se.short_ship_id = m.short_ship_id)
        """,
    ),
    AssertionSpec(
        id="HARD-36",
        dimension="hard_fk",
        title="inv.supplier_credit_memos.supplier_id → inv.suppliers",
        sql="""
            SELECT m.credit_memo_id, m.supplier_id
            FROM inv.supplier_credit_memos m
            WHERE NOT EXISTS (
                SELECT 1 FROM inv.suppliers s
                WHERE s.supplier_id = m.supplier_id)
        """,
    ),
    AssertionSpec(
        id="HARD-37",
        dimension="hard_fk",
        title="inv.dsd_deliveries.schedule_id → inv.supplier_delivery_schedules",
        sql="""
            SELECT d.dsd_delivery_id, d.schedule_id
            FROM inv.dsd_deliveries d
            WHERE NOT EXISTS (
                SELECT 1 FROM inv.supplier_delivery_schedules ds
                WHERE ds.schedule_id = d.schedule_id)
              AND d.delivery_date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="HARD-38",
        dimension="hard_fk",
        title="inv.dsd_delivery_items.dsd_delivery_id → inv.dsd_deliveries",
        sql="""
            SELECT i.dsd_item_id, i.dsd_delivery_id
            FROM inv.dsd_delivery_items i
            WHERE NOT EXISTS (
                SELECT 1 FROM inv.dsd_deliveries d
                WHERE d.dsd_delivery_id = i.dsd_delivery_id)
        """,
    ),
    AssertionSpec(
        id="HARD-39",
        dimension="hard_fk",
        title="inv.dsd_deliveries.supplier_id → inv.suppliers, and it must be a DSD vendor",
        sql="""
            SELECT d.dsd_delivery_id, d.supplier_id, s.fulfillment_model
            FROM inv.dsd_deliveries d
            JOIN inv.suppliers s ON s.supplier_id = d.supplier_id
            WHERE s.fulfillment_model <> 'dsd'
              AND d.delivery_date < CURRENT_DATE
        """,
    ),

    AssertionSpec(
        id="HARD-40",
        dimension="semantic_type",
        title="pos.loyalty_point_transactions — one direction per row, and never a negative balance",
        note="""
The ledger was credit-only: 534,250 `purchase` / `tier_upgrade` / `bonus`
rows, zero `redemption` rows, so every redemption metric downstream published
a structural zero (t_74280120). A row that both earns and redeems is equally
wrong — it double-counts the event — and a redemption larger than the balance
would show as a negative `balance_after`. All three are source-side facts, so
they belong in the sweep rather than only in a model test. No time filter:
the invariant is per row and cannot be transiently violated by a partial day.
        """,
        sql="""
            SELECT pt_id, member_id, points_earned, points_redeemed, balance_after
            FROM pos.loyalty_point_transactions
            WHERE (points_earned > 0) = (points_redeemed > 0)
               OR balance_after < 0
        """,
    ),
    AssertionSpec(
        id="HARD-41",
        dimension="semantic_type",
        title="pos.coupons.max_uses — the redemption-rate denominator exists",
        note="""
`mart_promotion_redemption.redemption_rate_pct` divides `uses_count` by
`max_uses`. Every coupon was seeded with a NULL cap, so the mart published
100 % NULL even where the redemption count was real (t_74280120). Seeding now
writes a cap and `pos.backfill_coupon_max_uses()` repairs legacy rows at
boot; this assertion is what notices if either path stops running.
        """,
        sql="""
            SELECT coupon_id, code, uses_count
            FROM pos.coupons
            WHERE max_uses IS NULL
        """,
    ),
    AssertionSpec(
        id="HARD-42",
        dimension="semantic_type",
        title="pos.loyalty_point_transactions — balance_after is the member's chain up to that row",
        note="""
The ledger is a CHAIN, and HARD-40 could only see one row at a time — the
sign, not the arithmetic. `balance_after` must equal the sum of
`points_earned - points_redeemed` over that member's rows AT OR BEFORE it,
in the ledger's canonical order: `(transaction_dt, pt_id)`, with an opening
`bonus` row (no transaction) ahead of everything (hence `-infinity`).

The order is not incidental. `_record_loyalty_points` used to derive
`balance_after` from a whole-ledger SUM, so a forced backfill of a window
narrower than a member's history re-derived the replayed rows against rows
that came later and were funded by the rows the clear had just deleted: 0
offenders on one pass over 14..16, **11** after a one-day replay (one member
at -399), on the supported force-backfill path (t_4df9f782). The writer now
anchors on "rows strictly before this instant" and `settle_loyalty_ledger`
re-derives everything from a pass's start, so this holds by construction;
it is asserted because "by construction" is exactly what the next writer
will break.

Completed-day filter: a row's prefix is entirely in the past, so today's
rows are excluded rather than checked against a chain that realtime is still
extending (the harness requires the filter on any time-bounded column).
        """,
        sql="""
            SELECT pt_id, member_id, balance_after, chain
            FROM (
                SELECT lpt.pt_id, lpt.member_id, lpt.balance_after,
                       SUM(lpt.points_earned - lpt.points_redeemed) OVER (
                           PARTITION BY lpt.member_id
                           ORDER BY COALESCE(t.transaction_dt,
                                             TIMESTAMPTZ '-infinity'),
                                    lpt.pt_id
                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                       ) AS chain
                FROM pos.loyalty_point_transactions lpt
                LEFT JOIN pos.transactions t
                       ON t.transaction_id = lpt.transaction_id
                WHERE t.transaction_dt IS NULL
                   OR t.transaction_dt < CURRENT_DATE
            ) s
            WHERE balance_after <> chain
        """,
    ),
    AssertionSpec(
        id="HARD-43",
        dimension="semantic_type",
        title="pos.loyalty_members.points_balance is the end of the member's ledger",
        note="""
`points_balance` is a STATE column that nothing unwinds: the forced-backfill
clear deletes a window's ledger rows and leaves the member row holding the
points those rows earned, so the two disagree by the whole of the deleted
window (t_4df9f782). It is now DERIVED — recomputed from the ledger at the
end of every backfill pass and after every batch — so the invariant is that
the column is the member's ledger total, full stop. Measured 0 offenders on
a healthy data dir (815,955 rows) and 300 of 300 after a narrow replay with
the old code.
        """,
        sql="""
            SELECT lm.member_id, lm.points_balance,
                   COALESCE(l.total, 0) AS ledger_total
            FROM pos.loyalty_members lm
            LEFT JOIN (
                SELECT lpt.member_id,
                       SUM(lpt.points_earned - lpt.points_redeemed)::INT AS total
                FROM pos.loyalty_point_transactions lpt
                GROUP BY lpt.member_id
            ) l ON l.member_id = lm.member_id
            WHERE lm.points_balance <> COALESCE(l.total, 0)
        """,
    ),

    # ---- SEMANTIC TYPE MISMATCHES (NOT FK-enforced) ----------------------
    AssertionSpec(
        id="SEMA-01",
        dimension="semantic_type",
        title="ordering.store_orders.store_location_id must be a STORE location",
        sql="""
            SELECT so.order_id, so.store_location_id, l.location_type
            FROM ordering.store_orders so
            JOIN hr.locations l ON l.location_id = so.store_location_id
            WHERE l.location_type <> 'store'
              AND so.created_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-02",
        dimension="semantic_type",
        title="ordering.store_orders.warehouse_location_id must be WAREHOUSE/DC",
        sql="""
            SELECT so.order_id, so.warehouse_location_id, l.location_type
            FROM ordering.store_orders so
            JOIN hr.locations l ON l.location_id = so.warehouse_location_id
            WHERE l.location_type NOT IN ('warehouse', 'dc')
              AND so.created_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-03",
        dimension="semantic_type",
        title="transport.loads.warehouse_location_id must be WAREHOUSE/DC",
        sql="""
            SELECT l.load_id, l.warehouse_location_id, loc.location_type
            FROM transport.loads l
            JOIN hr.locations loc ON loc.location_id = l.warehouse_location_id
            WHERE loc.location_type NOT IN ('warehouse', 'dc')
              AND l.created_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-04",
        dimension="semantic_type",
        title="transport.loads.destination_location_id must be a STORE location",
        sql="""
            SELECT l.load_id, l.destination_location_id, loc.location_type
            FROM transport.loads l
            JOIN hr.locations loc ON loc.location_id = l.destination_location_id
            WHERE loc.location_type <> 'store'
              AND l.created_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-05",
        dimension="semantic_type",
        title="fulfillment.orders.warehouse_location_id must be WAREHOUSE/DC",
        sql="""
            SELECT fo.fulfillment_id, fo.warehouse_location_id, loc.location_type
            FROM fulfillment.orders fo
            JOIN hr.locations loc ON loc.location_id = fo.warehouse_location_id
            WHERE loc.location_type NOT IN ('warehouse', 'dc')
              AND fo.created_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-06",
        dimension="semantic_type",
        title="transport.loads.driver_id must be a TRANSPORT-department employee at a warehouse",
        sql="""
            SELECT l.load_id, l.driver_id, e.department, el.location_type
            FROM transport.loads l
            JOIN hr.employees e ON e.employee_id = l.driver_id
            JOIN hr.locations el ON el.location_id = e.location_id
            WHERE (e.department <> 'transport' OR el.location_type <> 'warehouse')
              AND l.created_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-07",
        dimension="semantic_type",
        title="fulfillment.orders.assigned_to must be a WAREHOUSE-department employee at a warehouse",
        sql="""
            SELECT fo.fulfillment_id, fo.assigned_to, e.department, el.location_type
            FROM fulfillment.orders fo
            JOIN hr.employees e ON e.employee_id = fo.assigned_to
            JOIN hr.locations el ON el.location_id = e.location_id
            WHERE (e.department <> 'warehouse' OR el.location_type <> 'warehouse')
              AND fo.created_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-08",
        dimension="semantic_type",
        title="ordering.store_orders.created_by must be a MANAGEMENT employee",
        sql="""
            SELECT so.order_id, so.created_by, e.department
            FROM ordering.store_orders so
            JOIN hr.employees e ON e.employee_id = so.created_by
            WHERE e.department <> 'management'
              AND so.created_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-09",
        dimension="semantic_type",
        title="ordering.store_orders.approved_by must be a MANAGEMENT employee",
        sql="""
            SELECT so.order_id, so.approved_by, e.department
            FROM ordering.store_orders so
            JOIN hr.employees e ON e.employee_id = so.approved_by
            WHERE e.department <> 'management'
              AND so.created_at::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-10",
        dimension="semantic_type",
        title="transport.load_items reconcile: each load_item.fulfillment_id exists",
        sql="""
            SELECT li.item_id, li.load_id, li.fulfillment_id
            FROM transport.load_items li
            WHERE li.fulfillment_id IS NOT NULL
              AND li.load_id IN (
                SELECT load_id FROM transport.loads WHERE created_at::date < CURRENT_DATE)
              AND NOT EXISTS (
                SELECT 1 FROM fulfillment.items fi
                WHERE fi.fulfillment_id = li.fulfillment_id)
        """,
    ),
    # ---- STOCKOUT / LOST-SALE SEMANTICS (t_959cd040) ----------------------
    # The FK on stockout_events.*_id already guarantees the parent row exists,
    # and the table's CHECK constraints already enforce the quantity arithmetic
    # and the single-parent rule. What none of those can check is the
    # cross-table invariant that matters to a safety-stock analyst: the sales
    # feed must not book more units of an item than the store actually had.
    AssertionSpec(
        id="SEMA-11",
        dimension="semantic_type",
        title="inv.stockout_events: a POS row must not also carry an online_order_id (and vice versa)",
        sql="""
            SELECT se.stockout_id, se.channel, se.pos_transaction_id,
                   se.online_order_id
            FROM inv.stockout_events se
            WHERE se.event_dt::date < CURRENT_DATE
              AND ((se.channel = 'pos'     AND se.online_order_id IS NOT NULL)
                OR (se.channel = 'online' AND se.pos_transaction_id IS NOT NULL))
        """,
    ),
    AssertionSpec(
        id="SEMA-12",
        dimension="semantic_type",
        title="a parented POS stockout's product must have a rung-up line at exactly fulfilled_quantity",
        sql="""
            SELECT se.stockout_id, se.pos_transaction_id, se.fulfilled_quantity
            FROM inv.stockout_events se
            WHERE se.channel = 'pos'
              AND se.pos_transaction_id IS NOT NULL
              AND se.event_dt::date < CURRENT_DATE
              -- Only rows that were actually PART of the sale are checked. A
              -- basket can be partly fulfilled: the short product's line is
              -- dropped (quantity would be 0, which transaction_items forbids)
              -- while the parent's other lines are written normally. That is
              -- correct behaviour, so a stockout with fulfilled_quantity = 0
              -- legitimately has no matching line — and demanding one would
              -- assert the defect back into the model.
              AND se.fulfilled_quantity > 0
              AND NOT EXISTS (
                SELECT 1
                FROM pos.transaction_items ti
                WHERE ti.transaction_id = se.pos_transaction_id
                  AND ti.product_id = se.product_id
                  AND ti.quantity = se.fulfilled_quantity)
        """,
    ),
    AssertionSpec(
        id="SEMA-12b",
        dimension="semantic_type",
        title=("a stockout's LINE parent is set exactly when the line was rung "
               "up, and it names a line of exactly fulfilled_quantity (t_09e8b318)"),
        note="""
SEMA-12 above is the BASKET-grain arm: it passes if ANY transaction_items row
of the basket matches on (product, quantity), which is the ambiguity this card
removed — `choose_products` draws with replacement, so a basket can hold the
same product twice and that pair is not a key. At line grain the stockout names
ONE line, so "the till rang up less than the feed claims" becomes falsifiable.

Both halves live in one assertion because they fail for one reason: the writer
named the wrong parent, or no parent at all. Reads the columns that arrive
through `migrations/007_stockout_line_grain.sql`, so the pytest harness
registers it in TABLE_OR_COLUMN_OPTIONAL (probe on the column).
        """,
        sql="""
            SELECT se.stockout_id, se.channel, se.fulfilled_quantity,
                   se.pos_transaction_item_id, se.online_order_item_id
            FROM inv.stockout_events se
            LEFT JOIN pos.transaction_items ti
              ON ti.item_id = se.pos_transaction_item_id
            LEFT JOIN online.order_items oi
              ON oi.item_id = se.online_order_item_id
            WHERE se.event_dt::date < CURRENT_DATE
              AND (
                (se.fulfilled_quantity > 0) IS DISTINCT FROM
                    (CASE se.channel
                         WHEN 'pos'    THEN se.pos_transaction_item_id IS NOT NULL
                         WHEN 'online' THEN se.online_order_item_id IS NOT NULL
                     END)
                OR (se.pos_transaction_item_id IS NOT NULL
                    AND ti.quantity IS DISTINCT FROM se.fulfilled_quantity)
                OR (se.online_order_item_id IS NOT NULL
                    AND oi.quantity IS DISTINCT FROM se.fulfilled_quantity)
              )
        """,
    ),
    AssertionSpec(
        id="SEMA-13",
        dimension="semantic_type",
        title="the daily demand ledger must reconcile (requested = fulfilled + lost) for every row",
        sql="""
            SELECT sd.location_id, sd.product_id, sd.demand_date,
                   sd.requested_units, sd.fulfilled_units, sd.lost_units
            FROM inv.sku_demand_daily sd
            WHERE sd.lost_units <> sd.requested_units - sd.fulfilled_units
               OR sd.requested_units < sd.fulfilled_units
        """,
    ),
    # ---- VENDOR SEMANTICS (t_57b1a1ab) ----------------------------------
    # The invariants a procurement analyst's mart rests on, none of which a
    # foreign key or a CHECK can express. Each is a claim about the GENERATOR's
    # behaviour — that it blames the right vendor, prices a shortfall the way
    # the receipt priced the goods, and never claims against a vendor whose
    # terms do not allow it.
    AssertionSpec(
        id="SEMA-14",
        dimension="semantic_type",
        title="a short-ship's vendor must be the vendor that supplies the product",
        note="""
SCOPED to short-ships written under the vendor assignment that is on disk now
(t_e57e4397, t_b6a60132).

`inv.products.supplier_id` is the product's CURRENT vendor; a short-ship
records the vendor that failed AT THAT MOMENT. Until t_e57e4397 the seed
re-drew the department->vendor map on every boot, so every restart re-pointed
the catalogue and left the short-ships already written pointing at the vendor
it had replaced. Measured on dev/106 on 2026-11-28: 17,412 of 21,627 rows
orphaned, and every single one of them was written before that boot's re-seed
(20:21:16); every short-ship written after it was clean. test/107 showed 0 only
because its data dir had been re-created 3 minutes later.

That history is NOT repairable by migration: the vendor that supplied the
goods at the time is recorded nowhere except in these rows, so re-pointing a
product cannot make them agree without falsifying the attribution they carry.
The seed now keeps the stored assignment, and `inv.products.supplier_assigned_at`
records when each product's CURRENT vendor was installed — it moves only when
the seed re-points `supplier_id`, never when it restates the promised lead time
or the denormalised vendor name (t_b6a60132). This assertion therefore compares
each product's short-ships written since THAT PRODUCT'S OWN assignment, so a
lead-time restatement cannot narrow the window to an empty, passing set. A live
write-path bug — a short-ship recorded against the wrong vendor the moment it is
written — is still caught.
""",
        sql="""
            SELECT se.short_ship_id, se.product_id, se.supplier_id,
                   ip.supplier_id AS product_supplier_id
            FROM inv.short_ship_events se
            JOIN inv.products ip ON ip.product_id = se.product_id
            WHERE se.supplier_id IS DISTINCT FROM ip.supplier_id
              AND se.event_dt::date < CURRENT_DATE
              -- Only rows written under the assignment that is on disk now.
              -- `ip.supplier_assigned_at` moves only when the seed actually
              -- re-points this product's vendor — a lead-time restatement
              -- leaves it alone — so each product is checked from its own last
              -- vendor change onward; see the note above. A product the seed
              -- has never re-pointed is checked from its row's creation.
              AND se.created_at >= ip.supplier_assigned_at
        """,
    ),
    AssertionSpec(
        id="SEMA-15",
        dimension="semantic_type",
        title="a short_ship_event's quantities must match the fulfillment line it came from",
        sql="""
            SELECT se.short_ship_id, se.quantity_requested, se.quantity_picked,
                   fi.quantity_requested AS fi_requested,
                   fi.quantity_picked AS fi_picked
            FROM inv.short_ship_events se
            JOIN fulfillment.items fi ON fi.item_id = se.fulfillment_item_id
            WHERE (se.quantity_requested <> fi.quantity_requested
               OR se.quantity_picked <> fi.quantity_picked)
              AND se.event_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-16",
        dimension="semantic_type",
        title="a DSD short-ship must be flagged as detected at a DSD delivery",
        note="""
SCOPED to short-ships whose PARENT was written under the vendor assignment
that is on disk now (t_d51fc2ca, the seam SEMA-14 and SEMA-30 use).

`inv.short_ship_events.supplier_id` records the product's CURRENT vendor at
the moment the row is written (`record_short_ships` reads
`inv.products.supplier_id`), so a vendor change between a store order being
raised and its goods being received re-labels the receipt against the NEW
vendor. When the 1.3.22 coverage repair (t_b5339905) moved Deli from the
INACTIVE DSD vendor FRFP — whose shelves fall back to warehouse ordering by
design — to the ACTIVE DSD vendor KEHE, 158 Deli warehouse store orders had
already been raised (2026-12-30 00:00:44 .. 00:59:09), before that boot's
assignment at 07:15:52. Goods from them arrived at the receiving dock at
20:35:34 .. 23:56:44 and those short-ships took the current vendor (KEHE,
dsd) while `detected_source` stayed `'receiving'`: 411 rows on test/107 and
246 on prod/109, all 45 / 44 Deli SKUs across 3 stores. Those orders were
lawful warehouse-channel orders when raised and the vendor that supplied them
at the time is recorded nowhere, exactly the history SEMA-30 scopes out
(t_6dde0c4a).

An epoch clause on the short-ship's own `se.created_at` does NOT exclude
them: that clock is the receiving dock's write instant (20:35), already AFTER
the 07:15 assignment. The scope therefore reaches the ORIGINATING store order
through `se.fulfillment_id -> fulfillment.orders.store_order_id ->
ordering.store_orders.created_at` and compares that write clock to
`inv.products.supplier_assigned_at`. A `dsd_delivery` short has no
fulfillment parent (its CHECK ties that to the source), so its own write
clock is the only one there is; `COALESCE(so.created_at, se.created_at)`
selects the parent clock where it exists. A live wrong-channel short — a
receive of a post-assignment order, or a `dsd_delivery` against a warehouse
vendor — is written after that assignment and is still caught, and a fresh
seed has no history to scope out. Measured 2026-12-31 on test/107: 411
offenders unscoped, 0 scoped; on prod/109: 246 unscoped, 0 scoped.
""",
        sql="""
            SELECT se.short_ship_id, se.detected_source, s.fulfillment_model
            FROM inv.short_ship_events se
            JOIN inv.suppliers s ON s.supplier_id = se.supplier_id
            JOIN inv.products ip ON ip.product_id = se.product_id
            LEFT JOIN fulfillment.orders fo ON fo.fulfillment_id = se.fulfillment_id
            LEFT JOIN ordering.store_orders so ON so.order_id = fo.store_order_id
            WHERE ((s.fulfillment_model = 'dsd' AND se.detected_source = 'receiving')
               OR (s.fulfillment_model = 'warehouse' AND se.detected_source = 'dsd_delivery'))
              AND se.event_dt::date < CURRENT_DATE
              -- Only short-ships whose PARENT was written under the vendor
              -- assignment that is on disk now. A receiving short-ship's parent
              -- is the originating store order (`created_at`, not its own dock
              -- write instant, which can postdate a vendor change); a
              -- dsd_delivery short has no fulfillment parent, so its own write
              -- clock is the only one there is. See the note above.
              AND COALESCE(so.created_at, se.created_at) >= ip.supplier_assigned_at
        """,
    ),
    AssertionSpec(
        id="SEMA-17",
        dimension="semantic_type",
        title="a credit memo must exist only against a creditable short-ship",
        sql="""
            SELECT m.credit_memo_id, m.short_ship_id, se.is_creditable
            FROM inv.supplier_credit_memos m
            JOIN inv.short_ship_events se ON se.short_ship_id = m.short_ship_id
            WHERE NOT se.is_creditable
        """,
    ),
    AssertionSpec(
        id="SEMA-18",
        dimension="semantic_type",
        title="a credit memo's vendor, product and location must match the short-ship's",
        sql="""
            SELECT m.credit_memo_id, m.supplier_id, se.supplier_id,
                   m.product_id, se.product_id, m.location_id, se.location_id
            FROM inv.supplier_credit_memos m
            JOIN inv.short_ship_events se ON se.short_ship_id = m.short_ship_id
            WHERE m.supplier_id IS DISTINCT FROM se.supplier_id
               OR m.product_id IS DISTINCT FROM se.product_id
               OR m.location_id IS DISTINCT FROM se.location_id
        """,
    ),
    AssertionSpec(
        id="SEMA-19",
        dimension="semantic_type",
        title="a credit memo's amount must be the shortfall priced at the short-ship's cost",
        sql="""
            SELECT m.credit_memo_id, m.credit_amount, m.credit_quantity,
                   se.short_value, se.quantity_short
            FROM inv.supplier_credit_memos m
            JOIN inv.short_ship_events se ON se.short_ship_id = m.short_ship_id
            WHERE m.credit_quantity <> se.quantity_short
               OR m.credit_amount <> se.short_value
        """,
    ),
    AssertionSpec(
        id="SEMA-20",
        dimension="semantic_type",
        title="a submitted claim must be dated on or before its claim_deadline",
        sql="""
            SELECT m.credit_memo_id, m.submitted_dt, m.claim_deadline
            FROM inv.supplier_credit_memos m
            WHERE m.submitted_dt IS NOT NULL
              AND m.submitted_dt::date > m.claim_deadline
        """,
    ),
    AssertionSpec(
        id="SEMA-21",
        dimension="semantic_type",
        title="a resolved claim must resolve after it was submitted, never before",
        sql="""
            SELECT m.credit_memo_id, m.submitted_dt, m.resolved_dt
            FROM inv.supplier_credit_memos m
            WHERE m.submitted_dt IS NOT NULL
              AND m.resolved_dt IS NOT NULL
              AND m.resolved_dt < m.submitted_dt
        """,
    ),
    AssertionSpec(
        id="SEMA-22",
        dimension="semantic_type",
        title="a short-ship must never be recorded against a line the warehouse fully picked",
        sql="""
            SELECT se.short_ship_id, se.quantity_picked, se.quantity_requested,
                   fi.pick_status
            FROM inv.short_ship_events se
            JOIN fulfillment.items fi ON fi.item_id = se.fulfillment_item_id
            WHERE fi.pick_status = 'picked'
              AND se.event_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-23",
        dimension="semantic_type",
        title="a short-ship's realized lead time must never be reported as negative",
        sql="""
            SELECT se.short_ship_id, se.realized_lead_time_days
            FROM inv.short_ship_events se
            WHERE se.realized_lead_time_days < 0
              AND se.event_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-24",
        dimension="semantic_type",
        title="a DSD delivery's item lines must reconcile with its header totals",
        sql="""
            SELECT d.dsd_delivery_id, d.total_units, d.total_value,
                   d.line_count, SUM(i.quantity_delivered) AS item_units,
                   SUM(i.line_total) AS item_value, COUNT(*) AS items
            FROM inv.dsd_deliveries d
            JOIN inv.dsd_delivery_items i
              ON i.dsd_delivery_id = d.dsd_delivery_id
            WHERE d.delivery_date < CURRENT_DATE
            GROUP BY d.dsd_delivery_id, d.total_units, d.total_value, d.line_count
            HAVING SUM(i.quantity_delivered) <> d.total_units
                OR ROUND(SUM(i.line_total), 2) <> ROUND(d.total_value, 2)
                OR COUNT(*) <> d.line_count
        """,
    ),
    AssertionSpec(
        id="SEMA-25",
        dimension="semantic_type",
        title="a DSD delivery's supplier must match the schedule's supplier",
        sql="""
            SELECT d.dsd_delivery_id, d.supplier_id, ds.supplier_id AS schedule_supplier
            FROM inv.dsd_deliveries d
            JOIN inv.supplier_delivery_schedules ds ON ds.schedule_id = d.schedule_id
            WHERE d.supplier_id IS DISTINCT FROM ds.supplier_id
              AND d.delivery_date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-26",
        dimension="semantic_type",
        title="a DSD delivery must land on a weekday the schedule actually visits",
        sql="""
            SELECT d.dsd_delivery_id, d.delivery_date, ds.delivery_weekday
            FROM inv.dsd_deliveries d
            JOIN inv.supplier_delivery_schedules ds
              ON ds.schedule_id = d.schedule_id
            WHERE (EXTRACT(ISODOW FROM d.delivery_date)::int - 1 <> ds.delivery_weekday)
              AND d.delivery_date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-27",
        dimension="semantic_type",
        title="a product's denormalised supplier_name must agree with its vendor's name",
        sql="""
            SELECT ip.product_id, ip.supplier_name, s.supplier_name AS vendor_name
            FROM inv.products ip
            JOIN inv.suppliers s ON s.supplier_id = ip.supplier_id
            WHERE ip.supplier_name IS DISTINCT FROM s.supplier_name
        """,
    ),
    # t_d74d67a3: a receiving short came off one of our fulfillment lines, so
    # both parents are NOT NULL; a DSD short came off the vendor's own truck,
    # which has no fulfillment behind it, so both are NULL. The source has a
    # CHECK for exactly this (short_ship_requires_its_parents); this restates it
    # for a slot whose data dir has not had the boot migration yet, where the
    # columns are still NOT NULL and no DSD row can exist at all.
    AssertionSpec(
        id="SEMA-28",
        dimension="semantic_type",
        title="a short-ship's fulfillment parents must match its detected_source",
        note="""
A receiving short came off one of OUR fulfillment lines (both parents NOT
NULL); a DSD short came off the vendor's own truck, which has no fulfillment
behind it (both parents NULL). The source CHECK short_ship_requires_its_parents
is the same invariant; this restates it where the catalog cannot be trusted to
have the migration yet (t_d74d67a3).
        """,
        sql="""
            SELECT se.short_ship_id, se.detected_source,
                   se.fulfillment_item_id, se.fulfillment_id
            FROM inv.short_ship_events se
            WHERE (se.detected_source = 'receiving'
                   AND (se.fulfillment_item_id IS NULL
                        OR se.fulfillment_id IS NULL))
               OR (se.detected_source = 'dsd_delivery'
                   AND (se.fulfillment_item_id IS NOT NULL
                        OR se.fulfillment_id IS NOT NULL))
        """,
    ),
    AssertionSpec(
        id="SEMA-29",
        dimension="semantic_type",
        title="a DSD delivery's recorded window must be the one its schedule promised",
        note="""
The drop writes the schedule's `delivery_window_start` so "did the truck arrive
inside the window it promised" can be computed at all (t_120b25b0). NULL is
allowed on purpose: the column is nullable and a row generated before that card
has no window recorded, which is not a contradiction of the promise. A window
that IS recorded, however, must be the one the schedule names.
        """,
        sql="""
            SELECT d.dsd_delivery_id, d.scheduled_window,
                   ds.delivery_window_start AS promised_window
            FROM inv.dsd_deliveries d
            JOIN inv.supplier_delivery_schedules ds
              ON ds.schedule_id = d.schedule_id
            WHERE d.scheduled_window IS NOT NULL
              AND d.scheduled_window IS DISTINCT FROM ds.delivery_window_start
              AND d.delivery_date < CURRENT_DATE
        """,
    ),
    # ---- ONE REPLENISHMENT CHANNEL PER SKU (t_d59b551f) -------------------
    # SEMA-16 asks whether a short-ship's `detected_source` matches the vendor's
    # own `fulfillment_model` — an EVENT check, and it only goes red once the
    # wrong-channel order has already reached a dock. This asks the upstream
    # question, which is the one that prevents it: a store order may not exist
    # for a SKU a DSD vendor delivers direct, because a vendor that both
    # delivers direct AND has its SKUs supplied by our warehouse means the
    # fill-rate and on-time marts attribute one vendor's failures to two
    # channels, one of which it does not use.
    AssertionSpec(
        id="SEMA-30",
        dimension="semantic_type",
        title="a store order must never carry a SKU a DSD vendor delivers direct",
        note="""
One shelf, ONE replenishment channel (t_d59b551f). A DSD vendor restocks the
shelf with its own truck, so `ordering.check_and_create_orders` no longer
raises a store order for its SKUs. Before the split, a DSD vendor's
perishables were ordered from our warehouse, rode one of our trucks, and a
pick short at the dock was recorded `detected_source = 'receiving'` against a
vendor that delivers direct — which is SEMA-16 red on a fresh seed (20-37
rows), and a vendor-performance mart attributing one vendor's failures to two
channels, one of which it does not use.

SEMA-16 asks whether the EVENT's source matches the vendor's model; this asks
the upstream question, so the defect is caught before anything reaches a dock.

SCOPED to store-order lines WRITTEN under the vendor assignment that is on
disk now (t_6dde0c4a). `inv.products.supplier_id` is the product's CURRENT
vendor and `ordering.store_order_items` records no vendor of its own, so a
line raised while the shelf was on the warehouse channel cannot be told by
anything it carries from one raised on a DSD channel. When the 1.3.22 coverage
repair (t_b5339905) moved Deli from the INACTIVE DSD vendor FRFP — whose
shelves fall back to warehouse ordering by design, because
`ordering.check_and_create_orders` skips only an ACTIVE DSD vendor — to the
ACTIVE DSD vendor KEHE, every pre-existing Deli store-order line joined to
KEHE and read as SEMA-30: 15,795 rows on test/107 (all order_dt 2026-12-29)
and 15,826 on prod/109 (87 on 2026-12-28, 15,739 on 2026-12-29), all 45 Deli
SKUs, written 2026-12-29 11:05 .. 2026-12-30 00:59 — before that boot's
assignment at 07:15 / 07:20 EST. Those lines were lawful when raised and the
vendor that supplied them at the time is recorded nowhere, so re-pointing
them would falsify the attribution, exactly the history SEMA-14 refuses to
rewrite.

`inv.products.supplier_assigned_at` is when THIS product's current vendor
became its vendor — the same seam SEMA-14 scopes to: it moves only when the
seed re-points `supplier_id`, never on a lead-time restatement — so this check
now asks whether an order line was written under the vendor on disk. The
clock is `so.created_at`, the row's WRITE instant, not `so.order_dt`, the
simulated business time: a backfilled order row is written NOW for a
historical order_dt, so comparing order_dt would exclude every backfilled line
from the check. A live write-path bug — a wrong-channel order raised under the
current assignment — is written after that assignment and is still caught, and
a fresh install has no history to scope out. Measured 2026-12-30 on test/107:
15,795 offenders unscoped, 0 scoped; on prod/109: 15,826 unscoped, 0 scoped.
        """,
        sql="""
            SELECT soi.order_id, soi.product_id, s.fulfillment_model,
                   so.order_dt::date AS order_date
            FROM ordering.store_order_items soi
            JOIN ordering.store_orders so ON so.order_id = soi.order_id
            JOIN inv.products ip ON ip.product_id = soi.product_id
            JOIN inv.suppliers s ON s.supplier_id = ip.supplier_id
            WHERE s.fulfillment_model = 'dsd'
              AND s.is_active
              AND so.order_dt::date < CURRENT_DATE
              -- Only lines written under the assignment that is on disk now.
              -- `created_at`, not `order_dt`: a backfilled order row is written
              -- now for a historical order_dt, so order_dt would exclude the
              -- whole backfill window. See the note above.
              AND so.created_at >= ip.supplier_assigned_at
        """,
    ),
    # t_ec78f608: a rejected claim said nothing about why. `REASON_PAY_PROFILE`
    # carried the vendor's rejection text for two of its five short reasons;
    # `warehouse_shortage`, `out_of_stock` and `weather_carrier_delay` were
    # `(pay_rate, None)` and `advance_credit_memos` writes that straight into the
    # reject UPDATE — 60 of 119 rejected memos on the CT107 reseed, all three of
    # the broken reasons, and `rejection_reason` is the only explanation the
    # analyst deciding whether to escalate ever gets. The source has a CHECK for
    # this now (credit_rejected_requires_reason); this restates it for a slot
    # whose data dir has not had the boot migration yet, and for the rows the
    # old profile already wrote there.
    AssertionSpec(
        id="SEMA-31",
        dimension="semantic_type",
        title="a rejected claim must say why the vendor disputed it",
        note="""
`rejection_reason` is the only explanation the analyst deciding whether to
escalate ever gets. REASON_PAY_PROFILE carried the vendor's rejection text for
two of its five short reasons; `warehouse_shortage`, `out_of_stock` and
`weather_carrier_delay` were `(pay_rate, None)` and advance_credit_memos
writes that straight into the reject UPDATE — 60 of 119 rejected memos on the
CT107 reseed, all three of the broken reasons (t_ec78f608). The source has a
CHECK for this now (credit_rejected_requires_reason); this restates it for a
slot whose data dir has not had the boot migration yet, and for the rows the
old profile already wrote there.
        """,
        sql="""
            SELECT m.credit_memo_id, m.short_reason, m.rejection_reason
            FROM inv.supplier_credit_memos m
            WHERE m.memo_status = 'rejected'
              AND (m.rejection_reason IS NULL
                   OR btrim(m.rejection_reason) = '')
        """,
    ),
    # ---- DISCOUNT MONEY ON THE LINE (t_0a72c6a5) --------------------------
    # A coupon / deal reference used to be decoration: `transaction_items.
    # discount` was 0 on 7.67 M rows while the headers carried $5.1 M of
    # coupon+deal savings, so `mart_product_performance.total_discounts` and
    # three other mart columns published a structural zero as a measurement.
    # The contract these two assertions hold the generator to:
    #
    #   transaction_items.discount   = line-level DOLLAR amount discounted
    #   transaction_items.line_total = quantity * unit_price - discount
    #   transactions.subtotal        = sum(line_total) + coupon + deal
    #
    # which means every coupon/deal dollar is on some line, and a line that
    # names a promotion always carries some of its money.
    AssertionSpec(
        id="SEMA-32",
        dimension="semantic_type",
        title="pos.transaction_items — line_total = quantity*unit_price - discount, "
              "and a coupon/deal-tagged line carries a non-zero discount",
        note="""
A coupon / deal reference used to be decoration: `transaction_items.discount`
was 0 on 7.67 M rows of a normal backfill while the headers carried $5.1 M of
coupon+deal savings, so `mart_product_performance.total_discounts` and three
other data-lab marts published a structural zero as if it were a measurement
(t_0a72c6a5). `discount` is a LINE-LEVEL dollar amount — not a per-unit one —
and the line has to balance: `line_total = quantity * unit_price - discount`.
A line that names a promotion must carry some of its money.
        """,
        sql="""
            SELECT ti.item_id, ti.transaction_id, ti.quantity, ti.unit_price,
                   ti.discount, ti.line_total, ti.coupon_id, ti.deal_id
            FROM pos.transaction_items ti
            JOIN pos.transactions t ON t.transaction_id = ti.transaction_id
            WHERE (ROUND(ti.line_total, 2)
                     <> ROUND(ti.quantity * ti.unit_price - ti.discount, 2)
                   OR ((ti.coupon_id IS NOT NULL OR ti.deal_id IS NOT NULL)
                       AND ti.discount <= 0))
              AND t.transaction_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="SEMA-33",
        dimension="semantic_type",
        title="pos.transactions — the header and its lines agree to the cent: "
              "sum(line_total) = subtotal - coupon - deal, and sum(discount) = gross - net",
        note="""
`transactions.subtotal` deliberately keeps its old meaning: the line net
BEFORE the transaction-level coupon/deal. So the two identities are

    sum(line_total) = subtotal - coupon_savings - deal_savings
    sum(discount)   = sum(quantity * unit_price) - sum(line_total)

and together they mean no discount money exists only on the header. Note the
second one, not `sum(discount) = coupon + deal`, is the general form: a
scenario-activated department promotion is a line discount with no header
column of its own, and it must not make the assertion fail.

THIS CHECK STARTS AT 2026-10-30 (SEMA33_FLOOR), one day after a closed band of
residue. data-lab's source retention ran row-scoped deletes before the
family-atomic rule landed (t_713d0342, data-lab 3830a7bc, 2026-11-30), so 60
headers dated 2026-10-24..2026-10-29 lost line rows while the header survived:
$3,595.49 of `subtotal - coupon - deal` with no line behind it, and 1-3
surviving lines per basket on a table that routinely holds up to 15. The
evidence was deleted, so re-deriving the header would write money that never
existed, and deleting the families would delete the `pos.returns` rows that hold
them — every one of the 60 is held by a return dated 2026-11-06..2026-11-11,
still inside the 31-day source window. The band is therefore not a policy:
under the family rule each family is deleted whole once its holding return ages
out (last 2026-12-19), and `SEMA33_FLOOR` can then be raised to 1900-01-01
exactly as data-lab's `pos_header_lines_since` var comment says. Until then the
floor is what keeps this check able to catch a NEW half-deleted transaction,
which can only appear at the head of the retention window, far above 2026-10-30.
The sibling punch-less band (SEMA-35) is the other residue of the same era; it
was made possible by the missing day-grain cutoff, t_b3ab4bc4. Measured
2026-12-07 on dev/106: 60 offenders below the floor, 0 on or after it.
        """,
        sql=f"""
            SELECT t.transaction_id, t.subtotal, t.coupon_savings, t.deal_savings,
                   ROUND(SUM(ti.line_total), 2)               AS line_net,
                   ROUND(SUM(ti.discount), 2)                 AS line_discount,
                   ROUND(SUM(ROUND(ti.quantity * ti.unit_price, 2)), 2) AS line_gross
            FROM pos.transactions t
            JOIN pos.transaction_items ti
              ON ti.transaction_id = t.transaction_id
            WHERE t.transaction_dt::date < CURRENT_DATE
              AND t.transaction_dt::date >= DATE '{SEMA33_FLOOR}'
            GROUP BY t.transaction_id, t.subtotal, t.coupon_savings, t.deal_savings
            HAVING ABS(ROUND(SUM(ti.line_total), 2)
                       - (t.subtotal - t.coupon_savings - t.deal_savings)) > 0.01
                OR ABS(ROUND(SUM(ti.discount), 2)
                       - (ROUND(SUM(ROUND(ti.quantity * ti.unit_price, 2)), 2)
                          - ROUND(SUM(ti.line_total), 2))) > 0.01
        """,
    ),
    AssertionSpec(
        id="SEMA-34",
        dimension="semantic_type",
        title="timeclock.events — every employee-day on a completed day pairs its "
              "punches and its break halves",
        note="""
This is data-lab's `assert_timeclock_pairs` (severity=error) restated at the
source, so the generator's own suite catches the shape the instant it is
written rather than one pipeline run later. Measured on test/107 2026-10-15:
16 `clock_in` against 63 `clock_out`, 47 employee-days carrying a clock-out
whose clock-in did not exist — and no later backfill pass could reach them,
because `run_backfill` decided a day was done from its POS rows alone
(t_30410dea). Scoped to completed days for the same reason the warehouse test
is: a shift still open today is legitimate.
        """,
        sql="""
            SELECT e.employee_id, e.event_dt::date AS event_date,
                   count(*) FILTER (WHERE e.event_type = 'clock_in')    AS clock_ins,
                   count(*) FILTER (WHERE e.event_type = 'clock_out')   AS clock_outs,
                   count(*) FILTER (WHERE e.event_type = 'break_start') AS break_starts,
                   count(*) FILTER (WHERE e.event_type = 'break_end')   AS break_ends
            FROM timeclock.events e
            WHERE e.event_dt::date < CURRENT_DATE
            GROUP BY 1, 2
            HAVING count(*) FILTER (WHERE e.event_type = 'clock_in')
                   <> count(*) FILTER (WHERE e.event_type = 'clock_out')
                OR count(*) FILTER (WHERE e.event_type = 'break_start')
                   <> count(*) FILTER (WHERE e.event_type = 'break_end')
        """,
    ),
    AssertionSpec(
        id="SEMA-35",
        dimension="semantic_type",
        title="timeclock.events — a completed day with sales has a punch stream at all",
        note="""
The half of the invariant the warehouse test cannot see: `assert_timeclock_pairs`
groups the rows that exist, so a day with NO rows passes it vacuously. Test/107
after the 2026-11-16 reset held 2026-10-12 … 10-15 with 766–1,789 sales rows
and zero punches, and nothing anywhere went red (t_30410dea). A store that
traded owes its roster a clock.

THIS CHECK STARTS AT 2026-11-06 (SEMA35_FLOOR), one day after a closed band of
residue. Before data-lab's day-grain cutoff landed (t_b3ab4bc4, data-lab
a6d7d4e0, 2026-12-07) the punch stream and the POS stream aged out on different
runs, so 13 days dated 2026-10-24..2026-11-05 kept 2-88 POS rows each and zero
`timeclock.events` rows — 445 rows in total, against 1,362-9,363 on complete
days since 2026-11-06 on the same slot. There is no punch left to reconstruct
from, so the only repairs available are to invent shifts or to scope the check
to the closed band; the band cannot be deleted either, because every surviving
POS row is held by a `pos.returns` row dated 2026-11-06..2026-11-17, and the
family rule (t_713d0342) holds each family whole while any row is inside the
31-day window.
Under that rule the bands disappear when the last holding return ages out on
2026-12-19, and `SEMA35_FLOOR` can then be raised to 1900-01-01. Until then the
floor keeps the check honest: a NEW punch-less trading day can only come from a
new partial delete — which the day-grain cutoff now refuses — or a generator
defect at the head of the window, both far above 2026-11-06. The sibling
half-deleted-header band (SEMA-33) is the other residue of the same era; the
family rule is what made it possible, and SEMA-33 carries its floor. Measured
2026-12-07 on dev/106: 13 days below the floor, 0 on or after it.
        """,
        sql=f"""
            SELECT d.transaction_date, d.pos_rows, coalesce(t.punch_rows, 0) AS punch_rows
            FROM (
                SELECT transaction_dt::date AS transaction_date, count(*) AS pos_rows
                FROM pos.transactions
                WHERE transaction_dt::date < CURRENT_DATE
                  AND transaction_dt::date >= DATE '{SEMA35_FLOOR}'
                GROUP BY 1
            ) d
            LEFT JOIN (
                SELECT event_dt::date AS event_date, count(*) AS punch_rows
                FROM timeclock.events
                GROUP BY 1
            ) t ON t.event_date = d.transaction_date
            WHERE coalesce(t.punch_rows, 0) = 0
        """,
    ),
    # ---- THE SHELF PRICE STAYS ANCHORED TO ITS PIVOT (t_e58b4d3a) ----------
    # `reference_price` is the demand curve's pivot and the everyday shelf price;
    # `current_price` is the live walk around it. Before t_e58b4d3a that walk was
    # a +1 %-mean multiplicative random walk with no anchor and a 96-ticks/day
    # frequency law nothing ran at, so it compounded: test/107 (22 days) held a
    # median ratio of 7.27x and a worst SKU at 60.52x, and once the ratio left
    # `elasticity.DEMAND_WEIGHT_CLIP` the price stopped moving demand at all.
    # Nothing anywhere went red — the marts simply published nonsense — so this
    # restates the band as an assertion. 2.0x / 0.25x are deliberately far
    # outside the reverting walk's ~+/-10 % (a config ceiling change cannot make
    # the check lie) and far inside the defect.
    AssertionSpec(
        id="SEMA-36",
        dimension="semantic_type",
        title="pos.products — current_price stays anchored to reference_price",
        note="""
`reference_price` is the demand curve's pivot and the SKU's everyday shelf
price; `current_price` is the live walk around it. Before t_e58b4d3a that walk
was a +1 %-mean multiplicative random walk with no anchor, driven by a
96-ticks/day frequency law nothing actually ran at, so it compounded: test/107
(22 days of realtime) held a median ratio of 7.27x and a worst SKU at 60.52x,
and once the ratio left `elasticity.DEMAND_WEIGHT_CLIP` the price stopped
moving demand at all. Nothing went red — the elasticity and promotion marts
simply published nonsense for three weeks.

The fix anchors the walk (mean reversion toward the pivot, stationary spread
~ +/-10 %), so this assertion is a *detector*, not a calibration: 2.0x / 0.25x
sit far outside the walk's band and far inside the defect, and unlike the
configured `pricing.price_max_ratio` they cannot move with a config change.
        """,
        sql="""
            SELECT product_id, sku, current_price, reference_price,
                   ROUND(current_price / reference_price, 4) AS ratio
            FROM pos.products
            WHERE reference_price IS NOT NULL
              AND reference_price > 0
              AND (current_price / reference_price > 2.0
                   OR current_price / reference_price < 0.25)
        """,
    ),
    # ---- THE DEMAND LEDGER IS THE EVENT FEED, AGGREGATED (t_7e719944) ------
    # `inv.sku_demand_daily` is the per-store-SKU-day accumulator that
    # `mart_lost_sales_safety_stock` publishes lost_units / lost_value /
    # fill_rate from, and `inv.stockout_events` is the same lost demand as the
    # events `inventory.flush_sales` wrote the ledger from — one row per short
    # line, `lost_quantity` equal to the ledger's `lost_units` contribution.
    # On a day written ONCE they are identical: test/107 read 279,515.2 lost
    # units on both sides, exactly 1:1 at (location, product, day) grain for
    # every closed day above the retention floor.
    #
    # A day that is RE-GENERATED breaks it, because the ledger is written with
    # `lost_units = lost_units + EXCLUDED.lost_units` (many writers per day is
    # the normal shape): the replay adds to the day it replaced instead of
    # replacing it. dev/106, 30-day window force-backfilled twice, held
    # 308,882.6 lost units against the event feed's 112,041.8 — 2.76x, with
    # 13,356 store-SKU-days on the inflated side and none on the other. The
    # forced-backfill clear now deletes the ledger for the window it
    # regenerates (base/api/main.py::_clear_date_range) and `run_backfill`
    # resets a day it writes from hour 0 (inventory.reset_demand_ledger_day).
    #
    # Two scoping decisions, both measured rather than assumed:
    #
    #   * CLOSED days only (< CURRENT_DATE). Today's ledger and its events are
    #     written by the same in-flight pass, so a mid-day snapshot is a
    #     snapshot of a partial day.
    #   * Days at or after the first day BOTH feeds cover. Retention trims the
    #     front of each table independently, and a boundary day whose rows were
    #     partly deleted is a half-retained day, not a disagreement. On
    #     test/107 that day is 2026-10-16: 625 pairs where the event feed still
    #     held 6,891.9 lost units and the ledger held no row at all (its
    #     earliest `demand_date` is 10-17), while 10-17..11-16 reconciled to
    #     the unit every day. `greatest()` ignores NULLs, so a feed with no
    #     rows leaves the other feed's floor in force — an EMPTY ledger against
    #     a populated event feed still fails, which is the point.
    AssertionSpec(
        id="SEMA-37",
        dimension="semantic_type",
        title="inv.sku_demand_daily — a closed day's lost_units equals the "
              "stockout_events lost_quantity written for it",
        note="""
The demand ledger is the per-store-SKU-day accumulator that
`mart_lost_sales_safety_stock` publishes lost_units / lost_value / fill_rate
from; `inv.stockout_events` is the same lost demand as the events
`inventory.flush_sales` wrote it from. On a day written ONCE they are
identical — test/107 read 279,515.2 lost units on both sides, exactly 1:1 at
(location, product, day) grain for every closed day above the retention floor.
A day that is RE-GENERATED breaks it, because the ledger is written with
`lost_units = lost_units + EXCLUDED.lost_units`: a replay adds to the day it
replaced. dev/106, 30-day window force-backfilled twice, held 308,882.6 lost
units against the event feed's 112,041.8 (2.76x; 13,356 store-SKU-days on the
inflated side, none on the other). The forced-backfill clear now deletes the
ledger for the window it regenerates and `run_backfill` resets a day it
writes from hour 0 (t_7e719944).

CLOSED days only, and only days at or after the first day BOTH feeds cover:
retention trims the front of each table independently, so its boundary day
(2026-10-16 on test/107: 625 pairs where the event feed still held 6,891.9
lost units and the ledger held no row) is a half-retained day, not a
disagreement. `greatest()` ignores NULLs, so an EMPTY ledger against a
populated event feed still fails.
        """,
        sql="""
            SELECT COALESCE(l.location_id, e.location_id) AS location_id,
                   COALESCE(l.product_id, e.product_id)   AS product_id,
                   COALESCE(l.demand_date, e.demand_date) AS demand_date,
                   COALESCE(l.lost_units, 0)              AS ledger_lost_units,
                   COALESCE(e.lost_units, 0)              AS event_lost_units
            FROM (
                SELECT location_id, product_id, demand_date,
                       sum(lost_units) AS lost_units
                FROM inv.sku_demand_daily
                GROUP BY 1, 2, 3
            ) l
            FULL OUTER JOIN (
                SELECT location_id, product_id, event_dt::date AS demand_date,
                       sum(lost_quantity) AS lost_units
                FROM inv.stockout_events
                GROUP BY 1, 2, 3
            ) e
              ON e.location_id = l.location_id
             AND e.product_id  = l.product_id
             AND e.demand_date = l.demand_date
            WHERE COALESCE(l.demand_date, e.demand_date) < CURRENT_DATE
              AND COALESCE(l.demand_date, e.demand_date) >= GREATEST(
                    (SELECT min(s.demand_date)
                     FROM inv.sku_demand_daily s),
                    (SELECT min(s.event_dt)::date
                     FROM inv.stockout_events s))
              AND ABS(COALESCE(l.lost_units, 0)
                      - COALESCE(e.lost_units, 0)) > 0.001
        """,
    ),
    # ---- TEMPORAL WINDOW MISMATCHES ---------------------------------------
    # The promo key resolves, but the promotion's validity window does not
    # cover the transaction date it was applied to. Fixed at the source by
    # pos._promo_applies_on() (application-time guard) + the horizon-aware
    # seeding and reconcile_promotions() (verisim t_01b4fe4f).
    AssertionSpec(
        id="TIME-01",
        dimension="temporal",
        title="pos.transaction_items.coupon_id — transaction_dt must be inside the coupon's valid_from..valid_until",
        sql="""
            SELECT ti.item_id, ti.coupon_id, t.transaction_dt::date,
                   c.valid_from, c.valid_until
            FROM pos.transaction_items ti
            JOIN pos.transactions t ON t.transaction_id = ti.transaction_id
            JOIN pos.coupons c ON c.coupon_id = ti.coupon_id
            WHERE ti.coupon_id IS NOT NULL
              AND t.transaction_dt::date NOT BETWEEN c.valid_from AND c.valid_until
              AND t.transaction_dt::date < CURRENT_DATE
        """,
    ),
    AssertionSpec(
        id="TIME-02",
        dimension="temporal",
        title="pos.transaction_items.deal_id — transaction_dt must be inside the combo deal's valid_from..valid_until",
        sql="""
            SELECT ti.item_id, ti.deal_id, t.transaction_dt::date,
                   d.valid_from, d.valid_until
            FROM pos.transaction_items ti
            JOIN pos.transactions t ON t.transaction_id = ti.transaction_id
            JOIN pos.combo_deals d ON d.deal_id = ti.deal_id
            WHERE ti.deal_id IS NOT NULL
              AND t.transaction_dt::date NOT BETWEEN d.valid_from AND d.valid_until
              AND t.transaction_dt::date < CURRENT_DATE
        """,
    ),
    # t_c9ea180f: `completed_dt` is the pass clock at the instant the order was
    # completed, never a sampled duration, so a completion earlier than its
    # placement is not a simulation of anything — it is a pass whose clock was
    # behind the row it advanced, and it makes every duration/SLA/on-time metric
    # for that order read negative. 988 rows on dev (worst -20 h 46 m) reached the
    # EDW this way, from `advance_online_lifecycle` selecting open orders with no
    # bound on `placed_dt` and completing them on a bare dice roll. The generator
    # now refuses to advance a row before its own clock, and the source carries
    # `online_orders_completed_after_placed`; this restates the invariant for a
    # slot whose data dir has not had the boot migration yet.
    #
    # Deliberately NOT scoped to completed days, unlike the `event_dt` assertions:
    # a partial day is a snapshot of missing *downstream* rows, and this is the
    # opposite — a row that exists is complete in itself, `completed_dt < placed_dt`
    # can never be a transient state, and today is exactly where the replay that
    # caused it starts.
    AssertionSpec(
        id="TIME-03",
        dimension="temporal",
        title="online.orders.completed_dt — an order cannot be completed before it was placed",
        note="""
`completed_dt` is the pass clock at the instant the order was completed, never
a sampled duration, so a completion earlier than its placement is not a
simulation of anything: it is a pass whose clock was behind the row it
advanced, and it makes every duration / SLA / on-time metric for that order
read negative. 988 rows on dev (worst -20 h 46 m) reached the EDW this way
because `advance_online_lifecycle` selected open orders with no bound on
`placed_dt` and completed them on a bare dice roll (t_c9ea180f). The
generator now refuses to advance a row before its own clock and the source
carries `online_orders_completed_after_placed`; this restates the invariant
for a slot whose data dir has not had the boot migration yet.
        """,
        sql="""
            SELECT o.order_id, o.placed_dt, o.completed_dt
            FROM online.orders o
            WHERE o.completed_dt IS NOT NULL
              AND o.completed_dt < o.placed_dt
        """,
    ),
    # t_c9ea180f, second half: the same lifecycle pass that completed the order
    # early journalled the event at the same early instant, so `order_events`
    # carried events that predate the order they belong to (12 on the test slot's
    # dev data the day the fix landed). A terminal event belongs at the completion
    # it recorded; `migrations/005_online_order_clock.sql` moves the historical
    # ones, and the generator cannot write one any more.
    #
    # Scoped to completed days like every other `event_dt` assertion (the harness
    # in `test_cross_schema_integrity.py` requires it, and a partial day is a
    # snapshot). Today is not uncovered: the order-side CHECK
    # `online_orders_completed_after_placed` is enforced at write time, every day.
    AssertionSpec(
        id="TIME-04",
        dimension="temporal",
        title="online.order_events.event_dt — an event cannot precede the order it belongs to",
        note="""
The same lifecycle pass that completed the order early journalled the event at
the same early instant, so `order_events` carried events dated before the order
existed (12 on the test slot the day the fix landed). A terminal event belongs
at the completion it recorded; `migrations/005_online_order_clock.sql` moves the
historical ones and the generator can no longer write one (t_c9ea180f).
Scoped to completed days like every other `event_dt` assertion; today is covered
by the order-side CHECK `online_orders_completed_after_placed`, enforced at write
time on every row.
        """,
        sql="""
            SELECT e.event_id, e.event_type, e.event_dt, o.placed_dt
            FROM online.order_events e
            JOIN online.orders o ON o.order_id = e.order_id
            WHERE e.event_dt < o.placed_dt
              AND o.placed_dt::date < CURRENT_DATE
        """,
    ),
    # t_e1278564: the OTHER end of the same band. `completed_dt` is the pass
    # clock, so it is only a completion while the pass that sees the order is
    # near the order's own time. The test slot's timeline had a 34-day hole (the
    # source retention window, partly re-created by a backfill), so its first
    # pass over a 2026-10-08 order was 2026-11-15 and that became the completion:
    # 37 days 02 h, 56 rows over 24 h, and the only reason
    # `mart_online_fulfillment`'s two duration bounds were red.
    #
    # The generator now bounds every instant it writes for an order to
    # `placed_dt + online.max_fulfillment_hours` (24 h by default) and derives a
    # late one from the order; `migrations/006_online_order_ceiling.sql` clamps
    # the rows earlier images wrote.
    #
    # Deliberately NOT scoped to completed days, like TIME-03: this is not a
    # time-bounded column of a partial day (`completed_dt` is outside
    # `TIME_BOUNDED_COLS`) and the band cannot be transiently violated — an order
    # placed today cannot be completed more than 24 h after its placement yet, so
    # an unscoped predicate has no false positive. The 24 h here mirrors the
    # config default; `test_online_order_clock.py::
    # test_the_band_assertion_matches_the_config_ceiling` parses this SQL and
    # fails if the two drift.
    AssertionSpec(
        id="TIME-05",
        dimension="temporal",
        title="online.orders.completed_dt — an order is completed inside its own lifecycle window (<= placed_dt + 24 h)",
        note="""
The other end of the TIME-03 band (t_e1278564). `completed_dt` is the pass
clock, so it is only a completion while the pass that sees the order is near
the order's own time: the test slot's timeline had a 34-day hole (the source
retention window, partly re-created by a backfill), so its first pass over a
2026-10-08 order was 2026-11-15 and that became the completion — 37 days 02 h,
56 rows over 24 h, and the only reason `mart_online_fulfillment`'s two
duration bounds were red. The generator now bounds every instant it writes for
an order to `placed_dt + online.max_fulfillment_hours` (24 h by default) and
derives a late one from the order; `migrations/006_online_order_ceiling.sql`
clamps the rows earlier images wrote.
Not scoped to completed days, like TIME-03: `completed_dt` is not a
time-bounded column of a partial day and the band cannot be transiently
violated (an order placed today cannot yet be 24 h past its placement). The
24 h here mirrors the config default;
`test_online_order_clock.py::test_the_band_assertion_matches_the_config_ceiling`
parses this SQL and fails if the two drift.
        """,
        sql="""
            SELECT o.order_id, o.fulfillment_type, o.placed_dt, o.completed_dt,
                   o.completed_dt - o.placed_dt AS span
            FROM online.orders o
            WHERE o.completed_dt IS NOT NULL
              AND o.completed_dt > o.placed_dt + interval '24 hours'
        """,
    ),
]


def by_dimension(dimension: str) -> List[AssertionSpec]:
    return [a for a in ASSERTIONS if a.dimension == dimension]


def run_assertion(conn, spec: AssertionSpec) -> List[tuple]:
    """Execute one assertion; return the list of orphan rows (empty == pass).

    Each assertion runs in its own transaction and is rolled back afterwards
    (the queries are read-only). Rolling back also clears an aborted-transaction
    state if an assertion's SQL is malformed, so one bad query cannot poison the
    shared connection for subsequent assertions.
    """
    try:
        with conn.cursor() as cur:
            cur.execute(spec.sql)
            rows = cur.fetchall()
    except Exception:
        conn.rollback()
        raise
    conn.rollback()  # close the read-only transaction
    return rows


def run_all(conn) -> List[Tuple[AssertionSpec, List[tuple]]]:
    """Run every assertion. Returns [(spec, orphan_rows), ...]."""
    return [(spec, run_assertion(conn, spec)) for spec in ASSERTIONS]


def summarize(results) -> dict:
    total = len(results)
    failed = [(spec, rows) for spec, rows in results if rows]
    hard_failed = [spec.id for spec, rows in failed if spec.dimension == "hard_fk"]
    sema_failed = [spec.id for spec, rows in failed if spec.dimension == "semantic_type"]
    temporal_failed = [spec.id for spec, rows in failed if spec.dimension == "temporal"]
    return {
        "total": total,
        "passed": total - len(failed),
        "failed": len(failed),
        "failed_ids": [spec.id for spec, _ in failed],
        "hard_failed": hard_failed,
        "semantic_failed": sema_failed,
        "temporal_failed": temporal_failed,
    }


def main(argv=None) -> int:
    argv = argv if argv is not None else sys.argv[1:]
    if not argv:
        print("usage: cross_schema_integrity.py <postgres-dsn>", file=sys.stderr)
        return 2
    import psycopg2

    dsn = argv[0]
    conn = psycopg2.connect(dsn)
    try:
        results = run_all(conn)
    finally:
        conn.close()

    summary = summarize(results)
    print(f"Cross-schema integrity: {summary['passed']}/{summary['total']} passed")
    if summary["failed"]:
        for spec, rows in results:
            if rows:
                print(f"  FAIL {spec.id} [{spec.dimension}] {spec.title} "
                      f"({len(rows)} orphan(s))")
        return 1
    print("OK — no cross-schema orphans.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
