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
               "and that line belongs to this row's OWN basket"),
        # The two halves of this check fail for opposite reasons, so both belong
        # in one assertion. A DANGLING id is a lost parent (the FK in
        # schema.sql catches it, and this catches it again where a pre-FK data
        # dir would silently pass). A line that EXISTS but belongs to a
        # DIFFERENT transaction is a mismatched join — the generator handing one
        # basket's loss to another basket's line — and NO constraint in
        # schema.sql can see that: `stockout_line_parent_matches_basket` only
        # checks that a basket is named, not that it is the right one. So the
        # cross-table truth has to be verified here or not at all (t_09e8b318).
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
        # The online mirror of HARD-25b, and not for symmetry's sake: online is
        # the LARGER population of the basket-vs-line shape (22,233 parented
        # rows at `fulfilled_quantity = 0` against 22,844 parented on CT107),
        # so a POS-only line check would leave the bigger channel unverified.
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
               "up, and it names a line of exactly fulfilled_quantity"),
        # The contract t_09e8b318 exists to make provable. SEMA-12 above is the
        # BASKET-grain arm: it passes if ANY transaction_items row of the basket
        # matches on (product, quantity), which is the ambiguity this card
        # removed — `choose_products` draws with replacement, so a basket can
        # hold the same product twice and the pair is not a key.
        #
        # At line grain there is no ambiguity: the stockout names ONE line, so
        # "the till rang up less than the feed claims" becomes falsifiable. Both
        # halves live in one assertion because they fail for the same reason —
        # the writer picked the wrong parent, or no parent at all.
        #
        # Registered in TABLE_OR_COLUMN_OPTIONAL: a data dir that has not yet run
        # `migrations/007_stockout_line_grain.sql` has no such column, and this
        # reads it in the projection.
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
SCOPED to short-ships written under a STABLE vendor map (t_e57e4397).

`inv.products.supplier_id` is the product's CURRENT vendor; a short-ship
records the vendor that failed AT THAT MOMENT. Until t_e57e4397 the seed
re-drew the department->vendor map on every boot, so every restart re-pointed
the catalogue and left the short-ships already written pointing at the vendor
it had replaced. Measured on dev/106 on 2026-11-28: 17,412 of 21,627 rows
orphaned, and every single one of them was written before that boot's re-seed
(20:21:16); the 50 rows written since were clean. test/107 showed 0 only
because its data dir had been re-created 3 minutes later.

That history is NOT repairable by migration: the vendor that supplied the
goods at the time is recorded nowhere except in these rows, so re-pointing a
product cannot make them agree without falsifying the attribution they carry.
The seed now keeps the stored map (it writes a product only when that
product's vendor or lead time actually changes), which makes
`inv.products.updated_at` the instant the map last moved. This assertion
therefore compares only short-ships WRITTEN since that instant — a live
write-path bug, a short-ship recorded against the wrong vendor the moment it
is written, is still caught.
""",
        sql="""
            SELECT se.short_ship_id, se.product_id, se.supplier_id,
                   ip.supplier_id AS product_supplier_id
            FROM inv.short_ship_events se
            JOIN inv.products ip ON ip.product_id = se.product_id
            WHERE se.supplier_id IS DISTINCT FROM ip.supplier_id
              AND se.event_dt::date < CURRENT_DATE
              -- Only rows written under the vendor map that is on disk now.
              -- `inv.products.updated_at` moves only when the seed actually
              -- re-points a product, so on a stable catalogue this is the
              -- last re-seed and older history is out of scope by design;
              -- see the note above. A NULL map (no products) matches nothing.
              AND se.created_at >= (SELECT max(updated_at) FROM inv.products)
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
        sql="""
            SELECT se.short_ship_id, se.detected_source, s.fulfillment_model
            FROM inv.short_ship_events se
            JOIN inv.suppliers s ON s.supplier_id = se.supplier_id
            WHERE ((s.fulfillment_model = 'dsd' AND se.detected_source = 'receiving')
               OR (s.fulfillment_model = 'warehouse' AND se.detected_source = 'dsd_delivery'))
              AND se.event_dt::date < CURRENT_DATE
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
        sql="""
            SELECT t.transaction_id, t.subtotal, t.coupon_savings, t.deal_savings,
                   ROUND(SUM(ti.line_total), 2)               AS line_net,
                   ROUND(SUM(ti.discount), 2)                 AS line_discount,
                   ROUND(SUM(ROUND(ti.quantity * ti.unit_price, 2)), 2) AS line_gross
            FROM pos.transactions t
            JOIN pos.transaction_items ti
              ON ti.transaction_id = t.transaction_id
            WHERE t.transaction_dt::date < CURRENT_DATE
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
        sql="""
            SELECT d.transaction_date, d.pos_rows, coalesce(t.punch_rows, 0) AS punch_rows
            FROM (
                SELECT transaction_dt::date AS transaction_date, count(*) AS pos_rows
                FROM pos.transactions
                WHERE transaction_dt::date < CURRENT_DATE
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
