-- =============================================================================
-- Verisim Grocery — Cross-schema referential integrity checks (Verisim #11)
-- =============================================================================
--
-- Each block returns the OFFENDING child rows for one cross-schema link.
-- Zero rows returned == integrity holds.
--
-- Three classes:
--   hard_fk      : child key references a parent row that does not exist
--                  (Postgres FK constraints normally prevent these).
--   semantic_type: key exists but points at the WRONG KIND of parent
--                  (NOT FK-enforced — highest-risk gaps).
--   temporal     : key and parent both exist but the parent's validity window
--                  does not cover the child's timestamp (coupon/deal-tagged
--                  line items outside valid_from..valid_until).
--
-- Partial-day tolerance: time-bounded tables filter to completed days
-- (col::date < CURRENT_DATE) because the supply-chain block only runs at
-- the hour-0 midnight boundary; a partial backfill day legitimately lacks
-- downstream rows.
--
-- This file is generated from grocery/generator/tests/cross_schema_integrity.py
-- (ASSERTIONS). Do not edit by hand — edit the module and regenerate:
--     python3 grocery/generator/scripts/regen_integrity_sql.py
-- A test compares this file byte for byte with this script's output, so a hand
-- edit fails the suite instead of surviving until the next regeneration.
-- =============================================================================


-- --------------------------------------------------------------------------
-- HARD_FK — inv.stock_levels.location_id → hr.locations
-- --------------------------------------------------------------------------

-- [HARD-01] inv.stock_levels.location_id → hr.locations
SELECT sl.stock_id, sl.location_id
            FROM inv.stock_levels sl
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = sl.location_id);

-- [HARD-02] inv.stock_levels.product_id → pos.products
SELECT sl.stock_id, sl.product_id
            FROM inv.stock_levels sl
            WHERE NOT EXISTS (
                SELECT 1 FROM pos.products p WHERE p.product_id = sl.product_id);

-- [HARD-03] inv.receipts.location_id → hr.locations
SELECT r.receipt_id, r.location_id
            FROM inv.receipts r
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = r.location_id)
              AND r.received_dt::date < CURRENT_DATE;

-- [HARD-04] inv.receipts.load_id → transport.loads
SELECT r.receipt_id, r.load_id
            FROM inv.receipts r
            WHERE r.load_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM transport.loads l WHERE l.load_id = r.load_id)
              AND r.received_dt::date < CURRENT_DATE;

-- [HARD-05] inv.receipt_items.product_id → pos.products
SELECT ri.receipt_item_id, ri.product_id
            FROM inv.receipt_items ri
            JOIN inv.receipts r ON r.receipt_id = ri.receipt_id
            WHERE NOT EXISTS (
                SELECT 1 FROM pos.products p WHERE p.product_id = ri.product_id)
              AND r.received_dt::date < CURRENT_DATE;

-- [HARD-06] inv.shrinkage_events.product_id → pos.products
SELECT se.shrinkage_id, se.product_id
            FROM inv.shrinkage_events se
            WHERE NOT EXISTS (
                SELECT 1 FROM pos.products p WHERE p.product_id = se.product_id)
              AND se.recorded_at::date < CURRENT_DATE;

-- [HARD-07] inv.shrinkage_events.location_id → hr.locations
SELECT se.shrinkage_id, se.location_id
            FROM inv.shrinkage_events se
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = se.location_id)
              AND se.recorded_at::date < CURRENT_DATE;

-- [HARD-08] pos.transaction_items.product_id → pos.products
SELECT ti.item_id, ti.product_id
            FROM pos.transaction_items ti
            JOIN pos.transactions t ON t.transaction_id = ti.transaction_id
            WHERE NOT EXISTS (
                SELECT 1 FROM pos.products p WHERE p.product_id = ti.product_id)
              AND t.transaction_dt::date < CURRENT_DATE;

-- [HARD-09] pos.transactions.location_id → hr.locations
SELECT t.transaction_id, t.location_id
            FROM pos.transactions t
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = t.location_id)
              AND t.transaction_dt::date < CURRENT_DATE;

-- [HARD-10] pos.transactions.employee_id → hr.employees
SELECT t.transaction_id, t.employee_id
            FROM pos.transactions t
            WHERE t.employee_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM hr.employees e WHERE e.employee_id = t.employee_id)
              AND t.transaction_dt::date < CURRENT_DATE;

-- [HARD-11] pos.transactions.member_id → pos.loyalty_members
SELECT t.transaction_id, t.member_id
            FROM pos.transactions t
            WHERE t.member_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM pos.loyalty_members m WHERE m.member_id = t.member_id)
              AND t.transaction_dt::date < CURRENT_DATE;

-- [HARD-12] timeclock.events.employee_id → hr.employees
SELECT e.event_id, e.employee_id
            FROM timeclock.events e
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.employees emp WHERE emp.employee_id = e.employee_id)
              AND e.event_dt::date < CURRENT_DATE;

-- [HARD-13] timeclock.events.location_id → hr.locations
SELECT e.event_id, e.location_id
            FROM timeclock.events e
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = e.location_id)
              AND e.event_dt::date < CURRENT_DATE;

-- [HARD-14] ordering.store_orders.store_location_id → hr.locations
SELECT so.order_id, so.store_location_id
            FROM ordering.store_orders so
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = so.store_location_id)
              AND so.created_at::date < CURRENT_DATE;

-- [HARD-15] ordering.store_orders.warehouse_location_id → hr.locations
SELECT so.order_id, so.warehouse_location_id
            FROM ordering.store_orders so
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = so.warehouse_location_id)
              AND so.created_at::date < CURRENT_DATE;

-- [HARD-16] fulfillment.orders.store_order_id → ordering.store_orders
SELECT fo.fulfillment_id, fo.store_order_id
            FROM fulfillment.orders fo
            WHERE NOT EXISTS (
                SELECT 1 FROM ordering.store_orders so WHERE so.order_id = fo.store_order_id)
              AND fo.created_at::date < CURRENT_DATE;

-- [HARD-17] transport.load_items.store_order_id → ordering.store_orders
SELECT li.item_id, li.store_order_id
            FROM transport.load_items li
            WHERE li.store_order_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM ordering.store_orders so WHERE so.order_id = li.store_order_id)
              AND li.load_id IN (
                SELECT load_id FROM transport.loads WHERE created_at::date < CURRENT_DATE);

-- [HARD-18] transport.load_items.fulfillment_id → fulfillment.orders
SELECT li.item_id, li.fulfillment_id
            FROM transport.load_items li
            WHERE li.fulfillment_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM fulfillment.orders fo WHERE fo.fulfillment_id = li.fulfillment_id)
              AND li.load_id IN (
                SELECT load_id FROM transport.loads WHERE created_at::date < CURRENT_DATE);

-- [HARD-19] transport.loads.truck_id → transport.trucks
SELECT l.load_id, l.truck_id
            FROM transport.loads l
            WHERE NOT EXISTS (
                SELECT 1 FROM transport.trucks tr WHERE tr.truck_id = l.truck_id)
              AND l.created_at::date < CURRENT_DATE;

-- [HARD-20] hr.schedules.employee_id → hr.employees
SELECT s.schedule_id, s.employee_id
            FROM hr.schedules s
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.employees e WHERE e.employee_id = s.employee_id)
              AND s.scheduled_date < CURRENT_DATE;

-- [HARD-21] hr.schedules.location_id → hr.locations
SELECT s.schedule_id, s.location_id
            FROM hr.schedules s
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = s.location_id)
              AND s.scheduled_date < CURRENT_DATE;

-- [HARD-22] pricing.ad_items.product_id → pos.products
SELECT ai.ad_item_id, ai.product_id
            FROM pricing.ad_items ai
            WHERE NOT EXISTS (
                SELECT 1 FROM pos.products p WHERE p.product_id = ai.product_id);

-- [HARD-23] inv.stockout_events.product_id → pos.products
SELECT se.stockout_id, se.product_id
            FROM inv.stockout_events se
            WHERE NOT EXISTS (
                SELECT 1 FROM pos.products p WHERE p.product_id = se.product_id)
              AND se.event_dt::date < CURRENT_DATE;

-- [HARD-24] inv.stockout_events.location_id → hr.locations
SELECT se.stockout_id, se.location_id
            FROM inv.stockout_events se
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = se.location_id)
              AND se.event_dt::date < CURRENT_DATE;

-- [HARD-25] inv.stockout_events.pos_transaction_id → pos.transactions (when channel='pos')
SELECT se.stockout_id, se.pos_transaction_id
            FROM inv.stockout_events se
            WHERE se.channel = 'pos'
              AND se.pos_transaction_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM pos.transactions t
                WHERE t.transaction_id = se.pos_transaction_id)
              AND se.event_dt::date < CURRENT_DATE;

-- [HARD-26] inv.stockout_events.online_order_id → online.orders (when channel='online')
SELECT se.stockout_id, se.online_order_id
            FROM inv.stockout_events se
            WHERE se.channel = 'online'
              AND se.online_order_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM online.orders o
                WHERE o.order_id = se.online_order_id)
              AND se.event_dt::date < CURRENT_DATE;

-- [HARD-25b] inv.stockout_events.pos_transaction_item_id → pos.transaction_items, and that line belongs to this row's OWN basket (t_09e8b318)
--
-- Two distinct failures in one check, because they have opposite fixes: a
-- dangling id is a lost parent, while a line that exists but belongs to a
-- DIFFERENT transaction is a mismatched join — the generator handing one
-- basket's loss to another's line. The DB enforces the first with an FK, and
-- `stockout_line_parent_matches_basket` can only check that SOME basket is
-- named, not that it is the RIGHT one; a CHECK cannot join. So this is the only
-- place the cross-table half is verified.
--
-- The two LINE-grain columns arrive on an existing data dir through
-- `standalone/migrations/007_stockout_line_grain.sql`; on a volume that has never
-- run that file this block raises `UndefinedColumn`, which is why the pytest
-- harness registers HARD-25b in TABLE_OR_COLUMN_OPTIONAL (probe on the column).
--
SELECT se.stockout_id, se.pos_transaction_item_id
            FROM inv.stockout_events se
            JOIN pos.transaction_items ti
              ON ti.item_id = se.pos_transaction_item_id
            WHERE ti.transaction_id IS DISTINCT FROM se.pos_transaction_id
              AND se.event_dt::date < CURRENT_DATE;

-- [HARD-26b] inv.stockout_events.online_order_item_id → online.order_items, and that line belongs to this row's OWN order
--
-- Not symmetry for its own sake — online is the LARGER population of the
-- basket-vs-line shape (22,233 parented rows at `fulfilled_quantity = 0` on
-- CT107), so a POS-only check would leave the bigger channel unverified.
--
SELECT se.stockout_id, se.online_order_item_id
            FROM inv.stockout_events se
            JOIN online.order_items oi
              ON oi.item_id = se.online_order_item_id
            WHERE oi.order_id IS DISTINCT FROM se.online_order_id
              AND se.event_dt::date < CURRENT_DATE;

-- [HARD-27] inv.sku_demand_daily.product_id → pos.products
SELECT sd.product_id, sd.demand_date
            FROM inv.sku_demand_daily sd
            WHERE NOT EXISTS (
                SELECT 1 FROM pos.products p WHERE p.product_id = sd.product_id);

-- [HARD-28] inv.sku_demand_daily.location_id → hr.locations
SELECT sd.location_id, sd.demand_date
            FROM inv.sku_demand_daily sd
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = sd.location_id);

-- [HARD-29] inv.products.supplier_id → inv.suppliers
SELECT ip.inv_product_id, ip.supplier_id
            FROM inv.products ip
            WHERE ip.supplier_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM inv.suppliers s
                WHERE s.supplier_id = ip.supplier_id);

-- [HARD-30] inv.receipts.supplier_id → inv.suppliers
SELECT r.receipt_id, r.supplier_id
            FROM inv.receipts r
            WHERE r.supplier_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM inv.suppliers s
                WHERE s.supplier_id = r.supplier_id);

-- [HARD-31] inv.supplier_delivery_schedules.supplier_id → inv.suppliers
SELECT ds.schedule_id, ds.supplier_id
            FROM inv.supplier_delivery_schedules ds
            WHERE NOT EXISTS (
                SELECT 1 FROM inv.suppliers s
                WHERE s.supplier_id = ds.supplier_id);

-- [HARD-32] inv.short_ship_events.fulfillment_item_id → fulfillment.items
--
-- A DSD short-ship has NO fulfillment behind it (t_d74d67a3), so the column is
-- NULL for detected_source = 'dsd_delivery' and this anti-join must skip those
-- rows — otherwise every DSD short reads as an orphaned FK.
--
SELECT se.short_ship_id, se.fulfillment_item_id
            FROM inv.short_ship_events se
            WHERE se.fulfillment_item_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM fulfillment.items fi
                WHERE fi.item_id = se.fulfillment_item_id)
              AND se.event_dt::date < CURRENT_DATE;

-- [HARD-33] inv.short_ship_events.supplier_id → inv.suppliers
SELECT se.short_ship_id, se.supplier_id
            FROM inv.short_ship_events se
            WHERE NOT EXISTS (
                SELECT 1 FROM inv.suppliers s
                WHERE s.supplier_id = se.supplier_id)
              AND se.event_dt::date < CURRENT_DATE;

-- [HARD-34] inv.short_ship_events.location_id → hr.locations
SELECT se.short_ship_id, se.location_id
            FROM inv.short_ship_events se
            WHERE NOT EXISTS (
                SELECT 1 FROM hr.locations l WHERE l.location_id = se.location_id)
              AND se.event_dt::date < CURRENT_DATE;

-- [HARD-35] inv.supplier_credit_memos.short_ship_id → inv.short_ship_events
SELECT m.credit_memo_id, m.short_ship_id
            FROM inv.supplier_credit_memos m
            WHERE NOT EXISTS (
                SELECT 1 FROM inv.short_ship_events se
                WHERE se.short_ship_id = m.short_ship_id);

-- [HARD-36] inv.supplier_credit_memos.supplier_id → inv.suppliers
SELECT m.credit_memo_id, m.supplier_id
            FROM inv.supplier_credit_memos m
            WHERE NOT EXISTS (
                SELECT 1 FROM inv.suppliers s
                WHERE s.supplier_id = m.supplier_id);

-- [HARD-37] inv.dsd_deliveries.schedule_id → inv.supplier_delivery_schedules
SELECT d.dsd_delivery_id, d.schedule_id
            FROM inv.dsd_deliveries d
            WHERE NOT EXISTS (
                SELECT 1 FROM inv.supplier_delivery_schedules ds
                WHERE ds.schedule_id = d.schedule_id)
              AND d.delivery_date < CURRENT_DATE;

-- [HARD-38] inv.dsd_delivery_items.dsd_delivery_id → inv.dsd_deliveries
SELECT i.dsd_item_id, i.dsd_delivery_id
            FROM inv.dsd_delivery_items i
            WHERE NOT EXISTS (
                SELECT 1 FROM inv.dsd_deliveries d
                WHERE d.dsd_delivery_id = i.dsd_delivery_id);

-- [HARD-39] inv.dsd_deliveries.supplier_id → inv.suppliers, and it must be a DSD vendor
SELECT d.dsd_delivery_id, d.supplier_id, s.fulfillment_model
            FROM inv.dsd_deliveries d
            JOIN inv.suppliers s ON s.supplier_id = d.supplier_id
            WHERE s.fulfillment_model <> 'dsd'
              AND d.delivery_date < CURRENT_DATE;

-- [HARD-40] pos.loyalty_point_transactions — one direction per row, and never a negative balance
--
-- The ledger was credit-only: 534,250 `purchase` / `tier_upgrade` / `bonus`
-- rows, zero `redemption` rows, so every redemption metric downstream published
-- a structural zero (t_74280120). A row that both earns and redeems is equally
-- wrong — it double-counts the event — and a redemption larger than the balance
-- would show as a negative `balance_after`. All three are source-side facts, so
-- they belong in the sweep rather than only in a model test. No time filter:
-- the invariant is per row and cannot be transiently violated by a partial day.
--
SELECT pt_id, member_id, points_earned, points_redeemed, balance_after
            FROM pos.loyalty_point_transactions
            WHERE (points_earned > 0) = (points_redeemed > 0)
               OR balance_after < 0;

-- [HARD-41] pos.coupons.max_uses — the redemption-rate denominator exists
--
-- `mart_promotion_redemption.redemption_rate_pct` divides `uses_count` by
-- `max_uses`. Every coupon was seeded with a NULL cap, so the mart published
-- 100 % NULL even where the redemption count was real (t_74280120). Seeding now
-- writes a cap and `pos.backfill_coupon_max_uses()` repairs legacy rows at
-- boot; this assertion is what notices if either path stops running.
--
SELECT coupon_id, code, uses_count
            FROM pos.coupons
            WHERE max_uses IS NULL;

-- [HARD-42] pos.loyalty_point_transactions — balance_after is the member's chain up to that row
--
-- The ledger is a CHAIN, and HARD-40 could only see one row at a time — the
-- sign, not the arithmetic. `balance_after` must equal the sum of
-- `points_earned - points_redeemed` over that member's rows AT OR BEFORE it,
-- in the ledger's canonical order: `(transaction_dt, pt_id)`, with an opening
-- `bonus` row (no transaction) ahead of everything (hence `-infinity`).
--
-- The order is not incidental. `_record_loyalty_points` used to derive
-- `balance_after` from a whole-ledger SUM, so a forced backfill of a window
-- narrower than a member's history re-derived the replayed rows against rows
-- that came later and were funded by the rows the clear had just deleted: 0
-- offenders on one pass over 14..16, **11** after a one-day replay (one member
-- at -399), on the supported force-backfill path (t_4df9f782). The writer now
-- anchors on "rows strictly before this instant" and `settle_loyalty_ledger`
-- re-derives everything from a pass's start, so this holds by construction;
-- it is asserted because "by construction" is exactly what the next writer
-- will break.
--
-- Completed-day filter: a row's prefix is entirely in the past, so today's
-- rows are excluded rather than checked against a chain that realtime is still
-- extending (the harness requires the filter on any time-bounded column).
--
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
            WHERE balance_after <> chain;

-- [HARD-43] pos.loyalty_members.points_balance is the end of the member's ledger
--
-- `points_balance` is a STATE column that nothing unwinds: the forced-backfill
-- clear deletes a window's ledger rows and leaves the member row holding the
-- points those rows earned, so the two disagree by the whole of the deleted
-- window (t_4df9f782). It is now DERIVED — recomputed from the ledger at the
-- end of every backfill pass and after every batch — so the invariant is that
-- the column is the member's ledger total, full stop. Measured 0 offenders on
-- a healthy data dir (815,955 rows) and 300 of 300 after a narrow replay with
-- the old code.
--
SELECT lm.member_id, lm.points_balance,
                   COALESCE(l.total, 0) AS ledger_total
            FROM pos.loyalty_members lm
            LEFT JOIN (
                SELECT lpt.member_id,
                       SUM(lpt.points_earned - lpt.points_redeemed)::INT AS total
                FROM pos.loyalty_point_transactions lpt
                GROUP BY lpt.member_id
            ) l ON l.member_id = lm.member_id
            WHERE lm.points_balance <> COALESCE(l.total, 0);

-- --------------------------------------------------------------------------
-- SEMANTIC_TYPE — ordering.store_orders.store_location_id must be a STORE location
-- --------------------------------------------------------------------------

-- [SEMA-01] ordering.store_orders.store_location_id must be a STORE location
SELECT so.order_id, so.store_location_id, l.location_type
            FROM ordering.store_orders so
            JOIN hr.locations l ON l.location_id = so.store_location_id
            WHERE l.location_type <> 'store'
              AND so.created_at::date < CURRENT_DATE;

-- [SEMA-02] ordering.store_orders.warehouse_location_id must be WAREHOUSE/DC
SELECT so.order_id, so.warehouse_location_id, l.location_type
            FROM ordering.store_orders so
            JOIN hr.locations l ON l.location_id = so.warehouse_location_id
            WHERE l.location_type NOT IN ('warehouse', 'dc')
              AND so.created_at::date < CURRENT_DATE;

-- [SEMA-03] transport.loads.warehouse_location_id must be WAREHOUSE/DC
SELECT l.load_id, l.warehouse_location_id, loc.location_type
            FROM transport.loads l
            JOIN hr.locations loc ON loc.location_id = l.warehouse_location_id
            WHERE loc.location_type NOT IN ('warehouse', 'dc')
              AND l.created_at::date < CURRENT_DATE;

-- [SEMA-04] transport.loads.destination_location_id must be a STORE location
SELECT l.load_id, l.destination_location_id, loc.location_type
            FROM transport.loads l
            JOIN hr.locations loc ON loc.location_id = l.destination_location_id
            WHERE loc.location_type <> 'store'
              AND l.created_at::date < CURRENT_DATE;

-- [SEMA-05] fulfillment.orders.warehouse_location_id must be WAREHOUSE/DC
SELECT fo.fulfillment_id, fo.warehouse_location_id, loc.location_type
            FROM fulfillment.orders fo
            JOIN hr.locations loc ON loc.location_id = fo.warehouse_location_id
            WHERE loc.location_type NOT IN ('warehouse', 'dc')
              AND fo.created_at::date < CURRENT_DATE;

-- [SEMA-06] transport.loads.driver_id must be a TRANSPORT-department employee at a warehouse
SELECT l.load_id, l.driver_id, e.department, el.location_type
            FROM transport.loads l
            JOIN hr.employees e ON e.employee_id = l.driver_id
            JOIN hr.locations el ON el.location_id = e.location_id
            WHERE (e.department <> 'transport' OR el.location_type <> 'warehouse')
              AND l.created_at::date < CURRENT_DATE;

-- [SEMA-07] fulfillment.orders.assigned_to must be a WAREHOUSE-department employee at a warehouse
SELECT fo.fulfillment_id, fo.assigned_to, e.department, el.location_type
            FROM fulfillment.orders fo
            JOIN hr.employees e ON e.employee_id = fo.assigned_to
            JOIN hr.locations el ON el.location_id = e.location_id
            WHERE (e.department <> 'warehouse' OR el.location_type <> 'warehouse')
              AND fo.created_at::date < CURRENT_DATE;

-- [SEMA-08] ordering.store_orders.created_by must be a MANAGEMENT employee
SELECT so.order_id, so.created_by, e.department
            FROM ordering.store_orders so
            JOIN hr.employees e ON e.employee_id = so.created_by
            WHERE e.department <> 'management'
              AND so.created_at::date < CURRENT_DATE;

-- [SEMA-09] ordering.store_orders.approved_by must be a MANAGEMENT employee
SELECT so.order_id, so.approved_by, e.department
            FROM ordering.store_orders so
            JOIN hr.employees e ON e.employee_id = so.approved_by
            WHERE e.department <> 'management'
              AND so.created_at::date < CURRENT_DATE;

-- [SEMA-10] transport.load_items reconcile: each load_item.fulfillment_id exists
SELECT li.item_id, li.load_id, li.fulfillment_id
            FROM transport.load_items li
            WHERE li.fulfillment_id IS NOT NULL
              AND li.load_id IN (
                SELECT load_id FROM transport.loads WHERE created_at::date < CURRENT_DATE)
              AND NOT EXISTS (
                SELECT 1 FROM fulfillment.items fi
                WHERE fi.fulfillment_id = li.fulfillment_id);

-- [SEMA-11] inv.stockout_events: a POS row must not also carry an online_order_id (and vice versa)
SELECT se.stockout_id, se.channel, se.pos_transaction_id,
                   se.online_order_id
            FROM inv.stockout_events se
            WHERE se.event_dt::date < CURRENT_DATE
              AND ((se.channel = 'pos'     AND se.online_order_id IS NOT NULL)
                OR (se.channel = 'online' AND se.pos_transaction_id IS NOT NULL));

-- [SEMA-12] a parented POS stockout's product must have a rung-up line at exactly fulfilled_quantity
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
                  AND ti.quantity = se.fulfilled_quantity);

-- [SEMA-12b] a stockout's LINE parent is set exactly when the line was rung up, and it names a line of exactly fulfilled_quantity (t_09e8b318)
--
-- SEMA-12 above is the BASKET-grain arm: it passes if ANY transaction_items row
-- of the basket matches on (product, quantity), which is the ambiguity this card
-- removed — `choose_products` draws with replacement, so a basket can hold the
-- same product twice and that pair is not a key. At line grain the stockout names
-- ONE line, so "the till rang up less than the feed claims" becomes falsifiable.
--
-- Both halves live in one assertion because they fail for one reason: the writer
-- named the wrong parent, or no parent at all. Reads the columns that arrive
-- through `migrations/007_stockout_line_grain.sql`, so the pytest harness
-- registers it in TABLE_OR_COLUMN_OPTIONAL (probe on the column).
--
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
              );

-- [SEMA-13] the daily demand ledger must reconcile (requested = fulfilled + lost) for every row
SELECT sd.location_id, sd.product_id, sd.demand_date,
                   sd.requested_units, sd.fulfilled_units, sd.lost_units
            FROM inv.sku_demand_daily sd
            WHERE sd.lost_units <> sd.requested_units - sd.fulfilled_units
               OR sd.requested_units < sd.fulfilled_units;

-- [SEMA-14] a short-ship's vendor must be the vendor that supplies the product
--
-- SCOPED to short-ships written under the vendor assignment that is on disk now
-- (t_e57e4397, t_b6a60132).
--
-- `inv.products.supplier_id` is the product's CURRENT vendor; a short-ship
-- records the vendor that failed AT THAT MOMENT. Until t_e57e4397 the seed
-- re-drew the department->vendor map on every boot, so every restart re-pointed
-- the catalogue and left the short-ships already written pointing at the vendor
-- it had replaced. Measured on dev/106 on 2026-11-28: 17,412 of 21,627 rows
-- orphaned, and every single one of them was written before that boot's re-seed
-- (20:21:16); every short-ship written after it was clean. test/107 showed 0 only
-- because its data dir had been re-created 3 minutes later.
--
-- That history is NOT repairable by migration: the vendor that supplied the
-- goods at the time is recorded nowhere except in these rows, so re-pointing a
-- product cannot make them agree without falsifying the attribution they carry.
-- The seed now keeps the stored assignment, and `inv.products.supplier_assigned_at`
-- records when each product's CURRENT vendor was installed — it moves only when
-- the seed re-points `supplier_id`, never when it restates the promised lead time
-- or the denormalised vendor name (t_b6a60132). This assertion therefore compares
-- each product's short-ships written since THAT PRODUCT'S OWN assignment, so a
-- lead-time restatement cannot narrow the window to an empty, passing set. A live
-- write-path bug — a short-ship recorded against the wrong vendor the moment it is
-- written — is still caught.
--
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
              AND se.created_at >= ip.supplier_assigned_at;

-- [SEMA-15] a short_ship_event's quantities must match the fulfillment line it came from
SELECT se.short_ship_id, se.quantity_requested, se.quantity_picked,
                   fi.quantity_requested AS fi_requested,
                   fi.quantity_picked AS fi_picked
            FROM inv.short_ship_events se
            JOIN fulfillment.items fi ON fi.item_id = se.fulfillment_item_id
            WHERE (se.quantity_requested <> fi.quantity_requested
               OR se.quantity_picked <> fi.quantity_picked)
              AND se.event_dt::date < CURRENT_DATE;

-- [SEMA-16] a DSD short-ship must be flagged as detected at a DSD delivery
--
-- SCOPED to short-ships whose PARENT was written under the vendor assignment
-- that is on disk now (t_d51fc2ca, the seam SEMA-14 and SEMA-30 use).
--
-- `inv.short_ship_events.supplier_id` records the product's CURRENT vendor at
-- the moment the row is written (`record_short_ships` reads
-- `inv.products.supplier_id`), so a vendor change between a store order being
-- raised and its goods being received re-labels the receipt against the NEW
-- vendor. When the 1.3.22 coverage repair (t_b5339905) moved Deli from the
-- INACTIVE DSD vendor FRFP — whose shelves fall back to warehouse ordering by
-- design — to the ACTIVE DSD vendor KEHE, 158 Deli warehouse store orders had
-- already been raised (2026-12-30 00:00:44 .. 00:59:09), before that boot's
-- assignment at 07:15:52. Goods from them arrived at the receiving dock at
-- 20:35:34 .. 23:56:44 and those short-ships took the current vendor (KEHE,
-- dsd) while `detected_source` stayed `'receiving'`: 411 rows on test/107 and
-- 246 on prod/109, all 45 / 44 Deli SKUs across 3 stores. Those orders were
-- lawful warehouse-channel orders when raised and the vendor that supplied them
-- at the time is recorded nowhere, exactly the history SEMA-30 scopes out
-- (t_6dde0c4a).
--
-- An epoch clause on the short-ship's own `se.created_at` does NOT exclude
-- them: that clock is the receiving dock's write instant (20:35), already AFTER
-- the 07:15 assignment. The scope therefore reaches the ORIGINATING store order
-- through `se.fulfillment_id -> fulfillment.orders.store_order_id ->
-- ordering.store_orders.created_at` and compares that write clock to
-- `inv.products.supplier_assigned_at`. A `dsd_delivery` short has no
-- fulfillment parent (its CHECK ties that to the source), so its own write
-- clock is the only one there is; `COALESCE(so.created_at, se.created_at)`
-- selects the parent clock where it exists. A live wrong-channel short — a
-- receive of a post-assignment order, or a `dsd_delivery` against a warehouse
-- vendor — is written after that assignment and is still caught, and a fresh
-- seed has no history to scope out. Measured 2026-12-31 on test/107: 411
-- offenders unscoped, 0 scoped; on prod/109: 246 unscoped, 0 scoped.
--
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
              AND COALESCE(so.created_at, se.created_at) >= ip.supplier_assigned_at;

-- [SEMA-17] a credit memo must exist only against a creditable short-ship
SELECT m.credit_memo_id, m.short_ship_id, se.is_creditable
            FROM inv.supplier_credit_memos m
            JOIN inv.short_ship_events se ON se.short_ship_id = m.short_ship_id
            WHERE NOT se.is_creditable;

-- [SEMA-18] a credit memo's vendor, product and location must match the short-ship's
SELECT m.credit_memo_id, m.supplier_id, se.supplier_id,
                   m.product_id, se.product_id, m.location_id, se.location_id
            FROM inv.supplier_credit_memos m
            JOIN inv.short_ship_events se ON se.short_ship_id = m.short_ship_id
            WHERE m.supplier_id IS DISTINCT FROM se.supplier_id
               OR m.product_id IS DISTINCT FROM se.product_id
               OR m.location_id IS DISTINCT FROM se.location_id;

-- [SEMA-19] a credit memo's amount must be the shortfall priced at the short-ship's cost
SELECT m.credit_memo_id, m.credit_amount, m.credit_quantity,
                   se.short_value, se.quantity_short
            FROM inv.supplier_credit_memos m
            JOIN inv.short_ship_events se ON se.short_ship_id = m.short_ship_id
            WHERE m.credit_quantity <> se.quantity_short
               OR m.credit_amount <> se.short_value;

-- [SEMA-20] a submitted claim must be dated on or before its claim_deadline
SELECT m.credit_memo_id, m.submitted_dt, m.claim_deadline
            FROM inv.supplier_credit_memos m
            WHERE m.submitted_dt IS NOT NULL
              AND m.submitted_dt::date > m.claim_deadline;

-- [SEMA-21] a resolved claim must resolve after it was submitted, never before
SELECT m.credit_memo_id, m.submitted_dt, m.resolved_dt
            FROM inv.supplier_credit_memos m
            WHERE m.submitted_dt IS NOT NULL
              AND m.resolved_dt IS NOT NULL
              AND m.resolved_dt < m.submitted_dt;

-- [SEMA-22] a short-ship must never be recorded against a line the warehouse fully picked
SELECT se.short_ship_id, se.quantity_picked, se.quantity_requested,
                   fi.pick_status
            FROM inv.short_ship_events se
            JOIN fulfillment.items fi ON fi.item_id = se.fulfillment_item_id
            WHERE fi.pick_status = 'picked'
              AND se.event_dt::date < CURRENT_DATE;

-- [SEMA-23] a short-ship's realized lead time must never be reported as negative
SELECT se.short_ship_id, se.realized_lead_time_days
            FROM inv.short_ship_events se
            WHERE se.realized_lead_time_days < 0
              AND se.event_dt::date < CURRENT_DATE;

-- [SEMA-24] a DSD delivery's item lines must reconcile with its header totals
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
                OR COUNT(*) <> d.line_count;

-- [SEMA-25] a DSD delivery's supplier must match the schedule's supplier
SELECT d.dsd_delivery_id, d.supplier_id, ds.supplier_id AS schedule_supplier
            FROM inv.dsd_deliveries d
            JOIN inv.supplier_delivery_schedules ds ON ds.schedule_id = d.schedule_id
            WHERE d.supplier_id IS DISTINCT FROM ds.supplier_id
              AND d.delivery_date < CURRENT_DATE;

-- [SEMA-26] a DSD delivery must land on a weekday the schedule actually visits
SELECT d.dsd_delivery_id, d.delivery_date, ds.delivery_weekday
            FROM inv.dsd_deliveries d
            JOIN inv.supplier_delivery_schedules ds
              ON ds.schedule_id = d.schedule_id
            WHERE (EXTRACT(ISODOW FROM d.delivery_date)::int - 1 <> ds.delivery_weekday)
              AND d.delivery_date < CURRENT_DATE;

-- [SEMA-27] a product's denormalised supplier_name must agree with its vendor's name
SELECT ip.product_id, ip.supplier_name, s.supplier_name AS vendor_name
            FROM inv.products ip
            JOIN inv.suppliers s ON s.supplier_id = ip.supplier_id
            WHERE ip.supplier_name IS DISTINCT FROM s.supplier_name;

-- [SEMA-28] a short-ship's fulfillment parents must match its detected_source
--
-- A receiving short came off one of OUR fulfillment lines (both parents NOT
-- NULL); a DSD short came off the vendor's own truck, which has no fulfillment
-- behind it (both parents NULL). The source CHECK short_ship_requires_its_parents
-- is the same invariant; this restates it where the catalog cannot be trusted to
-- have the migration yet (t_d74d67a3).
--
SELECT se.short_ship_id, se.detected_source,
                   se.fulfillment_item_id, se.fulfillment_id
            FROM inv.short_ship_events se
            WHERE (se.detected_source = 'receiving'
                   AND (se.fulfillment_item_id IS NULL
                        OR se.fulfillment_id IS NULL))
               OR (se.detected_source = 'dsd_delivery'
                   AND (se.fulfillment_item_id IS NOT NULL
                        OR se.fulfillment_id IS NOT NULL));

-- [SEMA-29] a DSD delivery's recorded window must be the one its schedule promised
--
-- The drop writes the schedule's `delivery_window_start` so "did the truck arrive
-- inside the window it promised" can be computed at all (t_120b25b0). NULL is
-- allowed on purpose: the column is nullable and a row generated before that card
-- has no window recorded, which is not a contradiction of the promise. A window
-- that IS recorded, however, must be the one the schedule names.
--
SELECT d.dsd_delivery_id, d.scheduled_window,
                   ds.delivery_window_start AS promised_window
            FROM inv.dsd_deliveries d
            JOIN inv.supplier_delivery_schedules ds
              ON ds.schedule_id = d.schedule_id
            WHERE d.scheduled_window IS NOT NULL
              AND d.scheduled_window IS DISTINCT FROM ds.delivery_window_start
              AND d.delivery_date < CURRENT_DATE;

-- [SEMA-30] a store order must never carry a SKU a DSD vendor delivers direct
--
-- One shelf, ONE replenishment channel (t_d59b551f). A DSD vendor restocks the
-- shelf with its own truck, so `ordering.check_and_create_orders` no longer
-- raises a store order for its SKUs. Before the split, a DSD vendor's
-- perishables were ordered from our warehouse, rode one of our trucks, and a
-- pick short at the dock was recorded `detected_source = 'receiving'` against a
-- vendor that delivers direct — which is SEMA-16 red on a fresh seed (20-37
-- rows), and a vendor-performance mart attributing one vendor's failures to two
-- channels, one of which it does not use.
--
-- SEMA-16 asks whether the EVENT's source matches the vendor's model; this asks
-- the upstream question, so the defect is caught before anything reaches a dock.
--
-- SCOPED to store-order lines WRITTEN under the vendor assignment that is on
-- disk now (t_6dde0c4a). `inv.products.supplier_id` is the product's CURRENT
-- vendor and `ordering.store_order_items` records no vendor of its own, so a
-- line raised while the shelf was on the warehouse channel cannot be told by
-- anything it carries from one raised on a DSD channel. When the 1.3.22 coverage
-- repair (t_b5339905) moved Deli from the INACTIVE DSD vendor FRFP — whose
-- shelves fall back to warehouse ordering by design, because
-- `ordering.check_and_create_orders` skips only an ACTIVE DSD vendor — to the
-- ACTIVE DSD vendor KEHE, every pre-existing Deli store-order line joined to
-- KEHE and read as SEMA-30: 15,795 rows on test/107 (all order_dt 2026-12-29)
-- and 15,826 on prod/109 (87 on 2026-12-28, 15,739 on 2026-12-29), all 45 Deli
-- SKUs, written 2026-12-29 11:05 .. 2026-12-30 00:59 — before that boot's
-- assignment at 07:15 / 07:20 EST. Those lines were lawful when raised and the
-- vendor that supplied them at the time is recorded nowhere, so re-pointing
-- them would falsify the attribution, exactly the history SEMA-14 refuses to
-- rewrite.
--
-- `inv.products.supplier_assigned_at` is when THIS product's current vendor
-- became its vendor — the same seam SEMA-14 scopes to: it moves only when the
-- seed re-points `supplier_id`, never on a lead-time restatement — so this check
-- now asks whether an order line was written under the vendor on disk. The
-- clock is `so.created_at`, the row's WRITE instant, not `so.order_dt`, the
-- simulated business time: a backfilled order row is written NOW for a
-- historical order_dt, so comparing order_dt would exclude every backfilled line
-- from the check. A live write-path bug — a wrong-channel order raised under the
-- current assignment — is written after that assignment and is still caught, and
-- a fresh install has no history to scope out. Measured 2026-12-30 on test/107:
-- 15,795 offenders unscoped, 0 scoped; on prod/109: 15,826 unscoped, 0 scoped.
--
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
              AND so.created_at >= ip.supplier_assigned_at;

-- [SEMA-31] a rejected claim must say why the vendor disputed it
--
-- `rejection_reason` is the only explanation the analyst deciding whether to
-- escalate ever gets. REASON_PAY_PROFILE carried the vendor's rejection text for
-- two of its five short reasons; `warehouse_shortage`, `out_of_stock` and
-- `weather_carrier_delay` were `(pay_rate, None)` and advance_credit_memos
-- writes that straight into the reject UPDATE — 60 of 119 rejected memos on the
-- CT107 reseed, all three of the broken reasons (t_ec78f608). The source has a
-- CHECK for this now (credit_rejected_requires_reason); this restates it for a
-- slot whose data dir has not had the boot migration yet, and for the rows the
-- old profile already wrote there.
--
SELECT m.credit_memo_id, m.short_reason, m.rejection_reason
            FROM inv.supplier_credit_memos m
            WHERE m.memo_status = 'rejected'
              AND (m.rejection_reason IS NULL
                   OR btrim(m.rejection_reason) = '');

-- [SEMA-32] pos.transaction_items — line_total = quantity*unit_price - discount, and a coupon/deal-tagged line carries a non-zero discount
--
-- A coupon / deal reference used to be decoration: `transaction_items.discount`
-- was 0 on 7.67 M rows of a normal backfill while the headers carried $5.1 M of
-- coupon+deal savings, so `mart_product_performance.total_discounts` and three
-- other data-lab marts published a structural zero as if it were a measurement
-- (t_0a72c6a5). `discount` is a LINE-LEVEL dollar amount — not a per-unit one —
-- and the line has to balance: `line_total = quantity * unit_price - discount`.
-- A line that names a promotion must carry some of its money.
--
SELECT ti.item_id, ti.transaction_id, ti.quantity, ti.unit_price,
                   ti.discount, ti.line_total, ti.coupon_id, ti.deal_id
            FROM pos.transaction_items ti
            JOIN pos.transactions t ON t.transaction_id = ti.transaction_id
            WHERE (ROUND(ti.line_total, 2)
                     <> ROUND(ti.quantity * ti.unit_price - ti.discount, 2)
                   OR ((ti.coupon_id IS NOT NULL OR ti.deal_id IS NOT NULL)
                       AND ti.discount <= 0))
              AND t.transaction_dt::date < CURRENT_DATE;

-- [SEMA-33] pos.transactions — the header and its lines agree to the cent: sum(line_total) = subtotal - coupon - deal, and sum(discount) = gross - net
--
-- `transactions.subtotal` deliberately keeps its old meaning: the line net
-- BEFORE the transaction-level coupon/deal. So the two identities are
--
--     sum(line_total) = subtotal - coupon_savings - deal_savings
--     sum(discount)   = sum(quantity * unit_price) - sum(line_total)
--
-- and together they mean no discount money exists only on the header. Note the
-- second one, not `sum(discount) = coupon + deal`, is the general form: a
-- scenario-activated department promotion is a line discount with no header
-- column of its own, and it must not make the assertion fail.
--
-- THIS CHECK STARTS AT 2026-10-30 (SEMA33_FLOOR), one day after a closed band of
-- residue. data-lab's source retention ran row-scoped deletes before the
-- family-atomic rule landed (t_713d0342, data-lab 3830a7bc, 2026-11-30), so 60
-- headers dated 2026-10-24..2026-10-29 lost line rows while the header survived:
-- $3,595.49 of `subtotal - coupon - deal` with no line behind it, and 1-3
-- surviving lines per basket on a table that routinely holds up to 15. The
-- evidence was deleted, so re-deriving the header would write money that never
-- existed, and deleting the families would delete the `pos.returns` rows that hold
-- them — every one of the 60 is held by a return dated 2026-11-06..2026-11-11,
-- still inside the 31-day source window. The band is therefore not a policy:
-- under the family rule each family is deleted whole once its holding return ages
-- out (last 2026-12-19), and `SEMA33_FLOOR` can then be raised to 1900-01-01
-- exactly as data-lab's `pos_header_lines_since` var comment says. Until then the
-- floor is what keeps this check able to catch a NEW half-deleted transaction,
-- which can only appear at the head of the retention window, far above 2026-10-30.
-- The sibling punch-less band (SEMA-35) is the other residue of the same era; it
-- was made possible by the missing day-grain cutoff, t_b3ab4bc4. Measured
-- 2026-12-07 on dev/106: 60 offenders below the floor, 0 on or after it.
--
SELECT t.transaction_id, t.subtotal, t.coupon_savings, t.deal_savings,
                   ROUND(SUM(ti.line_total), 2)               AS line_net,
                   ROUND(SUM(ti.discount), 2)                 AS line_discount,
                   ROUND(SUM(ROUND(ti.quantity * ti.unit_price, 2)), 2) AS line_gross
            FROM pos.transactions t
            JOIN pos.transaction_items ti
              ON ti.transaction_id = t.transaction_id
            WHERE t.transaction_dt::date < CURRENT_DATE
              AND t.transaction_dt::date >= DATE '2026-10-30'
            GROUP BY t.transaction_id, t.subtotal, t.coupon_savings, t.deal_savings
            HAVING ABS(ROUND(SUM(ti.line_total), 2)
                       - (t.subtotal - t.coupon_savings - t.deal_savings)) > 0.01
                OR ABS(ROUND(SUM(ti.discount), 2)
                       - (ROUND(SUM(ROUND(ti.quantity * ti.unit_price, 2)), 2)
                          - ROUND(SUM(ti.line_total), 2))) > 0.01;

-- [SEMA-34] timeclock.events — every employee-day on a completed day pairs its punches and its break halves
--
-- This is data-lab's `assert_timeclock_pairs` (severity=error) restated at the
-- source, so the generator's own suite catches the shape the instant it is
-- written rather than one pipeline run later. Measured on test/107 2026-10-15:
-- 16 `clock_in` against 63 `clock_out`, 47 employee-days carrying a clock-out
-- whose clock-in did not exist — and no later backfill pass could reach them,
-- because `run_backfill` decided a day was done from its POS rows alone
-- (t_30410dea). Scoped to completed days for the same reason the warehouse test
-- is: a shift still open today is legitimate.
--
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
                   <> count(*) FILTER (WHERE e.event_type = 'break_end');

-- [SEMA-35] timeclock.events — a completed day with sales has a punch stream at all
--
-- The half of the invariant the warehouse test cannot see: `assert_timeclock_pairs`
-- groups the rows that exist, so a day with NO rows passes it vacuously. Test/107
-- after the 2026-11-16 reset held 2026-10-12 … 10-15 with 766–1,789 sales rows
-- and zero punches, and nothing anywhere went red (t_30410dea). A store that
-- traded owes its roster a clock.
--
-- THIS CHECK STARTS AT 2026-11-06 (SEMA35_FLOOR), one day after a closed band of
-- residue. Before data-lab's day-grain cutoff landed (t_b3ab4bc4, data-lab
-- a6d7d4e0, 2026-12-07) the punch stream and the POS stream aged out on different
-- runs, so 13 days dated 2026-10-24..2026-11-05 kept 2-88 POS rows each and zero
-- `timeclock.events` rows — 445 rows in total, against 1,362-9,363 on complete
-- days since 2026-11-06 on the same slot. There is no punch left to reconstruct
-- from, so the only repairs available are to invent shifts or to scope the check
-- to the closed band; the band cannot be deleted either, because every surviving
-- POS row is held by a `pos.returns` row dated 2026-11-06..2026-11-17, and the
-- family rule (t_713d0342) holds each family whole while any row is inside the
-- 31-day window.
-- Under that rule the bands disappear when the last holding return ages out on
-- 2026-12-19, and `SEMA35_FLOOR` can then be raised to 1900-01-01. Until then the
-- floor keeps the check honest: a NEW punch-less trading day can only come from a
-- new partial delete — which the day-grain cutoff now refuses — or a generator
-- defect at the head of the window, both far above 2026-11-06. The sibling
-- half-deleted-header band (SEMA-33) is the other residue of the same era; the
-- family rule is what made it possible, and SEMA-33 carries its floor. Measured
-- 2026-12-07 on dev/106: 13 days below the floor, 0 on or after it.
--
SELECT d.transaction_date, d.pos_rows, coalesce(t.punch_rows, 0) AS punch_rows
            FROM (
                SELECT transaction_dt::date AS transaction_date, count(*) AS pos_rows
                FROM pos.transactions
                WHERE transaction_dt::date < CURRENT_DATE
                  AND transaction_dt::date >= DATE '2026-11-06'
                GROUP BY 1
            ) d
            LEFT JOIN (
                SELECT event_dt::date AS event_date, count(*) AS punch_rows
                FROM timeclock.events
                GROUP BY 1
            ) t ON t.event_date = d.transaction_date
            WHERE coalesce(t.punch_rows, 0) = 0;

-- [SEMA-36] pos.products — current_price stays anchored to reference_price
--
-- `reference_price` is the demand curve's pivot and the SKU's everyday shelf
-- price; `current_price` is the live walk around it. Before t_e58b4d3a that walk
-- was a +1 %-mean multiplicative random walk with no anchor, driven by a
-- 96-ticks/day frequency law nothing actually ran at, so it compounded: test/107
-- (22 days of realtime) held a median ratio of 7.27x and a worst SKU at 60.52x,
-- and once the ratio left `elasticity.DEMAND_WEIGHT_CLIP` the price stopped
-- moving demand at all. Nothing went red — the elasticity and promotion marts
-- simply published nonsense for three weeks.
--
-- The fix anchors the walk (mean reversion toward the pivot, stationary spread
-- ~ +/-10 %), so this assertion is a *detector*, not a calibration: 2.0x / 0.25x
-- sit far outside the walk's band and far inside the defect, and unlike the
-- configured `pricing.price_max_ratio` they cannot move with a config change.
--
SELECT product_id, sku, current_price, reference_price,
                   ROUND(current_price / reference_price, 4) AS ratio
            FROM pos.products
            WHERE reference_price IS NOT NULL
              AND reference_price > 0
              AND (current_price / reference_price > 2.0
                   OR current_price / reference_price < 0.25);

-- [SEMA-37] inv.sku_demand_daily — a closed day's lost_units equals the stockout_events lost_quantity written for it
--
-- The demand ledger is the per-store-SKU-day accumulator that
-- `mart_lost_sales_safety_stock` publishes lost_units / lost_value / fill_rate
-- from; `inv.stockout_events` is the same lost demand as the events
-- `inventory.flush_sales` wrote it from. On a day written ONCE they are
-- identical — test/107 read 279,515.2 lost units on both sides, exactly 1:1 at
-- (location, product, day) grain for every closed day above the retention floor.
-- A day that is RE-GENERATED breaks it, because the ledger is written with
-- `lost_units = lost_units + EXCLUDED.lost_units`: a replay adds to the day it
-- replaced. dev/106, 30-day window force-backfilled twice, held 308,882.6 lost
-- units against the event feed's 112,041.8 (2.76x; 13,356 store-SKU-days on the
-- inflated side, none on the other). The forced-backfill clear now deletes the
-- ledger for the window it regenerates and `run_backfill` resets a day it
-- writes from hour 0 (t_7e719944).
--
-- CLOSED days only, and only days at or after the first day BOTH feeds cover:
-- retention trims the front of each table independently, so its boundary day
-- (2026-10-16 on test/107: 625 pairs where the event feed still held 6,891.9
-- lost units and the ledger held no row) is a half-retained day, not a
-- disagreement. `greatest()` ignores NULLs, so an EMPTY ledger against a
-- populated event feed still fails.
--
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
                      - COALESCE(e.lost_units, 0)) > 0.001;

-- --------------------------------------------------------------------------
-- TEMPORAL — pos.transaction_items.coupon_id — transaction_dt must be inside the coupon's valid_from..valid_until
-- --------------------------------------------------------------------------

-- [TIME-01] pos.transaction_items.coupon_id — transaction_dt must be inside the coupon's valid_from..valid_until
SELECT ti.item_id, ti.coupon_id, t.transaction_dt::date,
                   c.valid_from, c.valid_until
            FROM pos.transaction_items ti
            JOIN pos.transactions t ON t.transaction_id = ti.transaction_id
            JOIN pos.coupons c ON c.coupon_id = ti.coupon_id
            WHERE ti.coupon_id IS NOT NULL
              AND t.transaction_dt::date NOT BETWEEN c.valid_from AND c.valid_until
              AND t.transaction_dt::date < CURRENT_DATE;

-- [TIME-02] pos.transaction_items.deal_id — transaction_dt must be inside the combo deal's valid_from..valid_until
SELECT ti.item_id, ti.deal_id, t.transaction_dt::date,
                   d.valid_from, d.valid_until
            FROM pos.transaction_items ti
            JOIN pos.transactions t ON t.transaction_id = ti.transaction_id
            JOIN pos.combo_deals d ON d.deal_id = ti.deal_id
            WHERE ti.deal_id IS NOT NULL
              AND t.transaction_dt::date NOT BETWEEN d.valid_from AND d.valid_until
              AND t.transaction_dt::date < CURRENT_DATE;

-- [TIME-03] online.orders.completed_dt — an order cannot be completed before it was placed
--
-- `completed_dt` is the pass clock at the instant the order was completed, never
-- a sampled duration, so a completion earlier than its placement is not a
-- simulation of anything: it is a pass whose clock was behind the row it
-- advanced, and it makes every duration / SLA / on-time metric for that order
-- read negative. 988 rows on dev (worst -20 h 46 m) reached the EDW this way
-- because `advance_online_lifecycle` selected open orders with no bound on
-- `placed_dt` and completed them on a bare dice roll (t_c9ea180f). The
-- generator now refuses to advance a row before its own clock and the source
-- carries `online_orders_completed_after_placed`; this restates the invariant
-- for a slot whose data dir has not had the boot migration yet.
--
SELECT o.order_id, o.placed_dt, o.completed_dt
            FROM online.orders o
            WHERE o.completed_dt IS NOT NULL
              AND o.completed_dt < o.placed_dt;

-- [TIME-04] online.order_events.event_dt — an event cannot precede the order it belongs to
--
-- The same lifecycle pass that completed the order early journalled the event at
-- the same early instant, so `order_events` carried events dated before the order
-- existed (12 on the test slot the day the fix landed). A terminal event belongs
-- at the completion it recorded; `migrations/005_online_order_clock.sql` moves the
-- historical ones and the generator can no longer write one (t_c9ea180f).
-- Scoped to completed days like every other `event_dt` assertion; today is covered
-- by the order-side CHECK `online_orders_completed_after_placed`, enforced at write
-- time on every row.
--
SELECT e.event_id, e.event_type, e.event_dt, o.placed_dt
            FROM online.order_events e
            JOIN online.orders o ON o.order_id = e.order_id
            WHERE e.event_dt < o.placed_dt
              AND o.placed_dt::date < CURRENT_DATE;

-- [TIME-05] online.orders.completed_dt — an order is completed inside its own lifecycle window (<= placed_dt + 24 h)
--
-- The other end of the TIME-03 band (t_e1278564). `completed_dt` is the pass
-- clock, so it is only a completion while the pass that sees the order is near
-- the order's own time: the test slot's timeline had a 34-day hole (the source
-- retention window, partly re-created by a backfill), so its first pass over a
-- 2026-10-08 order was 2026-11-15 and that became the completion — 37 days 02 h,
-- 56 rows over 24 h, and the only reason `mart_online_fulfillment`'s two
-- duration bounds were red. The generator now bounds every instant it writes for
-- an order to `placed_dt + online.max_fulfillment_hours` (24 h by default) and
-- derives a late one from the order; `migrations/006_online_order_ceiling.sql`
-- clamps the rows earlier images wrote.
-- Not scoped to completed days, like TIME-03: `completed_dt` is not a
-- time-bounded column of a partial day and the band cannot be transiently
-- violated (an order placed today cannot yet be 24 h past its placement). The
-- 24 h here mirrors the config default;
-- `test_online_order_clock.py::test_the_band_assertion_matches_the_config_ceiling`
-- parses this SQL and fails if the two drift.
--
SELECT o.order_id, o.fulfillment_type, o.placed_dt, o.completed_dt,
                   o.completed_dt - o.placed_dt AS span
            FROM online.orders o
            WHERE o.completed_dt IS NOT NULL
              AND o.completed_dt > o.placed_dt + interval '24 hours';
