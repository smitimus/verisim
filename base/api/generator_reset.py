"""
Wipe-and-reseed for a generated database — `POST /{industry}/generator/reset`.

What it does, and deliberately does not do
------------------------------------------

The card asked for "wipe mock schemas + re-backfill N days". Wiping *schemas* is not
implemented, and the reason matters for anyone who reads this expecting a DROP SCHEMA:

1. **It would corrupt the running generator.** The generator process calls `seed_all()`
   once at startup and holds the seeded UUIDs (`locations`, `employees`, `products`,
   `trucks`) in memory for its whole life. If the API dropped the schemas behind it, the
   next tick would write foreign keys into tables that no longer contain those rows. There
   is no coordination between the API and the generator process, so "drop the schemas" is
   not a safe operation from here.
2. **It would not fix the problem it was aimed at.** The destructive `mv` runbook in
   AGENTS.md exists because a PG16 data dir will not start under the PG18 binary
   (`postgres exits 1`, so the API cannot connect to run any endpoint at all). No API
   endpoint can help with that.

So this deletes generated *data* and lets the generator rebuild it, which keeps the
codebase's existing invariant — "reference/seed data is never touched", the same rule
`_clear_date_range` documents — and delivers the part that is actually useful: a
destructive re-seed driven from automation, with no data-dir `mv`.

Safety
------

* **Guard rail.** Requires ``confirm="WIPE_AND_RESEED"``. A bare ``POST`` cannot destroy a
  database, so a mis-routed call, a stray ``curl`` from a dashboard, or a browser
  prefetch cannot do it. This is a deliberate hard failure, not a warning: the card's
  acceptance criterion is a confirmation-guarded endpoint.
* **Generator stopped first.** A live generator mid-tick would insert rows into the tables
  being emptied. The endpoint stops the generator, and refuses to run while a backfill is
  in flight (that backfill holds its own uncommitted day of work; see ``started_at``).
* **Reference data survives.** Locations, employees, products, departments, customers,
  coupons, deals, trucks, courses and queued configuration are kept, so the generator's
  in-memory seed still matches what is on disk. Only generated time-series rows go. The
  shelf (`inv.stock_levels`) counts as seed data here for a measured reason: it is created
  once by `seed_inventory()` inside `seed_all()`, so a wipe that removed it left a
  disposable container writing 62,628 stockouts and zero sales, permanently.
* **Old data dirs work.** A `schema.sql` change only reaches a *fresh* bootstrap, so a data
  dir generated before `inv.stockout_events` / `inv.sku_demand_daily` /
  `weather.daily` / `pos.customers` existed has no such table. The table set is probed once
  per industry and missing tables are skipped — the same reason `_has_stockout_tables`
  exists in main.py.
* **Whole thing is one transaction.** Either every delete lands and the generator is
  re-armed, or nothing changes.
"""

from datetime import date, timedelta
from typing import Dict, List, Optional, Tuple

# The confirmation token. Deliberately a long, spellable string rather than `true`:
# `?confirm=true` is the kind of thing a health check or a retry loop sends by accident.
CONFIRM_TOKEN = "WIPE_AND_RESEED"

# Generated (time-series) tables, ordered CHILD-FIRST.
#
# The order is load-bearing. `_clear_date_range` in main.py had exactly this defect once:
# it emptied `pos.transactions` and `online.orders` without `inv.stockout_events`, which
# references both, so a forced backfill aborted on the FK the moment a stockout row existed
# (t_959cd040 found it; `_clear_date_range` now owns that closure as a statement list).
# This list is the whole-table analogue, and it is a topological order — each
# (industry, table) pair appears at most once per schema.
#
# Two rules keep it correct as the schema grows, both asserted by
# `grocery/api/tests/test_export_and_reset.py` against `schema.sql`:
#   1. every FK between two listed tables points from the earlier to the later one;
#   2. no table that references a listed table may be left out of the list (or out of
#      REFERENCE_TABLES) — a reset empties the parent and the DELETE then trips that FK.
# Rule 2 is the one that bit: `inv.short_ship_events` (vendor layer, t_d59b551f) references
# `fulfillment.items`, so a reset that skipped it would abort on any data dir written since.
#
# (schema.table, time column used to decide what is "generated") — the column is only used
# for reporting the window, never for filtering: a reset empties the whole table.
GROCERY_GENERATED_TABLES: List[str] = [
    # ── vendor layer (t_d59b551f): credit memos → short-ship events ──
    # `short_ship_events` names `fulfillment.items` / `fulfillment.orders`, so it has to
    # go before them; the memo is the event's own child. Both are left out of the list
    # in the 2026-10-03 original, which would have tripped
    # `short_ship_events_fulfillment_item_id_fkey` on every data dir written since.
    "inv.supplier_credit_memos",        # -> inv.short_ship_events, suppliers, products
    "inv.short_ship_events",            # -> fulfillment.items, fulfillment.orders, products
    "inv.dsd_delivery_items",           # -> inv.dsd_deliveries, pos.products
    "inv.dsd_deliveries",               # -> suppliers, supplier_delivery_schedules, locations
    # ── leaves: nothing else references these ──
    "inv.stockout_events",              # -> pos.transactions, online.orders, products, locations
    "inv.sku_demand_daily",             # -> products, locations
    "weather.daily",                    # standalone
    "online.order_events",              # -> online.orders
    "online.order_items",               # -> online.orders, products
    "pos.return_items",                 # -> pos.returns, transaction_items, products
    "pos.transaction_items",            # -> pos.transactions, products, coupons, combo_deals
    "pos.loyalty_point_transactions",   # -> pos.transactions, loyalty_members
    "pos.returns",                      # -> pos.transactions, loyalty_members, locations
    "inv.receipt_items",                # -> inv.receipts, products
    "inv.receipts",                     # -> inv.receipts -> transport.loads, employees, locations
    "inv.shrinkage_events",             # -> products, employees, locations
    "transport.load_items",             # -> transport.loads, fulfillment.orders, store_orders
    "transport.loads",                  # -> trucks, employees, locations
    "fulfillment.items",                # -> fulfillment.orders, products
    "fulfillment.orders",               # -> ordering.store_orders, employees, locations
    "ordering.store_order_items",       # -> ordering.store_orders, products
    "ordering.store_orders",            # -> employees, locations
    "hr.schedules",                     # -> employees, locations
    "timeclock.events",                 # -> employees, locations
    "online.orders",                    # -> loyalty_members, locations
    # pos.transactions last among the sales tables: stockouts, returns, line items,
    # loyalty points and every order/event row above already point at it.
    "pos.transactions",
    "control.generation_stats",         # no FKs, but per-tick history is generated data
]

GAS_STATION_GENERATED_TABLES: List[str] = [
    "inv.receipt_items",
    "pos.transaction_items",
    "pos.price_history",
    "fuel.price_history",
    "fuel.transactions",
    "pos.transactions",
    "inv.receipts",
    "control.generation_stats",
]

SUPPORT_GENERATED_TABLES: List[str] = [
    "chat.messages",
    "support.ticket_actions",
    "support.ticket_comments",
    "survey.surveys",
    "training.assignments",
    "voice.calls",
    "chat.sessions",
    "support.tickets",
    "control.generation_stats",
]

GENERATED_TABLES: Dict[str, List[str]] = {
    "grocery": GROCERY_GENERATED_TABLES,
    "gas-station": GAS_STATION_GENERATED_TABLES,
    "support": SUPPORT_GENERATED_TABLES,
}

# Reference/seed tables the generator holds in memory after `seed_all()`. Kept out of every
# list above, and asserted against by the test suite so a future table cannot be added to a
# generated list by accident: deleting one of these leaves the running generator writing FKs
# into empty tables.
REFERENCE_TABLES: Dict[str, List[str]] = {
    "grocery": [
        "hr.locations", "hr.employees", "pos.departments", "pos.products",
        "pos.coupons", "pos.combo_deals", "pos.loyalty_members", "pos.customers",
        "pos.price_history", "inv.products", "transport.trucks",
        "pricing.weekly_ads", "pricing.ad_items",
        # The shelf is SEED-ONLY state: `inventory.seed_inventory()` is called from
        # `seed_all()`, once per process at boot, and nothing re-creates the rows later.
        # Clearing it therefore does not "reset the shelves", it removes them: measured on
        # a disposable container (2026-11-21), a reset that emptied `inv.stock_levels` was
        # followed by a backfill that wrote **62,628 `inv.stockout_events` and zero
        # `pos.transactions`** — every sale capped at on-hand 0 — and the generator never
        # recovered, because the seeding it would need happens before the first tick.
        # Keeping the rows keeps an on-hand figure on every shelf; the replayed window
        # depletes it exactly as it depletes any other day.
        "inv.stock_levels",
    ],
    "gas-station": [
        "hr.locations", "hr.employees", "pos.employees", "pos.products",
        "pos.loyalty_members", "fuel.grades", "fuel.pumps", "inv.products",
        # Same seed-only rule as grocery: `inventory.seed_inventory()` creates these rows
        # and returns early (it keys on `inv.products`, which a reset keeps), so a wipe
        # that emptied this table would leave the pumps with nothing to sell.
        "inv.stock_levels",
    ],
    "support": [
        "hr.locations", "hr.employees", "support.queues", "support.categories",
        "support.customers", "training.courses",
    ],
}

# One probe per industry: the tables a given data dir actually has. A `schema.sql` change
# only reaches a fresh bootstrap, so this can legitimately be a subset.
_PRESENT_TABLES: Dict[str, set] = {}


def present_tables(query_fn, industry: str) -> set:
    """
    The tables this data dir actually has, probed once per API process.

    Cached per industry for the same reason `_has_stockout_tables` is cached in main.py:
    a data dir's schema does not change under a running API, so one lookup per process is
    enough — and a reset that re-probed per table would add 20 round trips to one request.
    """
    cached = _PRESENT_TABLES.get(industry)
    if cached is not None:
        return cached
    rows = query_fn(
        "SELECT table_schema || '.' || table_name AS t FROM information_schema.tables "
        "WHERE table_schema NOT IN ('pg_catalog', 'information_schema')",
        None, industry,
    )
    present = {row["t"] for row in rows}
    _PRESENT_TABLES[industry] = present
    return present


def forget_table_cache(industry: Optional[str] = None) -> None:
    """
    Drop the probe cache. The API calls this after a reset, because a reset is the one
    operation that can change what is on disk underneath a running process — and the
    build-time route strippers are not the only thing that can alter a schema.
    """
    if industry is None:
        _PRESENT_TABLES.clear()
    else:
        _PRESENT_TABLES.pop(industry, None)


def plan_reset(industry: str, present: set) -> Tuple[List[str], List[str]]:
    """
    -> (tables to empty, requested tables this data dir does not have)

    The second list is reported back rather than silently swallowed: "your reset skipped
    2 tables" is information a caller needs, because a table it expected to be emptied
    being absent usually means it is running an older image than its schema.sql.
    """
    if industry not in GENERATED_TABLES:
        return [], []
    requested = GENERATED_TABLES[industry]
    targets = [table for table in requested if table in present]
    missing = [table for table in requested if table not in present]
    return targets, missing


def default_backfill_range(days: int, today: Optional[date] = None) -> Tuple[date, date]:
    """
    The window a reset regenerates: `days` back through today.

    Inclusive of both ends, matching the backfill contract in AGENTS.md ("auto-backfills
    the last 30 days"). `days=30` therefore covers 31 calendar days, exactly as the
    generator's own `backfill_lookback_days` path does.
    """
    today = today or date.today()
    return today - timedelta(days=days), today


def validate_range(start: date, end: date) -> None:
    """Reject a backwards or absurdly wide window before anything is deleted."""
    if end < start:
        raise ValueError(f"end date {end} is before start date {start}")
    span = (end - start).days + 1
    if span > 3650:
        raise ValueError(
            f"refusing a {span}-day window ({start} → {end}); the maximum is 3650 days"
        )


def run_reset(
    query_fn,
    pool,
    industry: str,
    backfill_days: int,
    mode: str = "backfill",
) -> Dict[str, object]:
    """
    Perform the wipe and re-arm the generator. Returns a report dict.

    `query_fn(sql, params, industry)` is main.py's helper and `pool` is main.py's
    `pool_for(industry)`. Both are passed in rather than imported so this module stays
    testable without a database and without importing the whole API — the tests pass
    stubs. The deletes themselves run through `pool`'s cursor because they must all be in
    one transaction, which the read helper does not give us.

    Order of operations:

    1. read the generator state and refuse to run while a backfill is in flight — that
       backfill holds uncommitted work for the day it is on, and a reset under it would
       strand it;
    2. stop the generator, so nothing inserts into the tables being emptied;
    3. empty every generated table that exists, in child-first order, in ONE transaction;
    4. re-arm the state row for the requested mode and window;
    5. drop the table-probe cache, since the data dir just changed.

    Steps 2-4 are a single transaction, so a failure anywhere leaves the generator running
    as it was and the data intact, rather than stopping it and leaving the database
    untouched but silently frozen.
    """
    start, end = default_backfill_range(backfill_days)
    validate_range(start, end)

    state = query_fn(
        "SELECT mode, is_running, is_paused, backfill_start_date, backfill_end_date, "
        "backfill_current_date FROM control.generator_state WHERE state_id = 1",
        None, industry,
    )
    if not state:
        raise RuntimeError("generator state is not initialised — cannot reset")
    state = state[0]
    if state["mode"] == "backfill":
        raise RuntimeError(
            "a backfill is in flight "
            f"({state['backfill_start_date']} → {state['backfill_end_date']}, at "
            f"{state['backfill_current_date']}); stop it first with "
            f"POST /{industry}/generator/stop, or wait for it to finish"
        )

    # Probe BEFORE stopping, so a bad request costs nothing.
    present = present_tables(query_fn, industry)
    targets, missing = plan_reset(industry, present)
    if not targets:
        raise RuntimeError(
            f"no generated tables found for industry '{industry}' — is this the right "
            f"database, and has schema.sql been applied?"
        )

    conn = pool.getconn()
    cleared: Dict[str, int] = {}
    try:
        with conn.cursor() as cur:
            # 2. Stop the generator in the SAME transaction as the deletes: if a delete
            #    fails the rollback leaves the generator running as it was, rather than
            #    stopping it and leaving the database untouched but silently frozen.
            cur.execute("""
                UPDATE control.generator_state
                   SET is_running = FALSE, is_paused = FALSE, updated_at = NOW()
                 WHERE state_id = 1
            """)

            # 3. Child-first, so no delete trips a foreign key.
            for table in targets:
                cur.execute(f"DELETE FROM {table}")     # noqa: S608 - identifiers come from the
                cleared[table] = cur.rowcount           # constant list above, not user input

            # 4. Re-arm for the requested window.
            if mode == "backfill":
                cur.execute("""
                    UPDATE control.generator_state
                       SET is_running = TRUE, is_paused = FALSE, mode = 'backfill',
                           backfill_start_date = %s, backfill_end_date = %s,
                           backfill_current_date = %s,
                           started_at = NOW(), updated_at = NOW()
                     WHERE state_id = 1
                """, (start, end, start))
            else:
                cur.execute("""
                    UPDATE control.generator_state
                       SET is_running = TRUE, is_paused = FALSE, mode = 'realtime',
                           backfill_start_date = NULL, backfill_end_date = NULL,
                           backfill_current_date = NULL,
                           started_at = NOW(), updated_at = NOW()
                     WHERE state_id = 1
                """)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)

    # 5. The data dir just changed; re-probe on the next request.
    forget_table_cache(industry)

    log_lines = [f"{industry} reset: {sum(cleared.values())} rows cleared from "
                 f"{len(cleared)} tables"]
    for table in targets:
        log_lines.append(f"  {table}: {cleared[table]}")
    return {
        "industry": industry,
        "confirm": CONFIRM_TOKEN,
        "mode": mode,
        "backfill_days": backfill_days,
        "backfill_start": str(start),
        "backfill_end": str(end),
        "tables_cleared": cleared,
        "rows_cleared": sum(cleared.values()),
        "tables_skipped_absent": missing,
        "log": "\n".join(log_lines),
    }