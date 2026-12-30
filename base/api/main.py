"""
Verisim Data Generator API — multi-industry FastAPI service.

Industries are determined by INDUSTRY_DBS env var (JSON dict) or individual
GAS_STATION_DB / GROCERY_DB env vars.  Each industry maps to a separate
database on the same postgres host.

Route pattern: /{industry}/...
  Shared endpoints (all industries): status, generator/*, hr/*, pos/*, inventory/*, stats/*
  Gas-station only: fuel/*
  Grocery only: pos/departments, pos/coupons, pos/combo-deals, timeclock/*, ordering/*, fulfillment/*, transport/*
"""
import json
import logging
import os
import uuid
import yaml
from contextlib import asynccontextmanager
from datetime import datetime, date, timedelta
from typing import Optional, List, Any, Dict

import psycopg2
import psycopg2.pool
import psycopg2.extras
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel

# Sibling modules in the same directory. Imported as modules, not by symbol, so a
# build-time route strip that renames a route cannot leave a dangling name behind — and
# because the build copies only this one file into /app/api (see grocery/standalone/
# Dockerfile), the sibling modules must be vendored next to it. See the Dockerfiles.
import csv_export as csv_export_module
import generator_reset as generator_reset_module

log = logging.getLogger("api")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s — %(message)s")

# ---------------------------------------------------------------------------
# Read grocery transport cost_per_mile from config (used in route_cost computation)
# ---------------------------------------------------------------------------
_GROCERY_CONFIG_PATH = os.environ.get("GROCERY_CONFIG_PATH", "/config/config.yaml")
try:
    with open(_GROCERY_CONFIG_PATH) as _gf:
        _GROCERY_CFG = yaml.safe_load(_gf) or {}
    GROCERY_COST_PER_MILE = float(_GROCERY_CFG.get("transport", {}).get("cost_per_mile", 1.85))
except FileNotFoundError:
    GROCERY_COST_PER_MILE = 1.85

# ---------------------------------------------------------------------------
# Industry → DB name mapping
# ---------------------------------------------------------------------------

def _load_industry_dbs() -> Dict[str, str]:
    raw = os.environ.get("INDUSTRY_DBS")
    if raw:
        return json.loads(raw)
    dbs: Dict[str, str] = {}
    if os.environ.get("GAS_STATION_DB"):
        dbs["gas-station"] = os.environ["GAS_STATION_DB"]
    if os.environ.get("GROCERY_DB"):
        dbs["grocery"] = os.environ["GROCERY_DB"]
    if os.environ.get("SUPPORT_DB"):
        dbs["support"] = os.environ["SUPPORT_DB"]
    # Fallback: single-DB legacy mode (POSTGRES_DB)
    if not dbs and os.environ.get("POSTGRES_DB"):
        dbs["gas-station"] = os.environ["POSTGRES_DB"]
    return dbs


INDUSTRY_DBS: Dict[str, str] = {}  # populated at startup

# ---------------------------------------------------------------------------
# Connection pool management
# ---------------------------------------------------------------------------

_pools: Dict[str, psycopg2.pool.SimpleConnectionPool] = {}


def _make_pool(dbname: str) -> psycopg2.pool.SimpleConnectionPool:
    return psycopg2.pool.SimpleConnectionPool(
        minconn=1,
        maxconn=10,
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ.get("POSTGRES_PORT", 5432)),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=dbname,
    )


def pool_for(industry: str) -> psycopg2.pool.SimpleConnectionPool:
    if industry not in INDUSTRY_DBS:
        raise HTTPException(404, f"Unknown industry '{industry}'. Available: {list(INDUSTRY_DBS)}")
    if industry not in _pools:
        _pools[industry] = _make_pool(INDUSTRY_DBS[industry])
    return _pools[industry]


def query(sql: str, params, industry: str) -> List[Dict]:
    pool = pool_for(industry)
    conn = pool.getconn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]
    finally:
        pool.putconn(conn)


# Cache of the pos.products column probe, keyed by industry. Populated on
# first use; the schema of a data dir does not change under a running API
# process, so one lookup per process is enough.
_PRODUCTS_ELASTICITY_COLUMNS: Dict[str, bool] = {}


def _products_has_elasticity_columns(industry: str) -> bool:
    """True when `pos.products` carries the t_08deeddf elasticity columns.

    Guards the products route against a data dir generated before those
    columns existed: a `schema.sql` change only reaches a fresh bootstrap, so
    a slot on an older image would 500 on a bare `p.reference_price` — and
    that route backs the data-lab `raw_pos.products` ingest.
    """
    cached = _PRODUCTS_ELASTICITY_COLUMNS.get(industry)
    if cached is not None:
        return cached
    try:
        rows = query("""
            SELECT column_name FROM information_schema.columns
            WHERE table_schema = 'pos' AND table_name = 'products'
              AND column_name IN ('reference_price', 'price_elasticity')
        """, [], industry)
        found = {r['column_name'] for r in rows}
        present = {'reference_price', 'price_elasticity'} <= found
    except Exception:
        # A probe that cannot answer must not take the route down with it.
        present = False
    _PRODUCTS_ELASTICITY_COLUMNS[industry] = present
    return present


# Cache of the inv.stockout_events / inv.sku_demand_daily presence probe, keyed
# by industry. Same reason as the elasticity probe above: a `schema.sql` change
# only reaches a fresh bootstrap, so a slot on an older image (or a data dir
# generated before t_959cd040) has neither table and the lost-sales routes must
# degrade to an empty result instead of 500ing.
_STOCKOUT_TABLES_PRESENT: Dict[str, bool] = {}


def _has_stockout_tables(industry: str) -> bool:
    """True when this data dir carries the t_959cd040 inventory tables."""
    cached = _STOCKOUT_TABLES_PRESENT.get(industry)
    if cached is not None:
        return cached
    try:
        rows = query("""
            SELECT table_name FROM information_schema.tables
            WHERE table_schema = 'inv'
              AND table_name IN ('stockout_events', 'sku_demand_daily')
        """, [], industry)
        found = {r['table_name'] for r in rows}
        present = {'stockout_events', 'sku_demand_daily'} <= found
    except Exception:
        present = False
    _STOCKOUT_TABLES_PRESENT[industry] = present
    return present


# Cache of the pos.customers dimension's presence probe, keyed by industry.
#
# Deliberately declared HERE, beside the stockout probe, and not in the
# grocery-only Customers section: the SHARED `/{industry}/pos/loyalty-members`
# route calls it to decide whether `customer_id` is in the projection, and
# `gas-station/standalone/strip_grocery.py` deletes every "Grocery only" /
# "Grocery —" section from the API at build time. A helper parked in one of
# those sections would leave the shared route calling a name that no longer
# exists in the gas-station image — a NameError on the first loyalty-members
# request, which is exactly the class of bug the strip script is meant to
# prevent.
_CUSTOMER_TABLE_PRESENT: Dict[str, bool] = {}


def _has_customers_table(industry: str) -> bool:
    """True when this data dir carries the `pos.customers` dimension.

    Same reasoning as `_has_stockout_tables` / `_products_has_elasticity_columns`:
    a `schema.sql` change only reaches a fresh bootstrap, so a slot on an image
    older than the customer dimension has neither `pos.customers` nor
    `loyalty_members.customer_id`. Those routes degrade to an empty result
    rather than 500, which is what keeps a rolling deploy serving the other
    tables while one slot is still on the old image.
    """
    cached = _CUSTOMER_TABLE_PRESENT.get(industry)
    if cached is not None:
        return cached
    try:
        rows = query("""
            SELECT table_name FROM information_schema.tables
            WHERE table_schema = 'pos' AND table_name = 'customers'
        """, [], industry)
        columns = query("""
            SELECT column_name FROM information_schema.columns
            WHERE table_schema = 'pos' AND table_name = 'loyalty_members'
              AND column_name = 'customer_id'
        """, [], industry)
        present = ({r['table_name'] for r in rows} >= {'customers'}
                   and bool(columns))
    except Exception:
        present = False
    _CUSTOMER_TABLE_PRESENT[industry] = present
    return present


# Cache of the t_57b1a1ab vendor-table probe, keyed by industry. Same reason as
# the two probes above: a `schema.sql` change only reaches a fresh bootstrap, so
# a slot on an older image has none of these tables and the vendor routes must
# degrade to an empty result instead of 500ing (which would take the whole
# inventory section down for data-lab).
_VENDOR_TABLES: Dict[str, bool] = {}

VENDOR_TABLES = (
    'suppliers', 'supplier_delivery_schedules', 'short_ship_events',
    'supplier_credit_memos', 'dsd_deliveries', 'dsd_delivery_items',
)


def _has_vendor_tables(industry: str) -> bool:
    """True when this data dir carries the t_57b1a1ab vendor tables."""
    cached = _VENDOR_TABLES.get(industry)
    if cached is not None:
        return cached
    try:
        rows = query("""
            SELECT table_name FROM information_schema.tables
            WHERE table_schema = 'inv' AND table_name = ANY(%s)
        """, [list(VENDOR_TABLES)], industry)
        found = {r['table_name'] for r in rows}
        present = set(VENDOR_TABLES) <= found
    except Exception:
        present = False
    _VENDOR_TABLES[industry] = present
    return present


# Cache of the per-COLUMN presence probe, keyed by (industry, schema, table,
# column). Same reason as the probes above, one level finer: the schemas
# disagree about columns as well as about tables, and `base/api/main.py` runs
# ONE SQL string per path for every industry (t_04e1e8be).
_COLUMN_PRESENT: Dict[tuple, bool] = {}


def _has_column(industry: str, schema: str, table: str, column: str) -> bool:
    """True when this data dir's `<schema>.<table>` carries `<column>`.

    A shared `/{industry}/...` route serves every industry from a single SQL
    string, so naming a column only SOME industries' `schema.sql` declares is a
    parse-time `42703` — HTTP 500 — on the rest, for every page, not just the
    pages whose rows would have used it. That was measured on a data dir built
    from `gas-station/generator/schema.sql`: `inv.receipts` there has no
    `load_id` and `inv.products` has no `supplier_id`, while
    `grocery/generator/schema.sql` declares both (kanban t_04e1e8be).

    So do not justify a column in a shared projection by symmetry with a
    neighbouring route. Probe it, and when it is absent omit the key — an
    always-NULL column is not the same payload as a column the schema cannot
    have, and data-lab builds `raw_*` tables from the payload's keys. The
    probe is cached per process: the schema of a data dir does not change
    under a running API, so this is one `information_schema` lookup per
    industry per column, not one per page.

    `tools/check_api_schema_agreement.py` fails the build when a shared route
    projects a column without a guard like this one around it.
    """
    key = (industry, schema, table, column)
    cached = _COLUMN_PRESENT.get(key)
    if cached is not None:
        return cached
    try:
        rows = query("""
            SELECT column_name FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s AND column_name = %s
        """, [schema, table, column], industry)
        present = bool(rows)
    except Exception:
        # A probe that cannot answer must not take the route down with it: the
        # guarded key is the optional one, so omitting it is the safe answer.
        present = False
    _COLUMN_PRESENT[key] = present
    return present


def query_write(sql: str, params, industry: str) -> List[Dict]:
    """Execute a write statement with RETURNING and commit."""
    pool = pool_for(industry)
    conn = pool.getconn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params)
            rows = [dict(r) for r in cur.fetchall()]
        conn.commit()
        return rows
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)


def execute(sql: str, params, industry: str) -> int:
    pool = pool_for(industry)
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rowcount = cur.rowcount
        conn.commit()
        return rowcount
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)


# ---------------------------------------------------------------------------
# App lifecycle
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    global INDUSTRY_DBS
    INDUSTRY_DBS = _load_industry_dbs()
    log.info("Industries configured: %s", list(INDUSTRY_DBS))
    for industry in INDUSTRY_DBS:
        pool_for(industry)
        log.info("Pool ready for '%s' → db '%s'", industry, INDUSTRY_DBS[industry])
    yield
    for pool in _pools.values():
        pool.closeall()


app = FastAPI(
    title="Verisim Data Generator API",
    description="Multi-industry mock data platform — Gas Station, Grocery, and more",
    version="2.0.0",
    lifespan=lifespan,
)

# `?format=csv` on any data route. Installed as middleware rather than as a parameter on
# ~40 route signatures: it sees the response envelope instead of the route body, so it does
# not collide with route-path work and it covers routes added later for free. See
# base/api/csv_export.py for the contract (pagination moves into X-Total/X-Limit/X-Offset).
csv_export_module.register_csv_export(app)


# ---------------------------------------------------------------------------
# Pydantic models
# ---------------------------------------------------------------------------

class GeneratorStartRequest(BaseModel):
    mode: str = "realtime"
    backfill_start: Optional[date] = None
    backfill_end: Optional[date] = None
    # force=True: delete all existing data in the requested date range before
    # backfilling, so every day is regenerated from scratch (no skipping).
    # Use this when you want to replace existing data rather than fill gaps.
    force: bool = False


class GeneratorConfigPatch(BaseModel):
    volume_multiplier: Optional[float] = None
    active_scenario: Optional[str] = None
    tick_interval_seconds: Optional[int] = None


class ScenarioActivateRequest(BaseModel):
    scenario_name: str


class ScenarioScheduleRequest(BaseModel):
    scenario_name: str
    start_date: date
    end_date: date
    label: Optional[str] = None


class CouponCreate(BaseModel):
    code: str
    description: str
    coupon_type: str
    discount_value: float
    min_purchase: Optional[float] = None
    department_id: Optional[str] = None
    product_id: Optional[str] = None
    max_uses: Optional[int] = None
    valid_from: date = None
    valid_until: date = None
    is_active: bool = True


class CouponPatch(BaseModel):
    description: Optional[str] = None
    discount_value: Optional[float] = None
    min_purchase: Optional[float] = None
    valid_from: Optional[date] = None
    valid_until: Optional[date] = None
    is_active: Optional[bool] = None
    max_uses: Optional[int] = None


class WeeklyAdCreate(BaseModel):
    ad_name: str
    start_date: date
    end_date: date


class WeeklyAdPatch(BaseModel):
    ad_name: Optional[str] = None
    start_date: Optional[date] = None
    end_date: Optional[date] = None


class AdItemCreate(BaseModel):
    ad_id: str
    product_id: str
    promoted_price: Optional[float] = None
    discount_pct: Optional[float] = None


# ---------------------------------------------------------------------------
# Platform-level endpoints
# ---------------------------------------------------------------------------

@app.get("/health", tags=["Platform"])
def health():
    statuses = {}
    all_healthy = True
    for industry in INDUSTRY_DBS:
        try:
            pool = pool_for(industry)
            conn = pool.getconn()
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
            pool.putconn(conn)
            statuses[industry] = "healthy"
        except Exception as e:
            statuses[industry] = f"unhealthy: {str(e)}"
            all_healthy = False
    if not all_healthy:
        return JSONResponse({"status": "unhealthy", "details": statuses}, status_code=503)
    return {"status": "healthy", "details": statuses}


@app.get("/industries", tags=["Platform"])
def industries():
    return [{"industry": k, "db": v} for k, v in INDUSTRY_DBS.items()]


# ---------------------------------------------------------------------------
# Shared: status
# ---------------------------------------------------------------------------

@app.get("/{industry}/status", tags=["Status"])
def status(industry: str):
    state = query("SELECT * FROM control.generator_state WHERE state_id = 1", None, industry)
    if not state:
        raise HTTPException(503, "Generator state not initialised")

    # Stats columns differ per industry
    if industry == "grocery":
        today_stats = query("""
            SELECT
                COALESCE(SUM(pos_transactions_generated), 0)   AS pos_today,
                COALESCE(SUM(timeclock_events_generated), 0)   AS timeclock_today,
                COALESCE(SUM(orders_generated), 0)             AS orders_today,
                COUNT(*) AS ticks_today
            FROM control.generation_stats
            WHERE recorded_at >= CURRENT_DATE
        """, None, industry)
    elif industry == "support":
        today_stats = query("""
            SELECT
                COALESCE(SUM(tickets_generated), 0)         AS tickets_today,
                COALESCE(SUM(calls_generated), 0)           AS calls_today,
                COALESCE(SUM(chat_sessions_generated), 0)   AS chats_today,
                COALESCE(SUM(surveys_generated), 0)         AS surveys_today,
                COUNT(*) AS ticks_today
            FROM control.generation_stats
            WHERE recorded_at >= CURRENT_DATE
        """, None, industry)
    else:
        today_stats = query("""
            SELECT
                COALESCE(SUM(pos_transactions_generated), 0)  AS pos_today,
                COALESCE(SUM(fuel_transactions_generated), 0) AS fuel_today,
                COUNT(*) AS ticks_today
            FROM control.generation_stats
            WHERE recorded_at >= CURRENT_DATE
        """, None, industry)

    return {"state": state[0], "today": today_stats[0]}


# ---------------------------------------------------------------------------
# Shared: generator control
# ---------------------------------------------------------------------------

VALID_SCENARIOS = {
    # The reachability contract for every scenario route: POST
    # /{industry}/generator/scenarios and .../scenario-schedules validate against
    # this mapping for every industry, and PATCH /{industry}/generator/config
    # validates against it wherever the patch is accepted at all — i.e. only for
    # the industries in STATE_COLUMN_SCENARIO_INDUSTRIES below.
    #
    # It must name every scenario the industry's engine special-cases — plus the
    # two the engine applies OUTSIDE its per-name switch (`normal`, the no-op
    # baseline, and `rush_hour`, which stacks automatically from the simulated
    # hour but can still be pinned or scheduled). Drift in either direction is
    # silent: a name the engine honours here missing is a 400 on a lever the
    # README advertises (redemption_rush and the five cross-domain scenarios,
    # t_ec2f1107), and a name accepted with no engine branch is a 200 that
    # changes nothing while the UI reports it as active.
    # `grocery/generator/tests/test_scenario_api_parity.py` parses both sides
    # and fails on either drift — add a scenario to the engine and to this set
    # in the same commit.
    "gas-station": {"normal", "rush_hour", "weekend", "promotion", "fuel_spike"},
    "grocery":     {"normal", "rush_hour", "weekend", "promotion", "holiday_week",
                    "double_coupons", "inflation_pressure", "severe_weather",
                    "supplier_disruption", "regional_peak", "deep_discount",
                    "redemption_rush"},
    "support":     {"normal", "rush_hour", "weekend", "service_outage", "weather_outage",
                    "product_launch", "marketing_blast", "holiday_week"},
}


# Which industries treat `control.generator_state.active_scenario` as an INPUT?
#
# gas-station's `run_tick` passes `state['active_scenario']` straight into
# `get_scenario_context` and writes the tag it gets back into the same row, so for
# gas-station the column is the lever and `PATCH .../generator/config` is live.
#
# grocery and support are the other shape: their `run_tick` derives the tag from
# `control.active_scenarios` + `control.scenario_schedules`
# (`scenario_engine.get_active_scenario_names`), and only then UPDATEs
# `active_scenario` with the merged tag "for API display". For those two the column
# is a REPORT of the last tick, not a lever — a PATCH that wrote it answered 200,
# showed the new name in `/status` for up to one tick, and was overwritten by the
# next tick while no regime ever ran. Measured on grocery 2026-11-16: PATCH
# `{"active_scenario":"weekend"}` → 200, column `weekend`, 30 s later `rush_hour`,
# `control.active_scenarios` 0 rows throughout (t_5f448f49).
#
# So the PATCH REFUSES the field for every industry not listed here, naming the
# routes that do work (`POST .../generator/scenarios` to arm, DELETE to disarm,
# `POST .../scenario-schedules` for a dated window) — the same routes the Streamlit
# Scenarios tab already uses for these industries (`base/ui/app.py`, `_scenarios`).
# Refusing beats teaching the PATCH to write the table: replacing
# `control.active_scenarios` would still not make the requested regime the only
# active one (a `scenario_schedules` row covering today keeps contributing names),
# so the lever would remain a half-truth, and it would add a second writer to a
# table the scenario routes already own.
#
# Keep this set honest, and keep it in step with the engines: an industry belongs
# here only while its `run_tick` reads the column as an input.
# `grocery/generator/tests/test_scenario_api_parity.py` derives the expected set
# from the engine sources (the engines that call `get_active_scenario_names` are
# the table-driven ones) and fails on drift.
STATE_COLUMN_SCENARIO_INDUSTRIES = {"gas-station"}


# ---------------------------------------------------------------------------
# Shared: the backfill window contract (t_6bd8199e)
# ---------------------------------------------------------------------------
# The generator publishes the oldest day it will write into
# `control.generator_contract` (see grocery/generator/contract.py). The API is a
# separate process from the generator, and it is the process that accepts an
# arbitrary `backfill_start`, so it has to honour the same floor: clearing a range
# below the floor and then failing to regenerate it would delete history the
# generator is contractually not allowed to re-create, and reaching past the floor
# would silently undo a retention delete on the source DB.
DEFAULT_BACKFILL_WINDOW_DAYS = 30
_CONTRACT_MIN_RETENTION = "min_source_retention_days"
_CONTRACT_WINDOW = "backfill_window_days"

#: The industries whose generator OWNS a bounded backfill window, and therefore
#: publishes `control.generator_contract`.
#:
#: The route below is shared (`/{industry}/generator/contract`), but the contract
#: is not a platform fact — it is a statement about ONE engine's writer. Only
#: grocery's generator clamps every writer (boot gap scan, `run_backfill`, and the
#: API's own `backfill_start`) to `backfill_window_days`
#: (`grocery/generator/contract.py`). gas-station and support generate with no
#: floor at all — `support/generator/config.py` refuses to even accept the knob,
#: because a configured key with no reader is the "configured and silently
#: ignored" failure that file exists to prevent — so they could not honour a
#: contract row if one existed.
#:
#: Before t_2a7996b5 the route answered `published: false` with "the generator has
#: not published the contract yet" for EVERY industry, which on support is a
#: pending write that never arrives: a reader could not tell "still seeding" from
#: "this industry has no contract, by design" (data-lab's `docs/RETENTION.md` had
#: already read it the second way — support and gas-station answer `published:
#: false` because they do not implement it).
#:
#: An industry belongs here only while its engine publishes the table, and that is
#: checked rather than asserted: `support/generator/tests/test_contract_route_scoping.py`
#: derives this set from the shipped sources and fails on drift in either direction.
CONTRACT_PUBLISHING_INDUSTRIES = frozenset({"grocery"})


def _backfill_contract(industry: str) -> Dict[str, str]:
    """The published contract for `industry`, or {} when it has none.

    Only meaningful for a member of `CONTRACT_PUBLISHING_INDUSTRIES`; callers
    check membership first. A missing table is also the normal state on an
    install that predates the contract, so it is not an error: the caller falls
    back to the default window. The pool slot is rolled back on failure because a
    failed statement leaves the connection aborted for the next caller that gets it.
    """
    pool = pool_for(industry)
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT contract_key, contract_value FROM control.generator_contract")
            return {row[0]: row[1] for row in cur.fetchall()}
    except Exception:
        conn.rollback()
        return {}
    finally:
        pool.putconn(conn)


def _backfill_floor(industry: str, today: date) -> Optional[date]:
    """The oldest day this generator may write, or None when unbounded.

    Gated on the same set as the route: a floor is real only where the WRITER
    enforces it. For gas-station and support the answer is None — their engines
    have no floor — and that must stay None even if a `control.generator_contract`
    row is somehow present in their data dir (a leftover from an image that once
    wrote it; `grocery/generator/docs/retention_contract.md` documents that a
    control table can outlive its writer): clamping a support `backfill_start` to
    a grocery-shaped row would refuse a range the support engine would honour,
    so "no contract" is answered by the registry, not by the table.
    """
    if industry not in CONTRACT_PUBLISHING_INDUSTRIES:
        return None
    contract = _backfill_contract(industry)
    if not contract:
        return None
    try:
        window = int(contract.get(_CONTRACT_WINDOW, DEFAULT_BACKFILL_WINDOW_DAYS))
    except ValueError:
        window = DEFAULT_BACKFILL_WINDOW_DAYS
    if window < 1:
        window = DEFAULT_BACKFILL_WINDOW_DAYS
    return today - timedelta(days=window)


def _clear_support_range(start_ts, end_ts) -> None:
    """Force-backfill clear for the support industry (children before parents)."""
    pool = pool_for("support")
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            # Chat messages → sessions
            cur.execute(
                "DELETE FROM chat.messages WHERE session_id IN ("
                "  SELECT session_id FROM chat.sessions"
                "  WHERE started_dt BETWEEN %s AND %s)", (start_ts, end_ts))
            cur.execute(
                "DELETE FROM chat.sessions WHERE started_dt BETWEEN %s AND %s",
                (start_ts, end_ts))
            # Voice calls
            cur.execute(
                "DELETE FROM voice.calls WHERE offered_dt BETWEEN %s AND %s",
                (start_ts, end_ts))
            # Surveys attached to cleared interactions (interaction_id has no FK)
            cur.execute("""
                DELETE FROM survey.surveys s
                WHERE s.sent_dt BETWEEN %s - interval '3 days' AND %s + interval '3 days'
                  AND NOT EXISTS (
                      SELECT 1 FROM voice.calls v WHERE v.call_id = s.interaction_id)
                  AND NOT EXISTS (
                      SELECT 1 FROM chat.sessions c WHERE c.session_id = s.interaction_id)
                  AND NOT EXISTS (
                      SELECT 1 FROM support.tickets t WHERE t.ticket_id = s.interaction_id)
            """, (start_ts, end_ts))
            # Ticket actions + comments → tickets
            cur.execute(
                "DELETE FROM support.ticket_actions WHERE ticket_id IN ("
                "  SELECT ticket_id FROM support.tickets"
                "  WHERE created_dt BETWEEN %s AND %s)", (start_ts, end_ts))
            cur.execute(
                "DELETE FROM support.ticket_comments WHERE ticket_id IN ("
                "  SELECT ticket_id FROM support.tickets"
                "  WHERE created_dt BETWEEN %s AND %s)", (start_ts, end_ts))
            cur.execute(
                "DELETE FROM support.tickets WHERE created_dt BETWEEN %s AND %s",
                (start_ts, end_ts))
            # Generation stats for the window
            cur.execute(
                "DELETE FROM control.generation_stats "
                "WHERE simulation_dt BETWEEN %s AND %s", (start_ts, end_ts))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)


def _relation_exists(cur, relation: str) -> bool:
    """True when this data dir carries `relation`.

    The clear is one shared routine across industries that do NOT share a
    schema: grocery has `online`/`ordering`/`fulfillment`/`transport` plus the
    vendor layer, while a gas-station data dir has none of them. A `DELETE`
    aimed at a missing relation is a parse-time `UndefinedTable`, so a forced
    backfill on gas-station raised before it deleted anything. `to_regclass`
    answers without raising, and the answer cannot change under one call.
    """
    cur.execute("SELECT to_regclass(%s)", (relation,))
    return cur.fetchone()[0] is not None


def _clear_date_range(industry: str, start: date, end: date) -> None:
    """
    Delete all generated (time-series) data for the given date range so the
    generator can backfill it fresh.  Reference/seed data (products, employees,
    locations, etc.) is never touched.

    WHAT DECIDES WHETHER A ROW GOES (t_ddd474f6). Two rules, in this order:

    1. Children before parents, for EVERY relation the window clears. The
       vendor layer added `inv.short_ship_events` -> `fulfillment.items` /
       `fulfillment.orders` and `inv.supplier_credit_memos` ->
       `inv.short_ship_events`, and `inv.stockout_events` names both
       `pos.transactions` and `online.orders`; none of them was in this
       routine's list. On a current data dir those FKs are real and VALIDATED,
       so a forced backfill over a window holding one short-shipped line (or
       one stockout, or one return) died inside the transaction with
       `ForeignKeyViolation` and rolled the whole clear back — the endpoint
       answers HTTP 500 and clears nothing (measured on a seeded scratch data
       dir, t_ddd474f6). The list below is the full dependent closure, and
       `grocery/api/tests/test_clear_range_order.py` checks it against
       `schema.sql` so a new relation with an FK into this set cannot be
       forgotten again.
    2. A dependent goes with its parent EVEN WHEN ITS OWN DATE IS OUTSIDE THE
       WINDOW. A load created at 23:00 delivers the next morning; the receipt,
       the short-ship event and the credit memo hang off that load and its
       fulfillment. The window regenerates the parent, so a row naming it
       cannot survive: keeping it either blocks the delete (rule 1) or leaves
       it naming an id that no longer exists. Same shape for `pos.returns` (a
       return can refund a sale weeks later) and `inv.stockout_events`. The
       replayed window re-creates these rows as it re-creates their parents; a
       dependent on the far side of the boundary comes back when its own day is
       generated.
    3. EVERY WINDOW NAMES A BUSINESS CLOCK — the instant the row is ABOUT,
       never the instant it was INSERTED (t_b59a6a6a). `transport.loads` and
       `ordering.store_orders` were both windowed on `created_at`, which their
       writers never set: it took the DDL's `DEFAULT NOW()`, i.e. the wall
       clock of whatever backfill inserted them. A row written by a backfill is
       then never inside its own business window, so the clear leaves it
       behind. For `transport.loads` that was not quiet: the load's
       `transport.load_items` survived while `fulfillment.orders` (whose
       `created_at` its writer DOES set, to `approved_dt`) was deleted by the
       window, so the NEXT forced backfill of the same day raised
       `load_items_fulfillment_id_fkey` and rolled the whole clear back —
       measured on a 3-day seed: clear 2026-11-14, replay it, clear it again →
       HTTP 500, nothing cleared. Rule 2 does not cover that one: the child
       (`load_items`) is inside the window and its parent (`fulfillment`) is
       inside it too; it was the PARENT's window that was wrong.
       `grocery/api/tests/test_clear_range_order.py` now audits every window
       column against `schema.sql`'s `DEFAULT NOW()` columns.

    Relations this industry's data dir does not have are skipped, never guessed
    (`_relation_exists`).
    """
    from datetime import datetime as _dt
    start_ts = _dt(start.year, start.month, start.day, 0, 0, 0)
    end_ts   = _dt(end.year,   end.month,   end.day,   23, 59, 59)

    if industry == "support":
        _clear_support_range(start_ts, end_ts)
        log.info("Cleared support data for %s → %s", start, end)
        return

    params = {"s": start_ts, "e": end_ts, "sd": start, "ed": end}

    # The windows every reference-qualified delete joins against. Kept as SQL,
    # not as a materialised id list: the tables are large (375k fulfillment
    # items on test/107) and the clear is one transaction.
    #
    # Each of these names the relation's BUSINESS clock (rule 3):
    #   fulfillment.orders.created_at  — writer passes `approved_dt`
    #   transport.loads.departed_at    — the sim instant the truck left
    #   ordering.store_orders.order_dt — the sim instant the store raised it
    # NOT `transport.loads.created_at` / `ordering.store_orders.created_at`:
    # neither writer sets those, so they are the insert wall clock.
    store_order_window = ("SELECT order_id FROM ordering.store_orders"
                          " WHERE order_dt BETWEEN %(s)s AND %(e)s")
    # The store-order branch is the closure (rule 2): an order raised on day D
    # can be picked on D+1, and deleting the order under a surviving
    # fulfillment is an FK violation — so the fulfillment goes with its order.
    # It is also the only handle on a data dir written before the fulfillment
    # writer passed `approved_dt` as `created_at` (there `created_at` is the
    # insert clock and matches no window).
    fulfillment_window = ("SELECT fulfillment_id FROM fulfillment.orders"
                          " WHERE created_at BETWEEN %(s)s AND %(e)s"
                          "    OR store_order_id IN (" + store_order_window + ")")
    item_window = ("SELECT item_id FROM fulfillment.items"
                   " WHERE fulfillment_id IN (" + fulfillment_window + ")")
    load_window = ("SELECT load_id FROM transport.loads"
                   " WHERE departed_at BETWEEN %(s)s AND %(e)s")
    txn_window = ("SELECT transaction_id FROM pos.transactions"
                  " WHERE transaction_dt BETWEEN %(s)s AND %(e)s")
    order_window = ("SELECT order_id FROM online.orders"
                    " WHERE placed_dt BETWEEN %(s)s AND %(e)s")
    return_window = ("SELECT return_id FROM pos.returns"
                     " WHERE return_dt BETWEEN %(s)s AND %(e)s"
                     "    OR transaction_id IN (" + txn_window + ")")

    pool = pool_for(industry)
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            # A receipt on the far side of the boundary still has to go with
            # the load it was booked against; on a data dir with no `transport`
            # schema (gas-station) the date test is all there is.
            #
            # `doomed_load` is the set of loads this clear removes, and it can
            # only be computed because `transport.load_items` is deleted FIRST
            # (below): a load goes when it departed inside the window, or when
            # every line it carried named a parent the window regenerates —
            # a truck that left at 00:05 carrying an order approved at 23:50
            # the day before is out of the window and still has to go, or it
            # sits on the books empty (rule 2). Its receipt goes with it, or
            # `inv.receipts.load_id` blocks the load's delete.
            has_loads = _relation_exists(cur, "transport.loads")
            has_load_items = _relation_exists(cur, "transport.load_items")
            if has_loads and has_load_items:
                empty_load = ("SELECT l.load_id FROM transport.loads l"
                              " WHERE NOT EXISTS (SELECT 1 FROM transport.load_items li"
                              "                    WHERE li.load_id = l.load_id)")
                doomed_load = ("SELECT l.load_id FROM transport.loads l"
                               " WHERE l.departed_at BETWEEN %(s)s AND %(e)s"
                               "    OR l.load_id IN (" + empty_load + ")")
                receipt_window = ("SELECT receipt_id FROM inv.receipts"
                                  " WHERE received_dt BETWEEN %(s)s AND %(e)s"
                                  "    OR load_id IN (" + doomed_load + ")")
                receipt_requires = ("transport.loads", "transport.load_items")
                load_delete = "DELETE FROM transport.loads WHERE load_id IN (" + doomed_load + ")"
            elif has_loads:
                receipt_window = ("SELECT receipt_id FROM inv.receipts"
                                  " WHERE received_dt BETWEEN %(s)s AND %(e)s"
                                  "    OR load_id IN (" + load_window + ")")
                receipt_requires = ("transport.loads",)
                load_delete = ("DELETE FROM transport.loads"
                               " WHERE departed_at BETWEEN %(s)s AND %(e)s")
            else:
                receipt_window = ("SELECT receipt_id FROM inv.receipts"
                                  " WHERE received_dt BETWEEN %(s)s AND %(e)s")
                receipt_requires = ()
                # Never executed on this data dir (the relation probe above
                # skips it); it keeps the statement list literal and auditable.
                load_delete = ("DELETE FROM transport.loads"
                               " WHERE departed_at BETWEEN %(s)s AND %(e)s")

            # (relation, relations the statement also names, the statement).
            # ORDER IS THE CONTRACT — see rules 1-3 in the docstring.
            statements = [
                # --- stockouts -------------------------------------------------
                # A child of BOTH parents below, so it goes first.
                ("inv.stockout_events", ("pos.transactions", "online.orders"),
                 "DELETE FROM inv.stockout_events"
                 " WHERE event_dt BETWEEN %(s)s AND %(e)s"
                 "    OR pos_transaction_id IN (" + txn_window + ")"
                 "    OR online_order_id IN (" + order_window + ")"),
                # --- demand ledger ---------------------------------------------
                # The OTHER product of the flush that writes the stockouts, and
                # the one that cannot be left behind: `inventory.flush_sales`
                # ACCUMULATES into `inv.sku_demand_daily` (requested/fulfilled/
                # lost are ADDED to whatever the row already holds, because a
                # live day has many writers — 120 realtime ticks an hour, one
                # backfill tick per simulated hour). That is right while a day
                # is being written once and wrong the moment the day is
                # replayed, and this routine is exactly the replay: it empties
                # `inv.stockout_events` for the window and then regenerates it.
                # Keeping the ledger turned the re-generated day into
                # old + new (t_7e719944): dev/106 after a 30-day window was
                # force-backfilled twice held 308,882.6 lost units against the
                # event feed's 112,041.8 (2.76x; 13,356 store-SKU-days with
                # events < ledger, 0 the other way), while test/107 — written
                # once, never re-written — was exactly 1:1 (279,515.2 on both
                # sides). `mart_lost_sales_safety_stock` publishes lost_units /
                # lost_value / fill_rate from this table, so the inflation is
                # a published number, not a private one.
                #
                # Keyed on its own `demand_date`: the row IS the day, it has no
                # FK child, and its FKs (`hr.locations`, `pos.products`) are
                # reference data this clear never touches — which is also why
                # the closure audit in test_clear_range_order.py cannot derive
                # this entry from the FK graph, and why it names it explicitly.
                ("inv.sku_demand_daily", (),
                 "DELETE FROM inv.sku_demand_daily"
                 " WHERE demand_date BETWEEN %(sd)s AND %(ed)s"),
                # --- online orders: events + items → orders --------------------
                ("online.order_events", (),
                 "DELETE FROM online.order_events"
                 " WHERE order_id IN (" + order_window + ")"),
                ("online.order_items", (),
                 "DELETE FROM online.order_items"
                 " WHERE order_id IN (" + order_window + ")"),
                ("online.orders", (),
                 "DELETE FROM online.orders"
                 " WHERE placed_dt BETWEEN %(s)s AND %(e)s"),
                # --- returns → transactions ------------------------------------
                # A return refunds a sale; if the sale is regenerated the return
                # cannot keep naming its lines, so the whole return goes.
                ("pos.return_items", ("pos.returns", "pos.transactions"),
                 "DELETE FROM pos.return_items"
                 " WHERE return_id IN (" + return_window + ")"),
                ("pos.returns", ("pos.transactions",),
                 "DELETE FROM pos.returns"
                 " WHERE return_id IN (" + return_window + ")"),
                # --- POS: items + loyalty points → transactions ----------------
                ("pos.transaction_items", ("pos.transactions",),
                 "DELETE FROM pos.transaction_items"
                 " WHERE transaction_id IN (" + txn_window + ")"),
                ("pos.loyalty_point_transactions", ("pos.transactions",),
                 "DELETE FROM pos.loyalty_point_transactions"
                 " WHERE transaction_id IN (" + txn_window + ")"),
                ("pos.transactions", (),
                 "DELETE FROM pos.transactions"
                 " WHERE transaction_dt BETWEEN %(s)s AND %(e)s"),
                # --- timeclock -------------------------------------------------
                ("timeclock.events", (),
                 "DELETE FROM timeclock.events"
                 " WHERE event_dt BETWEEN %(s)s AND %(e)s"),
                # --- loads: lines posed BEFORE the receipts --------------------
                # `inv.receipts.load_id` has an FK into `transport.loads`, and
                # the receipt delete below joins the loads this clear empties —
                # which is knowable only after the lines are gone, so the lines
                # go first (t_b59a6a6a). Three ways a line leaves: its load
                # departed inside the window, its fulfillment is being
                # regenerated (rule 2 — a truck that left at 00:05 carrying an
                # order approved at 23:50 the day before), or its store order
                # is being regenerated.
                ("transport.load_items",
                 ("transport.loads", "fulfillment.orders", "ordering.store_orders"),
                 "DELETE FROM transport.load_items"
                 " WHERE load_id IN (" + load_window + ")"
                 "    OR fulfillment_id IN (" + fulfillment_window + ")"
                 "    OR store_order_id IN (" + store_order_window + ")"),
                # --- receipts → loads ------------------------------------------
                ("inv.receipt_items", receipt_requires,
                 "DELETE FROM inv.receipt_items"
                 " WHERE receipt_id IN (" + receipt_window + ")"),
                ("inv.receipts", receipt_requires,
                 "DELETE FROM inv.receipts"
                 " WHERE receipt_id IN (" + receipt_window + ")"),
                ("inv.shrinkage_events", (),
                 "DELETE FROM inv.shrinkage_events"
                 " WHERE recorded_at BETWEEN %(s)s AND %(e)s"),
                # --- DSD deliveries: items → deliveries ------------------------
                ("inv.dsd_delivery_items", ("inv.dsd_deliveries",),
                 "DELETE FROM inv.dsd_delivery_items"
                 " WHERE dsd_delivery_id IN ("
                 "   SELECT dsd_delivery_id FROM inv.dsd_deliveries"
                 "   WHERE delivery_date BETWEEN %(sd)s AND %(ed)s)"),
                ("inv.dsd_deliveries", (),
                 "DELETE FROM inv.dsd_deliveries"
                 " WHERE delivery_date BETWEEN %(sd)s AND %(ed)s"),
                # --- transport: loads (after their lines AND their receipts) --
                ("transport.loads", (), load_delete),
                # --- vendor layer: credit memos → short-ship events ------------
                ("inv.supplier_credit_memos", ("inv.short_ship_events",),
                 "DELETE FROM inv.supplier_credit_memos"
                 " WHERE short_ship_id IN ("
                 "   SELECT short_ship_id FROM inv.short_ship_events"
                 "   WHERE event_dt BETWEEN %(s)s AND %(e)s"
                 "      OR fulfillment_id IN (" + fulfillment_window + ")"
                 "      OR fulfillment_item_id IN (" + item_window + "))"),
                ("inv.short_ship_events",
                 ("fulfillment.orders", "fulfillment.items"),
                 "DELETE FROM inv.short_ship_events"
                 " WHERE event_dt BETWEEN %(s)s AND %(e)s"
                 "    OR fulfillment_id IN (" + fulfillment_window + ")"
                 "    OR fulfillment_item_id IN (" + item_window + ")"),
                # --- fulfillment: items → orders -------------------------------
                ("fulfillment.items", ("fulfillment.orders",),
                 "DELETE FROM fulfillment.items"
                 " WHERE fulfillment_id IN (" + fulfillment_window + ")"),
                ("fulfillment.orders", (),
                 "DELETE FROM fulfillment.orders"
                 " WHERE fulfillment_id IN (" + fulfillment_window + ")"),
                # --- ordering: store_order_items → store_orders ----------------
                # Keyed on `order_dt`, the business clock (rule 3): the writer
                # never sets `created_at`, so a backfilled order was invisible
                # to this clear and a replayed day accumulated a second order
                # per store on top of its own (t_b59a6a6a). The fulfillment
                # that picked the order goes with it — see `fulfillment_window`.
                ("ordering.store_order_items", ("ordering.store_orders",),
                 "DELETE FROM ordering.store_order_items"
                 " WHERE order_id IN ("
                 "   SELECT order_id FROM ordering.store_orders"
                 "   WHERE order_dt BETWEEN %(s)s AND %(e)s)"),
                ("ordering.store_orders", (),
                 "DELETE FROM ordering.store_orders"
                 " WHERE order_dt BETWEEN %(s)s AND %(e)s"),
                # --- HR schedules ----------------------------------------------
                ("hr.schedules", (),
                 "DELETE FROM hr.schedules"
                 " WHERE scheduled_date BETWEEN %(sd)s AND %(ed)s"),
                # --- tick ledger ------------------------------------------------
                # Keyed on `simulation_dt`, like every other delete above, so it
                # covers the rows this backfill is about to re-generate. Without
                # it a forced backfill leaves the OLD ledger rows for a range
                # whose fact tables were just emptied — and now that the backfill
                # writes a row per simulated hour, it would append a second,
                # equally valid set beside them: two ledger rows per hour,
                # differing counts, with nothing to tell a consumer which is the
                # one that describes the data on disk (t_ac80c514).
                ("control.generation_stats", (),
                 "DELETE FROM control.generation_stats"
                 " WHERE simulation_dt BETWEEN %(s)s AND %(e)s"),
            ]

            for relation, requires, sql in statements:
                missing = [rel for rel in (relation,) + tuple(requires)
                           if not _relation_exists(cur, rel)]
                if missing:
                    log.info("Clear: skipped %s — absent on this data dir: %s",
                             relation, ", ".join(missing))
                    continue
                cur.execute(sql, params)
                log.info("Clear: %-34s %d row(s)", relation, cur.rowcount)

        conn.commit()
        log.info("Cleared data for %s → %s in industry '%s'", start, end, industry)
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)


@app.post("/{industry}/generator/start", tags=["Generator Control"])
def generator_start(industry: str, req: GeneratorStartRequest):
    pool_for(industry)  # validate
    if req.mode not in ("realtime", "backfill"):
        raise HTTPException(400, "mode must be 'realtime' or 'backfill'")

    if req.mode == "backfill":
        # Default: a backfill over the generator's own window, ending today.
        floor = _backfill_floor(industry, date.today())
        if not req.backfill_start:
            req.backfill_start = floor or (date.today() - timedelta(days=DEFAULT_BACKFILL_WINDOW_DAYS))
        if not req.backfill_end:
            req.backfill_end = date.today()

        # THE CONTRACT FLOOR (t_6bd8199e). Refusing or clamping here rather than
        # letting the generator clamp later matters for `force`: the clear below
        # deletes rows, and the generator is contractually not allowed to
        # re-create a day below the floor — so a forced range must not include
        # one. Clamped rather than 400: a caller asking for "the last 90 days"
        # gets the 30 it can have, and `control.generator_state` comes back with
        # the range actually applied.
        if floor and req.backfill_start < floor:
            log.warning(
                "%s: backfill_start %s is below the backfill-window floor %s — "
                "clamping. The generator never writes a day older than %s "
                "(t_6bd8199e).",
                industry, req.backfill_start, floor, floor)
            req.backfill_start = floor

        # force=True: clear all existing data in the requested range so every
        # day is regenerated from scratch rather than skipped.
        if req.force:
            _clear_date_range(industry, req.backfill_start, req.backfill_end)

    execute("""
        UPDATE control.generator_state
        SET is_running = TRUE, is_paused = FALSE, mode = %s,
            backfill_start_date = %s, backfill_end_date = %s,
            backfill_current_date = %s, started_at = NOW(), updated_at = NOW()
        WHERE state_id = 1
    """, (req.mode, req.backfill_start, req.backfill_end, req.backfill_start), industry)
    return query("SELECT * FROM control.generator_state WHERE state_id = 1", None, industry)[0]


@app.get("/{industry}/generator/contract", tags=["Generator Control"])
def generator_contract(industry: str):
    """The source-DB retention contract, for the industries that publish one.

    `backfill_window_days` is the oldest day a backfill will create, and
    `min_source_retention_days` (= window + 1) is the smallest delete-by-date
    window that cannot touch a day this generator may still write. Same values as
    `control.generator_contract` in the DB (t_6bd8199e), served here so a caller
    that already speaks HTTP to this API does not need a second credential.

    Two different falsehoods live in this route, so it answers with two flags.
    `publishes_contract` is whether this industry's generator HAS such a contract
    at all (today grocery only — `CONTRACT_PUBLISHING_INDUSTRIES`); `published`
    is whether it has written it yet. So:

    * `published: true` — the running generator published the numbers.
    * `published: false, publishes_contract: true` — a container still seeding.
      The defaults returned are what the generator would start with, not a
      promise.
    * `published: false, publishes_contract: false` — a PERMANENT answer, not a
      pending write: gas-station and support have no bounded backfill window, so
      their generator never publishes a contract and this route is answering
      defaults by design (t_2a7996b5).
    """
    pool_for(industry)
    if industry not in CONTRACT_PUBLISHING_INDUSTRIES:
        window = DEFAULT_BACKFILL_WINDOW_DAYS
        return {
            "industry": industry,
            "published": False,
            "publishes_contract": False,
            "backfill_window_days": window,
            "backfill_floor_date": (date.today() - timedelta(days=window)).isoformat(),
            "min_source_retention_days": window + 1,
            "contract": {},
            "note": (f"{industry}'s generator publishes no retention contract: it "
                     f"has no bounded backfill window, so this route answers the "
                     f"default window ({window} days) by design and no write is "
                     f"pending. Only "
                     f"{', '.join(sorted(CONTRACT_PUBLISHING_INDUSTRIES))} "
                     f"publishes control.generator_contract (t_6bd8199e)."),
        }
    contract = _backfill_contract(industry)
    if not contract:
        window = DEFAULT_BACKFILL_WINDOW_DAYS
        return {
            "industry": industry,
            "published": False,
            "publishes_contract": True,
            "backfill_window_days": window,
            "backfill_floor_date": (date.today() - timedelta(days=window)).isoformat(),
            "min_source_retention_days": window + 1,
            "contract": {},
            "note": ("control.generator_contract is absent or empty — the "
                     "generator has not published the contract yet "
                     "(t_6bd8199e)"),
        }
    try:
        window = int(contract.get(_CONTRACT_WINDOW, DEFAULT_BACKFILL_WINDOW_DAYS))
    except ValueError:
        window = DEFAULT_BACKFILL_WINDOW_DAYS
    try:
        minimum = int(contract[_CONTRACT_MIN_RETENTION])
    except (KeyError, ValueError):
        minimum = window + 1
    return {
        "industry": industry,
        "published": True,
        "publishes_contract": True,
        "backfill_window_days": window,
        "backfill_floor_date": contract.get("backfill_floor_date"),
        "min_source_retention_days": minimum,
        "contract": contract,
    }


@app.post("/{industry}/generator/stop", tags=["Generator Control"])
def generator_stop(industry: str):
    pool_for(industry)
    execute("""
        UPDATE control.generator_state
        SET is_running = FALSE, is_paused = FALSE, mode = 'stopped', updated_at = NOW()
        WHERE state_id = 1
    """, None, industry)
    return query("SELECT * FROM control.generator_state WHERE state_id = 1", None, industry)[0]


@app.post("/{industry}/generator/reset", tags=["Generator Control"])
def generator_reset(
    industry: str,
    confirm: Optional[str] = Query(
        None,
        description=(
            f"Must be exactly '{generator_reset_module.CONFIRM_TOKEN}'. A reset destroys "
            "every generated row, so a bare POST cannot do it."
        ),
    ),
    backfill_days: int = Query(30, ge=1, le=3650),
    mode: str = Query("backfill", pattern="^(backfill|realtime)$"),
):
    """
    Destroy all generated data and have the generator rebuild it — the automation-over-
    manual-work lever this card is about.

    Replaces the destructive data-dir `mv` runbook in AGENTS.md for the case it was
    actually needed for (throw the mock data away and get N days back), and it is callable
    from data-lab's e2e full-cycle, which a shell runbook on the host is not. See
    `base/api/generator_reset.py` for why this clears *data* rather than dropping schemas:
    the generator holds its seeded UUIDs in memory, so dropping the schemas under a live
    generator would make its next tick write dangling foreign keys.

    Generated data goes; reference/seed data stays (locations, employees, products,
    departments, customers, coupons, deals, trucks). Tables this data dir does not have are
    skipped and reported, because a `schema.sql` change only reaches a fresh bootstrap.

    Refuses to run while a backfill is in flight. On success the generator is left running
    in the requested mode with `backfill_days` of history to regenerate.
    """
    pool_for(industry)  # validate the industry before anything else
    if confirm != generator_reset_module.CONFIRM_TOKEN:
        raise HTTPException(
            400,
            "Refusing to reset: this endpoint deletes every generated row. Re-send with "
            f"?confirm={generator_reset_module.CONFIRM_TOKEN} to proceed.",
        )
    try:
        report = generator_reset_module.run_reset(
            query, pool_for(industry), industry,
            backfill_days=backfill_days, mode=mode,
        )
    except (RuntimeError, ValueError) as exc:
        raise HTTPException(409, str(exc))
    log.info("%s", report["log"])
    return report


@app.post("/{industry}/generator/pause", tags=["Generator Control"])
def generator_pause(industry: str):
    pool_for(industry)
    execute("UPDATE control.generator_state SET is_paused = TRUE, updated_at = NOW() WHERE state_id = 1",
            None, industry)
    return query("SELECT * FROM control.generator_state WHERE state_id = 1", None, industry)[0]


@app.post("/{industry}/generator/resume", tags=["Generator Control"])
def generator_resume(industry: str):
    pool_for(industry)
    execute("UPDATE control.generator_state SET is_paused = FALSE, updated_at = NOW() WHERE state_id = 1",
            None, industry)
    return query("SELECT * FROM control.generator_state WHERE state_id = 1", None, industry)[0]


@app.patch("/{industry}/generator/config", tags=["Generator Control"])
def generator_config(industry: str, req: GeneratorConfigPatch):
    """Update the volume multiplier and tick interval, plus the scenario tag where the tick reads it (gas-station); grocery/support arm scenarios via POST .../scenarios.

    `active_scenario` is accepted only for the industries whose tick READS
    `control.generator_state.active_scenario` as its input
    (`STATE_COLUMN_SCENARIO_INDUSTRIES`, i.e. gas-station). grocery and support
    derive the tag from `control.active_scenarios` + `control.scenario_schedules`
    on every tick and overwrite this column with it, so a PATCH there answered 200
    and was gone by the next tick (t_5f448f49). For those industries the route
    answers 400 and names the lever that works: `POST /{industry}/generator/scenarios`
    to arm a regime, `DELETE /{industry}/generator/scenarios/{name}` to disarm it, or
    `POST /{industry}/generator/scenario-schedules` for a dated window.
    """
    pool_for(industry)
    updates, params = [], []
    if req.volume_multiplier is not None:
        if not (0.1 <= req.volume_multiplier <= 10.0):
            raise HTTPException(400, "volume_multiplier must be 0.1–10.0")
        updates.append("volume_multiplier = %s")
        params.append(req.volume_multiplier)
    if req.active_scenario is not None:
        if industry not in STATE_COLUMN_SCENARIO_INDUSTRIES:
            raise HTTPException(400, (
                f"PATCH active_scenario is not supported for '{industry}': its generator "
                f"derives the scenario from control.active_scenarios and "
                f"control.scenario_schedules on every tick and overwrites "
                f"control.generator_state.active_scenario with the merged tag, so a value "
                f"written here would be gone by the next tick and no regime would run. "
                f'Use POST /{industry}/generator/scenarios {{"scenario_name": "<name>"}} to '
                f"arm a scenario, DELETE /{industry}/generator/scenarios/<name> to disarm it, "
                f"or POST /{industry}/generator/scenario-schedules for a dated window."
            ))
        valid = VALID_SCENARIOS.get(industry, set())
        if req.active_scenario not in valid:
            raise HTTPException(400, f"active_scenario must be one of {sorted(valid)}")
        updates.append("active_scenario = %s")
        params.append(req.active_scenario)
    if req.tick_interval_seconds is not None:
        if not (5 <= req.tick_interval_seconds <= 3600):
            raise HTTPException(400, "tick_interval_seconds must be 5–3600")
        updates.append("tick_interval_seconds = %s")
        params.append(req.tick_interval_seconds)
    if not updates:
        raise HTTPException(400, "No fields to update")
    updates.append("updated_at = NOW()")
    params.append(1)
    execute(f"UPDATE control.generator_state SET {', '.join(updates)} WHERE state_id = %s", params, industry)
    return query("SELECT * FROM control.generator_state WHERE state_id = 1", None, industry)[0]


# ---------------------------------------------------------------------------
# Shared: HR
# ---------------------------------------------------------------------------

@app.get("/{industry}/hr/locations", tags=["HR"])
def hr_locations(industry: str):
    pool_for(industry)
    if industry == "support":
        return query("""
            SELECT location_id, name, address, city, state, zip, phone,
                   opened_date, location_type, seat_capacity, timezone, is_active
            FROM hr.locations ORDER BY location_type, name
        """, None, industry)
    if industry == "grocery":
        return query("""
            SELECT location_id, name, address, city, state, zip, phone,
                   opened_date, location_type, store_sqft, num_aisles, is_active
            FROM hr.locations ORDER BY location_type, name
        """, None, industry)
    return query("""
        SELECT location_id, name, address, city, state, zip, phone,
               opened_date, type, is_active
        FROM hr.locations ORDER BY name
    """, None, industry)


@app.get("/{industry}/hr/employees", tags=["HR"])
def hr_employees(
    industry: str,
    location_id: Optional[str] = None,
    department: Optional[str] = None,
    status: Optional[str] = None,
    limit: int = Query(500, le=2000),
    offset: int = 0,
):
    """The employee roster (`hr.employees`), plus support's two extra columns.

    ``skill_groups`` (comma-separated queue codes) and ``aht_factor`` (an
    individual handle-time multiplier) exist ONLY in
    ``support/generator/schema.sql`` — nothing else declares them — and this is a
    SHARED ``/{industry}/...`` route served from one SQL string, so naming them
    unconditionally is a parse-time ``42703`` on grocery and gas-station. They are
    therefore probed per data dir with ``_has_column`` and OMITTED where the schema
    cannot have them, rather than published as a column of NULLs (t_04e1e8be, and
    the reason is the same one t_d2f7dae5 is about: a support scorecard cannot ask
    "was this agent qualified for this queue?" or compare handle time to a
    per-agent target while neither column is projected).
    """
    pool_for(industry)
    filters, params = ["TRUE"], []
    if location_id:
        filters.append("location_id = %s::uuid")
        params.append(location_id)
    if department:
        filters.append("department = %s")
        params.append(department)
    if status:
        filters.append("status = %s")
        params.append(status)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM hr.employees WHERE {where}", params, industry)[0]["n"]
    columns = ["employee_id", "location_id", "first_name", "last_name", "email",
               "hire_date", "termination_date", "department", "job_title",
               "hourly_rate", "status"]
    for optional in ("skill_groups", "aht_factor"):
        if _has_column(industry, "hr", "employees", optional):
            columns.append(optional)
    rows = query(f"""
        SELECT {", ".join(columns)}
        FROM hr.employees WHERE {where}
        ORDER BY last_name, first_name, employee_id LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Shared: POS
# ---------------------------------------------------------------------------

@app.get("/{industry}/pos/transactions", tags=["POS"])
def pos_transactions(
    industry: str,
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    location_id: Optional[str] = None,
    scenario: Optional[str] = None,
    limit: int = Query(1000, le=5000),
    offset: int = 0,
):
    """POS transaction headers, with **two** independent time windows.

    ``start_dt``/``end_dt`` bound the *business* time (``transaction_dt``) — when
    the sale happened.

    ``created_after``/``created_before`` bound the *ingest* time (``created_at``)
    — when the row was written. Use them for an incremental load:
    ``transaction_dt`` is backdated by the generator (a backfill writes a whole
    day's sales at one instant, and gap-filling writes days older than the ones
    already stored), so a watermark of ``MAX(transaction_dt)`` sits above every
    row a later batch backdates below it. On the 2026-09-21 dev seed, 89320 of
    92741 rows sat more than a day below the table's own last insert.
    ``created_at`` is ``DEFAULT NOW()``, written by the same statement as the row
    and monotone, so ``created_after=<MAX(created_at) of the last load>`` is a
    complete delta (t_6d2ebc52).

    Both windows are optional and independent, and either side of a window may be
    given on its own — the same shape as every other windowed route here. (The
    business window was *required* until t_6d2ebc52; a consumer that wants nothing
    but the insert clock would have got a 422 instead of a delta.)
    """
    pool_for(industry)
    filters, params = ["TRUE"], []
    if start_dt:
        filters.append("t.transaction_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("t.transaction_dt <= %s"); params.append(end_dt)
    if created_after:
        filters.append("t.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("t.created_at <= %s"); params.append(created_before)
    if location_id:
        filters.append("t.location_id = %s::uuid")
        params.append(location_id)
    if scenario:
        filters.append("t.scenario_tag = %s")
        params.append(scenario)
    where = " AND ".join(filters)

    total = query(f"SELECT COUNT(*) AS n FROM pos.transactions t WHERE {where}", params, industry)[0]["n"]

    if industry == "grocery":
        select = "t.transaction_id, t.location_id, t.employee_id, t.member_id, t.transaction_dt, t.subtotal, t.coupon_savings, t.deal_savings, t.tax, t.total, t.payment_method, t.scenario_tag, t.created_at"
    else:
        select = "t.transaction_id, t.location_id, t.employee_id, t.member_id, t.transaction_dt, t.subtotal, t.tax, t.total, t.payment_method, t.scenario_tag, t.created_at"

    rows = query(f"""
        SELECT {select}
        FROM pos.transactions t WHERE {where}
        ORDER BY t.transaction_dt DESC, t.transaction_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/{industry}/pos/transactions/summary", tags=["POS"])
def pos_transactions_summary(
    industry: str,
    start_dt: datetime = Query(...),
    end_dt: datetime = Query(...),
    group_by: str = Query("hour", pattern="^(hour|day|location)$"),
):
    pool_for(industry)
    if group_by == "hour":
        group_expr, label = "DATE_TRUNC('hour', transaction_dt)", "hour"
    elif group_by == "day":
        group_expr, label = "DATE_TRUNC('day', transaction_dt)", "day"
    else:
        group_expr, label = "location_id::text", "location_id"
    return query(f"""
        SELECT {group_expr} AS {label},
               COUNT(*) AS transaction_count,
               SUM(total) AS total_revenue,
               AVG(total) AS avg_transaction
        FROM pos.transactions
        WHERE transaction_dt BETWEEN %s AND %s
        GROUP BY {group_expr} ORDER BY 1
    """, [start_dt, end_dt], industry)


@app.get("/{industry}/pos/transaction-items", tags=["POS"])
def pos_transaction_items(
    industry: str,
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    location_id: Optional[str] = None,
    transaction_id: Optional[str] = None,
    product_id: Optional[str] = None,
    limit: int = Query(1000, le=5000),
    offset: int = 0,
):
    """POS transaction lines, with the same two windows as the header route.

    ``start_dt``/``end_dt`` bound ``pos.transactions.transaction_dt`` (business
    time); ``created_after``/``created_before`` bound
    ``pos.transactions.created_at`` (ingest time). ``pos.transaction_items`` has
    no timestamp of its own — its rows are written in the same statement batch as
    their header, so the header's ``created_at`` *is* the line's ingest time, and
    it is returned in the payload so a consumer can watermark on it (t_6d2ebc52).

    Money convention (t_0a72c6a5), because a discount column that is always zero
    is worse than no column:

    * ``discount`` is the **line-level dollar amount** discounted off this line —
      ``unit_price`` stays the price of record (gross), and
      ``line_total = quantity * unit_price - discount``. It is *not* a per-unit
      discount, so ``sum(discount)`` is real money and equals the transaction's
      ``coupon_savings + deal_savings`` (plus any scenario department promotion)
      to the cent.
    * ``coupon_id`` / ``deal_id`` are set on the lines that actually received the
      promotion's money. A promotion whose scope is not in the basket is not
      booked at all, so a non-null id always comes with a non-zero ``discount``.
    * the header keeps its own meaning: ``subtotal`` is the line net *before* the
      coupon/deal, i.e. ``sum(line_total) + coupon_savings + deal_savings``.
    """
    pool_for(industry)
    filters, params = ["TRUE"], []
    if transaction_id:
        filters.append("ti.transaction_id = %s::uuid")
        params.append(transaction_id)
    if start_dt:
        filters.append("t.transaction_dt >= %s")
        params.append(start_dt)
    if end_dt:
        filters.append("t.transaction_dt <= %s")
        params.append(end_dt)
    if created_after:
        filters.append("t.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("t.created_at <= %s"); params.append(created_before)
    if location_id:
        filters.append("t.location_id = %s::uuid")
        params.append(location_id)
    if product_id:
        filters.append("ti.product_id = %s::uuid")
        params.append(product_id)
    where = " AND ".join(filters)
    total = query(f"""
        SELECT COUNT(*) AS n FROM pos.transaction_items ti
        JOIN pos.transactions t ON t.transaction_id = ti.transaction_id WHERE {where}
    """, params, industry)[0]["n"]
    # coupon_id / deal_id only exist on the grocery schema's transaction_items.
    extra_cols = ", ti.coupon_id, ti.deal_id" if industry == "grocery" else ""
    rows = query(f"""
        SELECT ti.item_id, ti.transaction_id, ti.product_id,
               p.name AS product_name, p.category,
               ti.quantity, ti.unit_price, ti.discount, ti.line_total,
               t.transaction_dt, t.location_id, t.created_at{extra_cols}
        FROM pos.transaction_items ti
        JOIN pos.transactions t ON t.transaction_id = ti.transaction_id
        JOIN pos.products p ON p.product_id = ti.product_id
        WHERE {where}
        ORDER BY t.transaction_dt DESC, ti.item_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/{industry}/pos/products", tags=["POS"])
def pos_products(
    industry: str,
    category: Optional[str] = None,
    department: Optional[str] = None,
    is_active: Optional[bool] = None,
    limit: int = Query(500, le=2000),
    offset: int = 0,
):
    pool_for(industry)
    filters, params = ["TRUE"], []
    if category:
        filters.append("p.category = %s")
        params.append(category)
    if is_active is not None:
        filters.append("p.is_active = %s")
        params.append(is_active)
    where = " AND ".join(filters)

    if industry == "grocery":
        if department:
            filters.append("d.name = %s")
            params.append(department)
            where = " AND ".join(filters)
        total = query(f"""
            SELECT COUNT(*) AS n FROM pos.products p
            JOIN pos.departments d ON d.department_id = p.department_id
            WHERE {where}
        """, params, industry)[0]["n"]
        # `reference_price` / `price_elasticity` are the demand curve's pivot
        # and slope (t_08deeddf), and they are what makes a price change
        # explainable downstream.
        #
        # Selected only once the columns actually EXIST. A `schema.sql` change
        # reaches a fresh bootstrap only, so a slot still running an older
        # image has a `pos.products` without them, and naming them bare would
        # make this route a 500 — taking the products page and the data-lab
        # `raw_pos.products` ingest that reads it down with it. The probe is
        # cached per process: one information_schema lookup, not one per page.
        # When the column is absent the payload simply omits the key, which is
        # the pre-t_08deeddf shape and is what a consumer sees today.
        extra = ""
        if _products_has_elasticity_columns(industry):
            extra = (", COALESCE(p.reference_price, NULLIF(p.current_price, 0))"
                     " AS reference_price, p.price_elasticity")
        rows = query(f"""
            SELECT p.product_id, p.sku, p.upc, p.name, p.brand,
                   d.name AS department, p.category, p.subcategory,
                   p.unit_size, p.unit_of_measure, p.cost, p.current_price
                   {extra},
                   p.is_organic, p.is_local, p.is_active
            FROM pos.products p
            JOIN pos.departments d ON d.department_id = p.department_id
            WHERE {where}
            ORDER BY d.name, p.category, p.name, p.product_id LIMIT %s OFFSET %s
        """, params + [limit, offset], industry)
        return {"data": rows, "total": total, "limit": limit, "offset": offset}

    total = query(f"SELECT COUNT(*) AS n FROM pos.products p WHERE {where}", params, industry)[0]["n"]
    rows = query(f"""
        SELECT product_id, sku, name, category, subcategory, cost, current_price, is_active
        FROM pos.products p WHERE {where}
        ORDER BY category, name, product_id LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/{industry}/pos/loyalty-members", tags=["POS"])
def loyalty_members(
    industry: str,
    tier: Optional[str] = None,
    customer_id: Optional[str] = None,
    limit: int = Query(500, le=5000),
    offset: int = 0,
):
    """Loyalty *cards*, with the household each belongs to.

    `customer_id` is the join key to the customer dimension
    (`/grocery/pos/customers`) and is NULL for a card whose data dir predates
    the dimension, or for a walk-in who never signed up — which is why the
    transactions mart reaches the segment through this column rather than
    expecting every card to carry one. `is_active` is not here because the
    table has no such concept: a card is valid forever, unlike a coupon or a
    deal, so unlike `/grocery/pos/combo-deals` there is no active/retired
    slice for a consumer to miss.
    """
    pool_for(industry)
    # The column is grocery-only and post-dates the gas-station feed, so probe
    # it the same way the products/stockout routes do rather than 500ing on a
    # slot (or a data dir) that predates it.
    has_customer = _has_customers_table(industry) if industry == "grocery" else False
    customer_col = "lm.customer_id, " if has_customer else ""

    filters, params = ["TRUE"], []
    if tier:
        filters.append("lm.tier = %s")
        params.append(tier)
    if customer_id:
        if not has_customer:
            return {"data": [], "total": 0, "limit": limit, "offset": offset}
        filters.append("lm.customer_id = %s::uuid")
        params.append(customer_id)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM pos.loyalty_members lm WHERE {where}",
                  params, industry)[0]["n"]
    rows = query(f"""
        SELECT lm.member_id, lm.first_name, lm.last_name, lm.email, lm.signup_date,
               lm.points_balance, lm.tier, {customer_col}lm.created_at
        FROM pos.loyalty_members lm WHERE {where}
        ORDER BY lm.points_balance DESC, lm.member_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/{industry}/pos/price-history", tags=["POS"])
def pos_price_history(
    industry: str,
    product_id: Optional[str] = None,
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    limit: int = Query(200, le=1000),
    offset: int = 0,
):
    pool_for(industry)
    filters, params = ["TRUE"], []
    if product_id:
        filters.append("ph.product_id = %s::uuid")
        params.append(product_id)
    if start_dt:
        filters.append("ph.changed_at >= %s")
        params.append(start_dt)
    if end_dt:
        filters.append("ph.changed_at <= %s")
        params.append(end_dt)
    where = " AND ".join(filters)
    total = query(f"""
        SELECT COUNT(*) AS n FROM pos.price_history ph WHERE {where}
    """, params, industry)[0]["n"]
    # `ph.product_id` is the real key of the row and belongs in the payload next to
    # the label (t_ea399398). The DB has always joined on it — `product_id` is
    # `NOT NULL REFERENCES pos.products(product_id)` — and then threw it away in
    # favour of `p.name`, handing the consumer an unenforced natural key instead.
    # `pos.products.name` carries no uniqueness constraint (only `sku`/`upc` do),
    # so a consumer that joins the name back to an id re-points a product's whole
    # price history at whichever product holds that name after a rename, and
    # merges two products' histories outright if two names ever collide.
    #
    # `product_name` stays for one transition cycle: dropping it is a breaking
    # change for any consumer outside this repo, and nothing here can see them.
    # data-lab's `stg_pos_price_history` is the one known reader still on the name.
    #
    # `LEFT JOIN` is what makes `total` trustworthy rather than merely fast. The
    # COUNT(*) above counts `pos.price_history` on its own and never joins, so an
    # inner join here is the only thing that can make the advertised total and the
    # pages disagree — and it would do so silently, the same way a tie cluster
    # straddling a page boundary once did (t_d7892e10). The FK currently makes an
    # orphan unreachable, so this is insurance rather than a live fix; it costs one
    # word and it keeps `product_name`/`category` as nullable labels rather than
    # load-bearing ones. `p.category` is a real column on `pos.products`, not a
    # substituted key, so it stays as a convenience label for the same window.
    rows = query(f"""
        SELECT ph.price_history_id, ph.product_id,
               p.name AS product_name, p.category,
               ph.old_price, ph.new_price, ph.changed_at
        FROM pos.price_history ph
        LEFT JOIN pos.products p ON p.product_id = ph.product_id
        WHERE {where}
        ORDER BY ph.changed_at DESC, ph.price_history_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Gas-station only: Fuel
# ---------------------------------------------------------------------------

@app.get("/gas-station/fuel/transactions", tags=["Fuel"])
def fuel_transactions(
    start_dt: datetime = Query(...),
    end_dt: datetime = Query(...),
    location_id: Optional[str] = None,
    grade_id: Optional[str] = None,
    limit: int = Query(1000, le=5000),
    offset: int = 0,
):
    filters = ["t.transaction_dt BETWEEN %s AND %s"]
    params: list = [start_dt, end_dt]
    if location_id:
        filters.append("t.location_id = %s::uuid")
        params.append(location_id)
    if grade_id:
        filters.append("t.grade_id = %s::uuid")
        params.append(grade_id)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM fuel.transactions t WHERE {where}", params, "gas-station")[0]["n"]
    rows = query(f"""
        SELECT t.transaction_id, t.pump_id, t.location_id, t.grade_id,
               t.transaction_dt, t.gallons, t.price_per_gallon, t.total_amount,
               t.payment_method, t.scenario_tag, g.name AS grade_name
        FROM fuel.transactions t
        JOIN fuel.grades g ON g.grade_id = t.grade_id
        WHERE {where}
        ORDER BY t.transaction_dt DESC, t.transaction_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "gas-station")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/gas-station/fuel/transactions/summary", tags=["Fuel"])
def fuel_transactions_summary(
    start_dt: datetime = Query(...),
    end_dt: datetime = Query(...),
    group_by: str = Query("day", pattern="^(hour|day|location|grade)$"),
):
    if group_by == "hour":
        group_expr, label = "DATE_TRUNC('hour', t.transaction_dt)", "hour"
    elif group_by == "day":
        group_expr, label = "DATE_TRUNC('day', t.transaction_dt)", "day"
    elif group_by == "location":
        group_expr, label = "t.location_id::text", "location_id"
    else:
        group_expr, label = "g.name", "grade"
    return query(f"""
        SELECT {group_expr} AS {label},
               COUNT(*) AS transaction_count,
               SUM(t.gallons) AS total_gallons,
               SUM(t.total_amount) AS total_revenue,
               AVG(t.price_per_gallon) AS avg_price_per_gallon
        FROM fuel.transactions t
        JOIN fuel.grades g ON g.grade_id = t.grade_id
        WHERE t.transaction_dt BETWEEN %s AND %s
        GROUP BY {group_expr} ORDER BY 1
    """, [start_dt, end_dt], "gas-station")


@app.get("/gas-station/fuel/grades", tags=["Fuel"])
def fuel_grades():
    return query("SELECT grade_id, name, octane_rating, current_price, is_active, updated_at FROM fuel.grades ORDER BY current_price",
                 None, "gas-station")


@app.get("/gas-station/fuel/price-history", tags=["Fuel"])
def fuel_price_history(
    grade_id: Optional[str] = None,
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    limit: int = Query(200, le=1000),
):
    filters, params = ["TRUE"], []
    if grade_id:
        filters.append("ph.grade_id = %s::uuid")
        params.append(grade_id)
    if start_dt:
        filters.append("ph.changed_at >= %s")
        params.append(start_dt)
    if end_dt:
        filters.append("ph.changed_at <= %s")
        params.append(end_dt)
    where = " AND ".join(filters)
    return query(f"""
        SELECT ph.price_history_id, g.name AS grade_name, ph.old_price, ph.new_price, ph.changed_at
        FROM fuel.price_history ph
        JOIN fuel.grades g ON g.grade_id = ph.grade_id
        WHERE {where}
        ORDER BY ph.changed_at DESC LIMIT %s
    """, params + [limit], "gas-station")


@app.get("/gas-station/fuel/pumps", tags=["Fuel"])
def fuel_pumps(location_id: Optional[str] = None):
    filters, params = ["TRUE"], []
    if location_id:
        filters.append("p.location_id = %s::uuid")
        params.append(location_id)
    where = " AND ".join(filters)
    return query(f"""
        SELECT p.pump_id, p.location_id, l.name AS location_name,
               p.pump_number, p.num_sides, p.is_active, p.created_at
        FROM fuel.pumps p
        JOIN hr.locations l ON l.location_id = p.location_id
        WHERE {where}
        ORDER BY l.name, p.pump_number
    """, params, "gas-station")


# ---------------------------------------------------------------------------
# Grocery only: Departments, Coupons, Combo Deals
# ---------------------------------------------------------------------------

@app.get("/grocery/pos/departments", tags=["Grocery — POS"])
def pos_departments():
    return query("SELECT department_id, name, code, is_active FROM pos.departments ORDER BY name",
                 None, "grocery")


@app.get("/grocery/pos/coupons", tags=["Grocery — POS"])
def pos_coupons(active_only: bool = True, limit: int = Query(200, le=1000),
                offset: int = 0):
    """Coupons, paged and counted (t_e3008391). `active_only=false` serves retired-but-referenced coupons too.

    `pos.transaction_items.coupon_id` carries a real FK to this table, so every
    coupon a line item references is guaranteed to exist here — but
    `seed_coupons` sets `is_active = FALSE` once `valid_until` passes
    (models/pos.py) and never deletes the row, precisely because the redemptions
    it earned are still on disk. An EDW that mirrors only the active set
    therefore holds items whose `coupon_id` it cannot resolve. Measured on the
    dev slot 2026-10-04: 8 coupons, 8 active, 308,543 coupon-tagged items, 0
    orphans — nothing is broken yet only because every window still runs to
    2027-09-21, so this is the same latent shape combo-deals had before
    t_27c2dcf7, on the route that mirrors deals.

    A consumer resolving an FK wants the full relation, not the active slice, so
    it can pass `active_only=false`. `is_active` is in the projection so that
    consumer can still tell retired from current — without it a full load is
    indistinguishable from an active one.

    This route used to be the LAST count-less capped route in the API
    (t_e3008391): `limit` capped at 1000, no `offset`, and a bare JSON array —
    so a relation of 1,001 coupons and its first 1,000 rows were the same
    answer, and a consumer could neither reach row 1,001 nor prove its window
    complete. It now returns the `{data, total, limit, offset}` envelope its
    siblings use (`/inventory/receipts` got the same shape in t_2ab8e903) and
    `total` counts `pos.coupons` rows under the SAME filter, so the count needs
    no join: the row query LEFT JOINs `pos.departments` only to name the
    department, and `departments.department_id` is its primary key, so the join
    cannot multiply rows.

    The `ORDER BY` ends on `c.coupon_id` (t_d7892e10). `valid_until` is not a
    total order — it is not even close: on the test data dir all 8 coupons share
    one `valid_until` (2027-09-21), i.e. the whole relation is a single tie
    cluster, so every page boundary falls inside it and Postgres is free to
    order the cluster differently per plan. `seed_coupons` retires and tops the
    set back up rather than letting it grow, so the relation stays small today;
    the tiebreaker is what keeps that from being a correctness argument.

    Payload-shape change: the bare list is gone. data-lab's loader accepts
    either shape (`data if isinstance(data, list) else data["data"]`) and uses
    `total`, when present, to prove a load complete; the UI's table loader
    already unwraps an envelope.
    """
    filters, params = ["TRUE"], []
    if active_only:
        filters.append("c.is_active = TRUE AND c.valid_until >= CURRENT_DATE")
    where = " AND ".join(filters)
    # One row per coupon, so the count is of coupons and needs no join.
    total = query(f"SELECT COUNT(*) AS n FROM pos.coupons c WHERE {where}",
                  params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT c.coupon_id, c.code, c.description, c.coupon_type, c.discount_value,
               c.min_purchase, d.name AS department, c.uses_count, c.max_uses,
               c.valid_from, c.valid_until, c.is_active
        FROM pos.coupons c
        LEFT JOIN pos.departments d ON d.department_id = c.department_id
        WHERE {where}
        ORDER BY c.valid_until DESC, c.coupon_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/grocery/pos/combo-deals", tags=["Grocery — POS"])
def pos_combo_deals(active_only: bool = True):
    """Combo deals. `active_only=false` serves retired-but-referenced deals too.

    `pos.transaction_items.deal_id` carries a real FK to this table, so every
    deal a line item references is guaranteed to exist here — but `seed_combo_deals`
    sets `is_active = FALSE` once `valid_until` passes (models/pos.py), and that
    happens while the redemptions it earned are still on disk. An EDW that mirrors
    only the active set therefore holds items whose `deal_id` it cannot resolve:
    on CT107 2026-10-01, 4 of the 8 deals in use (56,036 items) had retired, so
    `active_only=true` served 4 rows and left the other 4 dangling.

    A consumer resolving an FK wants the full relation, not the active slice, so
    it can pass `active_only=false`. `is_active` is in the projection (as on the
    coupons route) so that consumer can still tell retired from current — without
    it a full load is indistinguishable from an active one.
    """
    filters, params = ["TRUE"], []
    if active_only:
        filters.append("cd.is_active = TRUE AND cd.valid_until >= CURRENT_DATE")
    where = " AND ".join(filters)
    return query(f"""
        SELECT cd.deal_id, cd.name, cd.description, cd.deal_type, cd.trigger_qty,
               d.name AS trigger_department, cd.deal_price, cd.valid_from, cd.valid_until,
               cd.is_active
        FROM pos.combo_deals cd
        LEFT JOIN pos.departments d ON d.department_id = cd.trigger_department_id
        WHERE {where}
        ORDER BY cd.valid_until DESC
    """, params, "grocery")


# ---------------------------------------------------------------------------
# Grocery only: Customers (household master dimension)
# ---------------------------------------------------------------------------
# `_has_customers_table` is defined up in the shared section beside
# `_has_stockout_tables`, because the shared loyalty-members route needs it —
# see the comment there.


@app.get("/grocery/pos/customers", tags=["Grocery — Customers"])
def pos_customers(
    segment: Optional[str] = None,
    age_band: Optional[str] = None,
    min_household_size: Optional[int] = Query(None, ge=1, le=12),
    customer_id: Optional[str] = None,
    limit: int = Query(500, le=5000),
    offset: int = 0,
):
    """The customer / household master dimension, with its loyalty rollup.

    `pos.loyalty_members` is a *card*; this is the household behind it. A
    mart builds its customer grain here — `loyalty_member_count` is how many
    cards the household holds, `first_signup_date` when it first appeared in
    the programme — and joins segments up through
    `/grocery/pos/loyalty-members` on `customer_id` to reach the transactions.

    Both rollup columns are computed by the join, never stored: a stored copy
    goes stale the moment a second card joins the household. A household with
    `loyalty_member_count = 0` cannot exist (a household is formed from cards),
    so the LEFT JOIN is defensive rather than expected to drop rows.

    `min_household_size` exists because "people in the household" is the one
    question a segment page always asks and it is not answerable by eye on the
    raw size column.
    """
    if not _has_customers_table("grocery"):
        return {"data": [], "total": 0, "limit": limit, "offset": offset,
                "customers_dimension_present": False}
    filters, params = ["TRUE"], []
    if segment:
        filters.append("c.segment = %s"); params.append(segment)
    if age_band:
        filters.append("c.age_band = %s"); params.append(age_band)
    if min_household_size is not None:
        filters.append("c.household_size >= %s"); params.append(min_household_size)
    if customer_id:
        filters.append("c.customer_id = %s::uuid"); params.append(customer_id)
    where = " AND ".join(filters)

    total = query(f"""
        SELECT COUNT(*) AS n
        FROM pos.customers c WHERE {where}
    """, params, "grocery")[0]["n"]

    rows = query(f"""
        SELECT c.customer_id, c.age_band, c.household_size, c.segment,
               COUNT(lm.member_id) AS loyalty_member_count,
               MIN(lm.signup_date) AS first_signup_date,
               c.created_at
        FROM pos.customers c
        LEFT JOIN pos.loyalty_members lm ON lm.customer_id = c.customer_id
        WHERE {where}
        GROUP BY c.customer_id, c.age_band, c.household_size, c.segment, c.created_at
        ORDER BY c.household_size DESC, c.segment, c.customer_id
        LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset,
            "customers_dimension_present": True}


@app.get("/grocery/pos/customers/summary", tags=["Grocery — Customers"])
def pos_customers_summary():
    """The dimension's shape: household count and mix by segment and age band.

    The page a data engineer opens first when sizing an RFM or cohort build —
    how many households exist, and how they are distributed — without paging
    the whole dimension through a client to count it. Groups by segment and
    age band together because those two are drawn *conditionally* on the
    segment (models/customers.py), so the pair is what the generator actually
    produced; a segment-only marginal would hide that.

    No `industry` parameter: this route is grocery-specific (the literal in the path),
    and the body already used `"grocery"` explicitly. Declaring it anyway made FastAPI
    require it as a *query* parameter, so every consumer that called the documented URL
    got a 422 for a value the route ignored (t_2ffb43a0).
    """
    if not _has_customers_table("grocery"):
        return {"data": [], "total": 0, "customers_dimension_present": False}
    rows = query("""
        SELECT c.segment, c.age_band,
               COUNT(*) AS household_count,
               ROUND(AVG(c.household_size)::numeric, 2) AS avg_household_size,
               SUM(card_count) AS loyalty_card_count
        FROM pos.customers c
        LEFT JOIN (
            SELECT customer_id, COUNT(*) AS card_count
            FROM pos.loyalty_members
            WHERE customer_id IS NOT NULL
            GROUP BY customer_id
        ) lm ON lm.customer_id = c.customer_id
        GROUP BY c.segment, c.age_band
        ORDER BY c.segment, c.age_band
    """, [], "grocery")
    total = query("SELECT COUNT(*) AS n FROM pos.customers", [], "grocery")[0]["n"]
    return {"data": rows, "total": total, "customers_dimension_present": True}


# ---------------------------------------------------------------------------
# Grocery only: Timeclock
# ---------------------------------------------------------------------------

@app.get("/grocery/timeclock/events", tags=["Grocery — Timeclock"])
def timeclock_events(
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    location_id: Optional[str] = None,
    employee_id: Optional[str] = None,
    event_type: Optional[str] = None,
    limit: int = Query(1000, le=5000),
    offset: int = 0,
):
    """Clock events, with **two** independent time windows.

    ``start_dt``/``end_dt`` bound the *business* time (``event_dt``) — the
    simulated instant the punch belongs to.

    ``created_after``/``created_before`` bound the *ingest* time (``created_at``)
    — when the row was written. Use them for an incremental load: ``event_dt`` is
    not monotone in insert order, because ``event_dt`` is business time and the
    generator writes rows whose business time is already behind the newest row
    on the clock. ``generate_day_events()`` writes a whole past day in one
    instant (replayed by a backfill, or re-generated after the fact), so every
    row of it lands below the rows a later day already put there; the same holds
    for any half written late — a pair completed after the fact carries the
    timestamp it should have had, not the moment it was written. Realtime used to
    be the worst offender (every tick sampled the whole roster and stamped hour
    0, so a row written at 18:16 carried ``00:25``; now floored above the day's
    newest row, t_ca6642e0), but a business clock cannot be made complete by
    flooring per day.

    Measured by data-lab on the dev slot (2026-09-30), before that flooring: the
    source held 11,008 rows while the incremental mirror held 11,006, and the two
    missing rows were one employee-day — ``clock_in 2026-09-27 00:25:00-04`` /
    ``clock_out 01:04:00-04``, ``created_at 2026-09-27 18:16:35-04``, i.e. ~17h
    below a watermark that had already passed 16:13. They were a MATCHED pair, so
    pairing and row-count checks passed on both sides and the shortfall was
    invisible (data-lab t_64da90fb).

    ``created_at`` (``DEFAULT NOW()``, written by the same statement as the row,
    monotone in insert order and never rewritten) is the clock that can:
    ``created_after=<MAX(created_at) of the last load>`` is a complete delta.
    Both windows are optional and independent, so a reader whose only watermark
    is the insert clock can ask for it alone. **No DDL** — the column has been in
    ``timeclock.events`` since the schema was written; the route simply neither
    filtered nor returned it (t_de287826).
    """
    filters, params = ["TRUE"], []
    if start_dt:
        filters.append("e.event_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("e.event_dt <= %s"); params.append(end_dt)
    if created_after:
        filters.append("e.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("e.created_at <= %s"); params.append(created_before)
    if location_id:
        filters.append("e.location_id = %s::uuid")
        params.append(location_id)
    if employee_id:
        filters.append("e.employee_id = %s::uuid")
        params.append(employee_id)
    if event_type:
        filters.append("e.event_type = %s")
        params.append(event_type)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM timeclock.events e WHERE {where}", params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT e.event_id, e.employee_id,
               emp.first_name || ' ' || emp.last_name AS employee_name,
               e.location_id, l.name AS location_name,
               e.event_type, e.event_dt, e.notes, e.created_at
        FROM timeclock.events e
        JOIN hr.employees emp ON emp.employee_id = e.employee_id
        JOIN hr.locations l ON l.location_id = e.location_id
        WHERE {where}
        ORDER BY e.event_dt DESC, e.event_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/grocery/timeclock/summary", tags=["Grocery — Timeclock"])
def timeclock_summary(
    start_dt: datetime = Query(...),
    end_dt: datetime = Query(...),
):
    return query("""
        SELECT DATE_TRUNC('day', event_dt) AS day,
               event_type, COUNT(*) AS event_count
        FROM timeclock.events
        WHERE event_dt BETWEEN %s AND %s
        GROUP BY 1, 2 ORDER BY 1, 2
    """, [start_dt, end_dt], "grocery")


# ---------------------------------------------------------------------------
# Grocery only: Ordering
# ---------------------------------------------------------------------------

@app.get("/grocery/ordering/orders", tags=["Grocery — Ordering"])
def ordering_orders(
    status: Optional[str] = None,
    store_location_id: Optional[str] = None,
    limit: int = Query(500, le=2000),
    offset: int = 0,
):
    filters, params = ["TRUE"], []
    if status:
        filters.append("so.status = %s")
        params.append(status)
    if store_location_id:
        filters.append("so.store_location_id = %s::uuid")
        params.append(store_location_id)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM ordering.store_orders so WHERE {where}", params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT so.order_id, so.store_location_id, so.warehouse_location_id,
               so.created_by, so.order_dt, so.requested_delivery_dt,
               so.approved_by, so.approved_dt, so.status, so.notes,
               so.created_at, so.updated_at,
               sl.name AS store_name, wl.name AS warehouse_name,
               COUNT(soi.item_id) AS line_items
        FROM ordering.store_orders so
        JOIN hr.locations sl ON sl.location_id = so.store_location_id
        JOIN hr.locations wl ON wl.location_id = so.warehouse_location_id
        LEFT JOIN ordering.store_order_items soi ON soi.order_id = so.order_id
        WHERE {where}
        GROUP BY so.order_id, sl.name, wl.name
        ORDER BY so.order_dt DESC, so.order_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/grocery/ordering/summary", tags=["Grocery — Ordering"])
def ordering_summary():
    return query("""
        SELECT status, COUNT(*) AS order_count
        FROM ordering.store_orders
        GROUP BY status ORDER BY order_count DESC
    """, None, "grocery")


# ---------------------------------------------------------------------------
# Grocery only: Fulfillment
# ---------------------------------------------------------------------------

@app.get("/grocery/fulfillment/orders", tags=["Grocery — Fulfillment"])
def fulfillment_orders(
    status: Optional[str] = None,
    limit: int = Query(500, le=2000),
    offset: int = 0,
):
    filters, params = ["TRUE"], []
    if status:
        filters.append("fo.status = %s")
        params.append(status)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM fulfillment.orders fo WHERE {where}", params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT fo.fulfillment_id, fo.store_order_id, fo.warehouse_location_id,
               fo.assigned_to, fo.status, fo.started_at, fo.completed_at, fo.created_at,
               wl.name AS warehouse_name,
               emp.first_name || ' ' || emp.last_name AS assigned_to_name,
               COUNT(fi.item_id) AS lines_picked
        FROM fulfillment.orders fo
        JOIN hr.locations wl ON wl.location_id = fo.warehouse_location_id
        LEFT JOIN hr.employees emp ON emp.employee_id = fo.assigned_to
        LEFT JOIN fulfillment.items fi ON fi.fulfillment_id = fo.fulfillment_id
        WHERE {where}
        GROUP BY fo.fulfillment_id, wl.name, emp.first_name, emp.last_name
        ORDER BY fo.created_at DESC, fo.fulfillment_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Grocery only: Transport
# ---------------------------------------------------------------------------

@app.get("/grocery/transport/trucks", tags=["Grocery — Transport"])
def transport_trucks():
    return query("""
        SELECT truck_id, license_plate, make, model, year, capacity_pallets, is_active
        FROM transport.trucks ORDER BY license_plate
    """, None, "grocery")


@app.get("/grocery/transport/loads", tags=["Grocery — Transport"])
def transport_loads(
    status: Optional[str] = None,
    limit: int = Query(500, le=2000),
    offset: int = 0,
):
    filters, params = ["TRUE"], []
    if status:
        filters.append("l.status = %s")
        params.append(status)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM transport.loads l WHERE {where}", params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT l.load_id, l.truck_id, l.driver_id,
               l.warehouse_location_id, l.destination_location_id,
               l.status, l.departed_at, l.arrived_at, l.created_at,
               t.license_plate,
               emp.first_name || ' ' || emp.last_name AS driver,
               wl.name AS from_warehouse, dl.name AS to_store,
               l.distance_miles,
               ROUND(l.distance_miles * {GROCERY_COST_PER_MILE}::NUMERIC, 2) AS route_cost
        FROM transport.loads l
        JOIN transport.trucks t ON t.truck_id = l.truck_id
        LEFT JOIN hr.employees emp ON emp.employee_id = l.driver_id
        JOIN hr.locations wl ON wl.location_id = l.warehouse_location_id
        JOIN hr.locations dl ON dl.location_id = l.destination_location_id
        WHERE {where}
        ORDER BY l.created_at DESC, l.load_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Shared: Inventory
# ---------------------------------------------------------------------------

@app.get("/{industry}/inventory/stock-levels", tags=["Inventory"])
def inventory_stock_levels(
    industry: str,
    location_id: Optional[str] = None,
    below_reorder_point: bool = False,
    limit: int = Query(500, le=5000),
    offset: int = 0,
):
    pool_for(industry)
    filters, params = ["TRUE"], []
    if location_id:
        filters.append("sl.location_id = %s::uuid")
        params.append(location_id)
    if below_reorder_point:
        filters.append("sl.quantity_on_hand < ip.reorder_point")
    where = " AND ".join(filters)
    total = query(f"""
        SELECT COUNT(*) AS n FROM inv.stock_levels sl
        JOIN inv.products ip ON ip.product_id = sl.product_id
        WHERE {where}
    """, params, industry)[0]["n"]
    rows = query(f"""
        SELECT sl.stock_id, sl.product_id, sl.location_id, p.name AS product_name,
               p.category, sl.quantity_on_hand, sl.quantity_reserved,
               ip.reorder_point, ip.reorder_qty, sl.last_updated
        FROM inv.stock_levels sl
        JOIN pos.products p ON p.product_id = sl.product_id
        JOIN inv.products ip ON ip.product_id = sl.product_id
        WHERE {where}
        ORDER BY sl.quantity_on_hand ASC, sl.stock_id LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/{industry}/inventory/stockout-events", tags=["Inventory"])
def inventory_stockout_events(
    industry: str,
    location_id: Optional[str] = None,
    product_id: Optional[str] = None,
    channel: Optional[str] = None,
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    limit: int = Query(500, le=5000),
    offset: int = 0,
):
    """Sale lines the shelf could not cover (t_959cd040) — the lost-sales feed.

    `requested_quantity` is what the shopper asked for, `fulfilled_quantity`
    what the till could ring up (and is exactly the quantity on the matching
    pos.transaction_items / online.order_items line), and `lost_quantity` /
    `lost_value` the gap priced at the price of record.

    TWO GRAINS OF PARENT, and they answer different questions (t_09e8b318), so
    the payload carries both and a consumer must not read one as the other:

    * `pos_transaction_id` / `online_order_id` — the BASKET. Set whenever a
      sale row was written for it, which includes the shopper who bought
      everything except the one product that was out of stock. Those rows are
      the large majority and they are correct: partial baskets, not orphans.
    * `pos_transaction_item_id` / `online_order_item_id` — the LINE. Set only
      when THIS line was rung up, i.e. only when `fulfilled_quantity > 0`. A
      dropped line has no transaction_items row to name, so it is NULL while
      its basket parent still names the sale.

    Neither parent set at all is a genuine walk-away: the whole basket was out
    of stock, so no sale exists to point at.

    Degrades to an empty result on a data dir generated before t_959cd040: a
    schema.sql change only reaches a fresh bootstrap, and a 500 here would take
    the whole inventory section down for data-lab. The two line-grain columns
    are OMITTED rather than selected whenever the data dir does not have them
    (t_09e8b318): they arrive on an existing volume through the image's
    `migrations/007_stockout_line_grain.sql`, so a data dir that has never
    booted that image still holds the two-parent shape. data-lab builds its
    `raw_*` tables from the payload's key set, so an absent key is the honest
    degrade and an always-NULL column would not be.
    """
    pool_for(industry)
    if not _has_stockout_tables(industry):
        return {"data": [], "total": 0, "limit": limit, "offset": offset,
                "available": False}
    line_parents = ""
    if _has_column(industry, "inv", "stockout_events", "pos_transaction_item_id"):
        line_parents = ("\n               se.pos_transaction_item_id,"
                        " se.online_order_item_id,")
    filters, params = ["TRUE"], []
    if location_id:
        filters.append("se.location_id = %s::uuid")
        params.append(location_id)
    if product_id:
        filters.append("se.product_id = %s::uuid")
        params.append(product_id)
    if channel:
        filters.append("se.channel = %s")
        params.append(channel)
    if start_dt:
        filters.append("se.event_dt >= %s")
        params.append(start_dt)
    if end_dt:
        filters.append("se.event_dt <= %s")
        params.append(end_dt)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM inv.stockout_events se "
                  f"WHERE {where}", params, industry)[0]["n"]
    rows = query(f"""
        SELECT se.stockout_id, se.channel, se.pos_transaction_id,
               se.online_order_id,{line_parents} se.product_id, p.name AS product_name,
               p.category, se.location_id, l.name AS location_name,
               se.requested_quantity, se.fulfilled_quantity, se.lost_quantity,
               se.unit_price, se.lost_value, se.event_dt, se.scenario_tag
        FROM inv.stockout_events se
        JOIN pos.products p ON p.product_id = se.product_id
        JOIN hr.locations l ON l.location_id = se.location_id
        WHERE {where}
        ORDER BY se.event_dt DESC, se.stockout_id LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset,
            "available": True}


@app.get("/{industry}/inventory/suppliers", tags=["Inventory"])
def inventory_suppliers(
    industry: str,
    fulfillment_model: Optional[str] = None,
    is_active: Optional[bool] = None,
    limit: int = Query(200, le=2000),
    offset: int = 0,
):
    """
    Vendors, with the behaviour a vendor-performance mart measures against
    (t_57b1a1ab): the promised lead time and its spread, the short-ship rate,
    the credit terms, and the fulfilment model.

    `lead_time_mean_days` is what the vendor PROMISED and
    `inv.short_ship_events.realized_lead_time_days` is what it DID — the two are
    only comparable because the generator draws the second around the first.

    Degrades to an empty result on a data dir generated before t_57b1a1ab (a
    `schema.sql` change only reaches a fresh bootstrap, and a 500 here would take
    the whole inventory section down for data-lab).
    """
    pool_for(industry)
    if not _has_vendor_tables(industry):
        return {"data": [], "total": 0, "limit": limit, "offset": offset,
                "available": False}
    filters, params = ["TRUE"], []
    if fulfillment_model:
        filters.append("s.fulfillment_model = %s")
        params.append(fulfillment_model)
    if is_active is not None:
        filters.append("s.is_active = %s")
        params.append(is_active)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM inv.suppliers s "
                  f"WHERE {where}", params, industry)[0]["n"]
    rows = query(f"""
        SELECT s.supplier_id, s.supplier_name, s.supplier_code,
               s.fulfillment_model, s.lead_time_mean_days,
               s.lead_time_stddev_days, s.short_ship_rate, s.credit_eligible,
               s.credit_window_days, s.credit_settle_mean_days,
               s.credit_settle_stddev_days, s.is_active,
               (SELECT COUNT(*) FROM inv.products ip
                 WHERE ip.supplier_id = s.supplier_id) AS product_count,
               (SELECT COUNT(*) FROM inv.short_ship_events se
                 WHERE se.supplier_id = s.supplier_id) AS short_ship_count
        FROM inv.suppliers s
        WHERE {where}
        ORDER BY s.supplier_name, s.supplier_id LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset,
            "available": True}


@app.get("/{industry}/inventory/suppliers/{supplier_id}", tags=["Inventory"])
def inventory_supplier_detail(industry: str, supplier_id: str):
    """
    One vendor and its performance: fill rate, dollars short-shipped, dollars
    credited, and days-to-pay.

    This is the shape a procurement analyst actually asks for, and it is only
    possible because the short-ship and the credit memo are first-class rows —
    before t_57b1a1ab a short pick was excluded from the receipt and the vendor
    behind it was a string.
    """
    pool_for(industry)
    if not _has_vendor_tables(industry):
        return {"available": False, "supplier": None}
    rows = query("""
        SELECT s.supplier_id, s.supplier_name, s.supplier_code,
               s.fulfillment_model, s.lead_time_mean_days,
               s.lead_time_stddev_days, s.short_ship_rate, s.credit_eligible,
               s.credit_window_days, s.is_active,
               COUNT(se.short_ship_id) AS short_ship_events,
               COALESCE(SUM(se.quantity_requested), 0) AS units_requested,
               COALESCE(SUM(se.quantity_picked), 0) AS units_picked,
               COALESCE(SUM(se.quantity_short), 0) AS units_short,
               COALESCE(ROUND(SUM(se.short_value), 2), 0) AS short_value,
               -- Fill rate on requested units. COALESCE because a vendor with
               -- no short-ships has a NULL SUM, and NULL is not a fill rate.
               ROUND(
                   COALESCE(SUM(se.quantity_picked), 0)::numeric
                   / NULLIF(SUM(se.quantity_requested), 0) * 100, 2
               ) AS fill_rate_pct,
               COALESCE(ROUND(AVG(se.realized_lead_time_days
                                 - se.promised_lead_time_days), 2), 0)
                   AS avg_lead_time_slippage_days
        FROM inv.suppliers s
        LEFT JOIN inv.short_ship_events se ON se.supplier_id = s.supplier_id
        WHERE s.supplier_id = %s::uuid
        GROUP BY s.supplier_id
    """, [supplier_id], industry)
    if not rows:
        return {"available": True, "supplier": None}

    memos = query("""
        SELECT m.credit_memo_id, m.credit_memo_number, m.credit_quantity,
               m.credit_amount, m.short_reason, m.memo_status,
               m.claim_deadline, m.submitted_dt, m.resolved_dt,
               m.resolved_by, m.rejection_reason, m.product_id,
               p.name AS product_name, m.location_id, l.name AS location_name,
               m.created_at
        FROM inv.supplier_credit_memos m
        JOIN pos.products p ON p.product_id = m.product_id
        JOIN hr.locations l ON l.location_id = m.location_id
        WHERE m.supplier_id = %s::uuid
        ORDER BY m.created_at DESC, m.credit_memo_id
        LIMIT 500
    """, [supplier_id], industry)

    totals = query("""
        SELECT COUNT(*) AS memos,
               COUNT(*) FILTER (WHERE m.memo_status = 'paid') AS paid,
               COUNT(*) FILTER (WHERE m.memo_status = 'rejected') AS rejected,
               COUNT(*) FILTER (WHERE m.memo_status IN ('open','submitted'))
                   AS outstanding,
               COUNT(*) FILTER (WHERE m.memo_status = 'expired') AS expired,
               COALESCE(SUM(m.credit_amount)
                        FILTER (WHERE m.memo_status = 'paid'), 0) AS paid_amount,
               COALESCE(SUM(m.credit_amount)
                        FILTER (WHERE m.memo_status IN ('open','submitted')), 0)
                   AS outstanding_amount,
               -- Days to pay, over the claims that resolved. AVG ignores NULLs,
               -- so an unresolved claim never flatters the figure.
               ROUND(AVG(EXTRACT(EPOCH FROM (m.resolved_dt - m.submitted_dt))
                         / 86400.0)
                     FILTER (WHERE m.submitted_dt IS NOT NULL
                             AND m.resolved_dt IS NOT NULL)::numeric, 2)
                   AS avg_days_to_pay
        FROM inv.supplier_credit_memos m
        WHERE m.supplier_id = %s::uuid
    """, [supplier_id], industry)[0]

    return {"available": True, "supplier": rows[0], "credit_summary": totals,
            "credit_memos": memos}


@app.get("/{industry}/inventory/short-ship-events", tags=["Inventory"])
def inventory_short_ship_events(
    industry: str,
    supplier_id: Optional[str] = None,
    product_id: Optional[str] = None,
    location_id: Optional[str] = None,
    detected_source: Optional[str] = None,
    is_creditable: Optional[bool] = None,
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    limit: int = Query(500, le=5000),
    offset: int = 0,
):
    """
    Lines a vendor could not fill (t_57b1a1ab) — the inbound-shortage feed.

    The counterpart to `inv.stockout_events`: that table records what the SHOP
    could not sell because the shelf was empty, this one records what the
    VENDOR could not deliver. They are different events with different owners,
    and a mart that joined them would be measuring vendor fill rate against
    shelf availability — the whole point of separating them.

    `quantity_requested` / `quantity_picked` / `quantity_short` mirror the
    fulfillment line the event came from (asserted by harness check SEMA-15),
    and `short_value` is that shortfall priced at the same unit cost the
    receipt used for the goods that DID arrive.

    **Two independent time windows.** ``start_dt``/``end_dt`` bound the
    *business* time (``event_dt``) — when the short happened. ``created_after``/
    ``created_before`` bound the *ingest* time (``se.created_at``) — when the
    row was written, stamped by the same statement and never moved backwards.
    A backfill writes whole business days at one wall-clock instant, so a row
    inserted late for an earlier day sits below a watermark taken on
    ``event_dt`` and is unreachable through *every* business window. Measured
    on CT107 (2026-10-25): 2022 of 2022 rows carried a ``created_at`` date later
    than their ``event_dt`` date, max lag 27 days, and the watermark's own day
    returned 88 rows while the table held 2022 — which is why data-lab had to
    re-read 365 days per run to stay correct. ``created_after=<MAX(created_at)
    of the last load>`` is a complete delta (kanban t_70051ceb).
    """
    pool_for(industry)
    if not _has_vendor_tables(industry):
        return {"data": [], "total": 0, "limit": limit, "offset": offset,
                "available": False}
    filters, params = ["TRUE"], []
    if supplier_id:
        filters.append("se.supplier_id = %s::uuid")
        params.append(supplier_id)
    if product_id:
        filters.append("se.product_id = %s::uuid")
        params.append(product_id)
    if location_id:
        filters.append("se.location_id = %s::uuid")
        params.append(location_id)
    if detected_source:
        filters.append("se.detected_source = %s")
        params.append(detected_source)
    if is_creditable is not None:
        filters.append("se.is_creditable = %s")
        params.append(is_creditable)
    if start_dt:
        filters.append("se.event_dt >= %s")
        params.append(start_dt)
    if end_dt:
        filters.append("se.event_dt <= %s")
        params.append(end_dt)
    if created_after:
        filters.append("se.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("se.created_at <= %s"); params.append(created_before)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM inv.short_ship_events se "
                  f"WHERE {where}", params, industry)[0]["n"]
    rows = query(f"""
        SELECT se.short_ship_id, se.fulfillment_item_id, se.fulfillment_id,
               se.supplier_id, s.supplier_name, se.product_id,
               p.name AS product_name, p.category, se.location_id,
               l.name AS location_name, se.detected_source,
               se.quantity_requested, se.quantity_picked, se.quantity_short,
               se.unit_cost, se.short_value, se.promised_lead_time_days,
               se.realized_lead_time_days, se.is_creditable, se.event_dt,
               se.scenario_tag, se.created_at
        FROM inv.short_ship_events se
        JOIN inv.suppliers s ON s.supplier_id = se.supplier_id
        JOIN pos.products p ON p.product_id = se.product_id
        JOIN hr.locations l ON l.location_id = se.location_id
        WHERE {where}
        ORDER BY se.event_dt DESC, se.short_ship_id LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset,
            "available": True}


@app.get("/{industry}/inventory/supplier-credit-memos", tags=["Inventory"])
def inventory_supplier_credit_memos(
    industry: str,
    supplier_id: Optional[str] = None,
    product_id: Optional[str] = None,
    location_id: Optional[str] = None,
    memo_status: Optional[str] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    limit: int = Query(500, le=5000),
    offset: int = 0,
):
    """
    Credit claims against vendors, and whether they were paid (t_57b1a1ab).

    The lifecycle is open -> submitted -> paid | rejected, plus `expired` when the
    vendor's claim window closed before anyone filed and `written_off` when the
    store decided the paperwork was not worth it. `memo_status` is a real
    dimension here rather than a flag: "how long did this vendor take to pay,
    and did it ever" is the question a claims-aging mart exists to answer, and
    an unresolved claim is a real finding rather than a missing value.
    """
    pool_for(industry)
    if not _has_vendor_tables(industry):
        return {"data": [], "total": 0, "limit": limit, "offset": offset,
                "available": False}
    filters, params = ["TRUE"], []
    if supplier_id:
        filters.append("m.supplier_id = %s::uuid")
        params.append(supplier_id)
    if product_id:
        filters.append("m.product_id = %s::uuid")
        params.append(product_id)
    if location_id:
        filters.append("m.location_id = %s::uuid")
        params.append(location_id)
    if memo_status:
        filters.append("m.memo_status = %s")
        params.append(memo_status)
    if start_date:
        filters.append("m.created_at::date >= %s")
        params.append(start_date)
    if end_date:
        filters.append("m.created_at::date <= %s")
        params.append(end_date)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM inv.supplier_credit_memos m "
                  f"WHERE {where}", params, industry)[0]["n"]
    rows = query(f"""
        SELECT m.credit_memo_id, m.credit_memo_number, m.short_ship_id,
               m.supplier_id, s.supplier_name, m.product_id,
               p.name AS product_name, p.category, m.location_id,
               l.name AS location_name, m.credit_quantity, m.unit_cost,
               m.credit_amount, m.short_reason, m.memo_status,
               m.claim_deadline, m.submitted_dt, m.resolved_dt,
               m.resolved_by, m.rejection_reason, m.scenario_tag,
               m.created_at, m.updated_at
        FROM inv.supplier_credit_memos m
        JOIN inv.suppliers s ON s.supplier_id = m.supplier_id
        JOIN pos.products p ON p.product_id = m.product_id
        JOIN hr.locations l ON l.location_id = m.location_id
        WHERE {where}
        ORDER BY m.created_at DESC, m.credit_memo_id LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset,
            "available": True}


@app.get("/{industry}/inventory/dsd-deliveries", tags=["Inventory"])
def inventory_dsd_deliveries(
    industry: str,
    supplier_id: Optional[str] = None,
    location_id: Optional[str] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    limit: int = Query(500, le=5000),
    offset: int = 0,
):
    """
    Direct Store Delivery drops (t_57b1a1ab) — the vendor's own truck at the
    store.

    Deliberately NOT an `inv.receipts` row: a DSD pallet never rides on one of
    our `transport.loads` and never crosses a receiving dock, so modelling it as
    a receipt would double-count the goods (once on our truck, once on the
    vendor's). This route is the inbound channel for the perishable half of the
    catalogue, which otherwise arrived by a mechanism no table described.

    `scheduled_window` is served because the drop alone cannot answer the
    question the pair exists for. The vendor's promise lives on
    `inv.supplier_delivery_schedules.delivery_window_start` (this route's
    sibling serves it as `window_start`); the drop carries the window it was
    measured against, so a consumer can compute the arrival against it. Leaving
    the column out of this projection is not a display omission: the raw
    landzone is built FROM this payload, so the column is then absent from
    `raw_inv.dsd_deliveries` and "did the truck arrive inside its window" is
    unanswerable at every layer above (kanban t_120b25b0).

    **Two independent time windows.** ``start_date``/``end_date`` bound the
    *business* date (``delivery_date``) — the day the drop belongs to in the
    schedule. ``created_after``/``created_before`` bound the *ingest* time
    (``d.created_at``) — when the row was written, which for a backfill is one
    wall-clock instant covering many business days. data-lab watermarks on the
    latter, so without this pair a row inserted late for an earlier delivery
    day sat below the watermark and could not be fetched again by any
    ``start_date``/``end_date`` window (measured on CT107, 2026-10-25: 52 of 52
    drops, max lag 30 days). ``created_after=<MAX(created_at) of the last
    load>`` is a complete delta (kanban t_70051ceb).
    """
    pool_for(industry)
    if not _has_vendor_tables(industry):
        return {"data": [], "total": 0, "limit": limit, "offset": offset,
                "available": False}
    filters, params = ["TRUE"], []
    if supplier_id:
        filters.append("d.supplier_id = %s::uuid")
        params.append(supplier_id)
    if location_id:
        filters.append("d.location_id = %s::uuid")
        params.append(location_id)
    if start_date:
        filters.append("d.delivery_date >= %s")
        params.append(start_date)
    if end_date:
        filters.append("d.delivery_date <= %s")
        params.append(end_date)
    if created_after:
        filters.append("d.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("d.created_at <= %s"); params.append(created_before)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM inv.dsd_deliveries d "
                  f"WHERE {where}", params, industry)[0]["n"]
    rows = query(f"""
        SELECT d.dsd_delivery_id, d.schedule_id, d.supplier_id,
               s.supplier_name, d.location_id, l.name AS location_name,
               d.delivery_date, d.delivered_at, d.scheduled_window,
               d.total_units, d.total_value,
               d.line_count, d.created_at
        FROM inv.dsd_deliveries d
        JOIN inv.suppliers s ON s.supplier_id = d.supplier_id
        JOIN hr.locations l ON l.location_id = d.location_id
        WHERE {where}
        ORDER BY d.delivery_date DESC, d.dsd_delivery_id LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset,
            "available": True}


@app.get("/{industry}/inventory/dsd-delivery-items", tags=["Inventory"])
def inventory_dsd_delivery_items(
    industry: str,
    dsd_delivery_id: Optional[str] = None,
    supplier_id: Optional[str] = None,
    product_id: Optional[str] = None,
    location_id: Optional[str] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    limit: int = Query(500, le=5000),
    offset: int = 0,
):
    """
    DSD line items. `quantity_delivered = 0` is a MISSED drop, not a missing row:
    it is the record that makes the shortfall visible, which is why the column
    is CHECK (>= 0) rather than (> 0).

    **Two independent time windows**, and here the ingest window binds the
    ITEM's own clock: ``created_after``/``created_before`` filter
    ``i.created_at``, not the parent drop's. The line is the row data-lab
    watermarks, and it has its own ``created_at`` (``DEFAULT NOW()``, written by
    the same statement), so a line inserted late for an earlier delivery day is
    reachable even when its parent was written in an earlier batch.
    ``start_date``/``end_date`` keep their business meaning — the parent's
    ``delivery_date`` — and the two windows compose as independent filters
    (kanban t_70051ceb).
    """
    pool_for(industry)
    if not _has_vendor_tables(industry):
        return {"data": [], "total": 0, "limit": limit, "offset": offset,
                "available": False}
    filters, params = ["TRUE"], []
    if dsd_delivery_id:
        filters.append("i.dsd_delivery_id = %s::uuid")
        params.append(dsd_delivery_id)
    if supplier_id:
        filters.append("d.supplier_id = %s::uuid")
        params.append(supplier_id)
    if product_id:
        filters.append("i.product_id = %s::uuid")
        params.append(product_id)
    if location_id:
        filters.append("d.location_id = %s::uuid")
        params.append(location_id)
    if start_date:
        filters.append("d.delivery_date >= %s")
        params.append(start_date)
    if end_date:
        filters.append("d.delivery_date <= %s")
        params.append(end_date)
    if created_after:
        filters.append("i.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("i.created_at <= %s"); params.append(created_before)
    where = " AND ".join(filters)
    total = query(f"""
        SELECT COUNT(*) AS n
        FROM inv.dsd_delivery_items i
        JOIN inv.dsd_deliveries d ON d.dsd_delivery_id = i.dsd_delivery_id
        WHERE {where}
    """, params, industry)[0]["n"]
    rows = query(f"""
        SELECT i.dsd_item_id, i.dsd_delivery_id, d.supplier_id,
               s.supplier_name, d.location_id, l.name AS location_name,
               d.delivery_date, i.product_id, p.name AS product_name,
               p.category, i.quantity_delivered, i.unit_cost, i.line_total,
               i.created_at
        FROM inv.dsd_delivery_items i
        JOIN inv.dsd_deliveries d ON d.dsd_delivery_id = i.dsd_delivery_id
        JOIN inv.suppliers s ON s.supplier_id = d.supplier_id
        JOIN pos.products p ON p.product_id = i.product_id
        JOIN hr.locations l ON l.location_id = d.location_id
        WHERE {where}
        ORDER BY d.delivery_date DESC, i.dsd_delivery_id, i.dsd_item_id
        LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset,
            "available": True}


@app.get("/{industry}/inventory/supplier-delivery-schedules", tags=["Inventory"])
def inventory_supplier_delivery_schedules(
    industry: str,
    supplier_id: Optional[str] = None,
    location_id: Optional[str] = None,
    limit: int = Query(500, le=5000),
    offset: int = 0,
):
    """
    When each DSD vendor visits each store (t_57b1a1ab) — the commitment a
    delivery's on-time rate is measured against.

    `delivery_weekday` is 0..6 with Monday = 0, matching Python's
    `datetime.weekday()` (harness check SEMA-26 asserts a delivery only lands on
    a weekday its schedule actually visits).
    """
    pool_for(industry)
    if not _has_vendor_tables(industry):
        return {"data": [], "total": 0, "limit": limit, "offset": offset,
                "available": False}
    filters, params = ["TRUE"], []
    if supplier_id:
        filters.append("ds.supplier_id = %s::uuid")
        params.append(supplier_id)
    if location_id:
        filters.append("ds.location_id = %s::uuid")
        params.append(location_id)
    where = " AND ".join(filters)
    total = query(f"""
        SELECT COUNT(*) AS n FROM inv.supplier_delivery_schedules ds
        WHERE {where}
    """, params, industry)[0]["n"]
    rows = query(f"""
        SELECT ds.schedule_id, ds.supplier_id, s.supplier_name, s.supplier_code,
               ds.location_id, l.name AS location_name, ds.delivery_weekday,
               TO_CHAR(ds.delivery_window_start, 'HH24:MI') AS window_start,
               TO_CHAR(ds.delivery_window_end, 'HH24:MI') AS window_end,
               ds.is_active, ds.created_at
        FROM inv.supplier_delivery_schedules ds
        JOIN inv.suppliers s ON s.supplier_id = ds.supplier_id
        JOIN hr.locations l ON l.location_id = ds.location_id
        WHERE {where}
        ORDER BY s.supplier_name, l.name, ds.delivery_weekday, ds.schedule_id
        LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset,
            "available": True}


@app.get("/{industry}/inventory/sku-demand-daily", tags=["Inventory"])
def inventory_sku_demand_daily(
    industry: str,
    location_id: Optional[str] = None,
    product_id: Optional[str] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    limit: int = Query(500, le=5000),
    offset: int = 0,
):
    """Per store-SKU-day requested / fulfilled / lost totals (t_959cd040).

    The replenishment input: `ordering.check_and_create_orders` sizes a reorder
    from `requested_units` over the configured window plus the safety fraction,
    which is what finally gives `restock_threshold_pct` an effect.

    `requested_units = fulfilled_units + lost_units` by construction (enforced by
    a CHECK on the table and asserted by harness check SEMA-13).
    """
    pool_for(industry)
    if not _has_stockout_tables(industry):
        return {"data": [], "total": 0, "limit": limit, "offset": offset,
                "available": False}
    filters, params = ["TRUE"], []
    if location_id:
        filters.append("sd.location_id = %s::uuid")
        params.append(location_id)
    if product_id:
        filters.append("sd.product_id = %s::uuid")
        params.append(product_id)
    if start_date:
        filters.append("sd.demand_date >= %s")
        params.append(start_date)
    if end_date:
        filters.append("sd.demand_date <= %s")
        params.append(end_date)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM inv.sku_demand_daily sd "
                  f"WHERE {where}", params, industry)[0]["n"]
    rows = query(f"""
        SELECT sd.location_id, l.name AS location_name, sd.product_id,
               p.name AS product_name, p.category, sd.demand_date,
               sd.requested_units, sd.fulfilled_units, sd.lost_units,
               sd.lost_value, sd.line_count, sd.last_updated
        FROM inv.sku_demand_daily sd
        JOIN pos.products p ON p.product_id = sd.product_id
        JOIN hr.locations l ON l.location_id = sd.location_id
        WHERE {where}
        ORDER BY sd.demand_date DESC, sd.location_id, sd.product_id
        LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset,
            "available": True}


@app.get("/{industry}/inventory/receipts", tags=["Inventory"])
def inventory_receipts(
    industry: str,
    location_id: Optional[str] = None,
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    limit: int = Query(200, le=1000),
    offset: int = 0,
):
    """Receipt headers, newest first, paged and counted (t_2ab8e903).

    This was the one receipt-shaped route a client could not page: it took
    `limit` (capped at 1000), declared no `offset`, and answered with a bare JSON
    array — no `total` — so a window holding 6,804 receipts and its first 1,000
    rows were the same answer. data-lab landed that page as the whole 32-day
    window and left ~297,000 `receipt_items` rows orphaned on the
    `receipt_items → receipts` edge on every nightly load (data-lab t_6b215e70).
    It now returns the `{data, total, limit, offset}` envelope its siblings
    (`/inventory/receipt-items`, `/inventory/products`) already use.

    `total` counts RECEIPTS, not joined rows: the row query LEFT JOINs
    `inv.receipt_items` to compute `line_items` and groups by `r.receipt_id`, so a
    receipt with 40 lines is still one row — and the count itself needs no join.

    The `ORDER BY` ends on `r.receipt_id` (t_d7892e10): `received_dt` is not
    unique — on the test data dir all 7,232 receipts share their timestamp with
    at least one other across 85 distinct values, and one day holds 711 of them
    — so every page boundary falls inside a tie cluster, and a cluster straddling
    a boundary can hand one row to two pages and another to none while `total`
    still matches.

    Payload-shape change: the bare list is gone. data-lab's loader accepts either
    shape (`data if isinstance(data, list) else data["data"]`) and uses `total`,
    when present, to prove a load complete; the UI's table loader already unwraps
    an envelope.
    """
    pool_for(industry)
    filters, params = ["TRUE"], []
    if location_id:
        filters.append("r.location_id = %s::uuid")
        params.append(location_id)
    if start_dt:
        filters.append("r.received_dt >= %s")
        params.append(start_dt)
    if end_dt:
        filters.append("r.received_dt <= %s")
        params.append(end_dt)
    where = " AND ".join(filters)
    # One row per receipt, so the count is of receipts and needs no join.
    total = query(f"SELECT COUNT(*) AS n FROM inv.receipts r WHERE {where}",
                  params, industry)[0]["n"]
    # `r.load_id` is the receipt → `transport.loads` edge, and only grocery's
    # schema declares it: `gas-station/generator/schema.sql` and
    # `base/db/init.sql` define `inv.receipts` without it (gas-station has no
    # `transport` schema at all).
    # This SQL is shared, so naming it unconditionally was a parse-time `42703`
    # — HTTP 500 on every gas-station data dir, not an empty column
    # (t_04e1e8be). Absent columns are omitted from the payload rather than
    # returned as NULL: the key set IS data-lab's `raw_inv.receipts` shape.
    load_id = ("r.load_id, " if _has_column(industry, "inv", "receipts", "load_id")
               else "")
    rows = query(f"""
        SELECT r.receipt_id, {load_id}r.location_id, r.received_dt, r.supplier_name,
               r.po_number, r.total_cost,
               COUNT(ri.receipt_item_id) AS line_items
        FROM inv.receipts r
        LEFT JOIN inv.receipt_items ri ON ri.receipt_id = r.receipt_id
        WHERE {where}
        GROUP BY r.receipt_id
        ORDER BY r.received_dt DESC, r.receipt_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/{industry}/inventory/products", tags=["Inventory"])
def inventory_products(industry: str, limit: int = Query(500, le=2000), offset: int = 0):
    pool_for(industry)
    total = query("SELECT COUNT(*) AS n FROM inv.products ip", [], industry)[0]["n"]
    # `supplier_id` is the product's real vendor key (FK to inv.suppliers, written by
    # the generator in the same statement as the denormalised `supplier_name`). It is
    # projected because this payload IS the raw landzone's schema: data-lab's
    # `_ensure_table` builds `raw_inv.products` from these keys, so a column missing
    # here does not exist downstream however clearly `schema.sql` declares it — and
    # `mart_vendor_performance.product_count` is keyed on it (kanban t_ed802fa6).
    #
    # ...but only where the data dir HAS the vendor layer. `inv.suppliers` and
    # `inv.products.supplier_id` are grocery's: `gas-station/generator/schema.sql`,
    # `base/db/init.sql` and `base/db/grocery/03_grocery_schema.sql` define the same table
    # without either, and this SQL is shared by every industry, so naming the column
    # unconditionally answered HTTP 500 `42703` on a gas-station data dir
    # (kanban t_04e1e8be). The key is omitted there, not NULLed — data-lab builds
    # `raw_inv.products` from the payload's keys.
    supplier_id = ("ip.supplier_id, "
                   if _has_column(industry, "inv", "products", "supplier_id") else "")
    # `supplier_assigned_at` is when this product's CURRENT vendor was installed
    # (t_b6a60132) — the seam SEMA-14 and SEMA-30 scope their history to
    # (t_6dde0c4a). Projected so the raw landzone carries it and data-lab's dbt
    # mirror of SEMA-30 can scope to the same epoch instead of a dated floor.
    # Guarded like `supplier_id`: only grocery's schema declares the vendor layer.
    supplier_assigned_at = (
        "ip.supplier_assigned_at, "
        if _has_column(industry, "inv", "products", "supplier_assigned_at") else "")
    rows = query(f"""
        SELECT ip.inv_product_id, ip.product_id, p.name AS product_name,
               p.category, p.sku, ip.reorder_point, ip.reorder_qty,
               ip.unit_of_measure, {supplier_id}ip.supplier_name,
               {supplier_assigned_at}ip.lead_time_days
        FROM inv.products ip
        JOIN pos.products p ON p.product_id = ip.product_id
        ORDER BY p.category, p.name, ip.inv_product_id LIMIT %s OFFSET %s
    """, [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/{industry}/inventory/receipt-items", tags=["Inventory"])
def inventory_receipt_items(
    industry: str,
    receipt_id: Optional[str] = None,
    location_id: Optional[str] = None,
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    limit: int = Query(500, le=2000),
    offset: int = 0,
):
    pool_for(industry)
    filters, params = ["TRUE"], []
    if receipt_id:
        filters.append("ri.receipt_id = %s::uuid")
        params.append(receipt_id)
    if location_id:
        filters.append("r.location_id = %s::uuid")
        params.append(location_id)
    if start_dt:
        filters.append("r.received_dt >= %s")
        params.append(start_dt)
    if end_dt:
        filters.append("r.received_dt <= %s")
        params.append(end_dt)
    where = " AND ".join(filters)
    total = query(f"""
        SELECT COUNT(*) AS n FROM inv.receipt_items ri
        JOIN inv.receipts r ON r.receipt_id = ri.receipt_id WHERE {where}
    """, params, industry)[0]["n"]
    rows = query(f"""
        SELECT ri.receipt_item_id, ri.receipt_id, ri.product_id,
               p.name AS product_name, p.category,
               ri.quantity, ri.unit_cost, ri.line_total,
               r.received_dt, r.supplier_name, r.location_id
        FROM inv.receipt_items ri
        JOIN inv.receipts r ON r.receipt_id = ri.receipt_id
        JOIN pos.products p ON p.product_id = ri.product_id
        WHERE {where}
        ORDER BY r.received_dt DESC, ri.receipt_item_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], industry)
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Shared: Stats
# ---------------------------------------------------------------------------

# The ledger route's page size when the caller asks for none. The old route's
# `last_n_ticks` default was 100, and a bare GET must keep returning the same 100 rows
# rather than silently switching to a different default (t_ac80c514).
DEFAULT_PAGE_SIZE = 100


@app.get("/{industry}/stats/generation", tags=["Stats"])
def stats_generation(
    industry: str,
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    limit: Optional[int] = Query(None, le=5000),
    offset: int = 0,
    last_n_ticks: Optional[int] = Query(None, le=5000),
):
    """The per-tick generation ledger — paged, and windowed on both clocks (t_ac80c514).

    This is the relation a consumer asks when a sales dip needs explaining: *was the
    generator down, paused, or running under a scenario regime when these rows were
    written?* It used to answer `last_n_ticks` capped at 1000 with no offset and no
    window, so the newest-1000 slice was all the route could ever serve against a
    relation that holds tens of thousands of rows (`last_n_ticks=2000` → 422). A bounded
    mirror was the only design left to a consumer.

    **Two windows, because the two clocks answer different questions.**

    ``start_dt``/``end_dt`` bound ``simulation_dt`` — *business* time, the hour the tick
    simulated. A backfill backdates it (a whole day written at one instant), so this is
    the right window for analysis and the wrong one for a delta load.

    ``created_after``/``created_before`` bound ``recorded_at`` — the *insert* clock,
    ``DEFAULT NOW()``, written by the same statement as the row and monotone. That makes
    ``created_after=<MAX(recorded_at) of the last load>`` a complete delta, exactly as on
    the transactions and returns routes (t_6d2ebc52, t_5d2e2ab0).

    Both windows are optional and independent, and either side of a window may be given
    on its own.

    **Pagination ends on the primary key.** ``recorded_at`` alone is not a total order —
    realtime ticks and backfilled rows can share a stamp — and a tie cluster straddling a
    page boundary is returned twice or never while ``total`` still matches (t_d7892e10).

    ``last_n_ticks`` is kept for existing readers (the UI dashboard and data-lab's
    readiness sensor both pass it) and now means the page size rather than the ceiling on
    the relation, so ``limit``/``offset`` can walk past it. Passing it *and* a different
    ``limit`` is a 400 rather than a silent preference.
    """
    pool_for(industry)
    # Both page sizes are optional so that "was limit actually given?" is answerable.
    # With `limit` defaulted to a number, a caller passing only `last_n_ticks` (the UI
    # dashboard and data-lab's readiness sensor both do) would trip the conflict check
    # against a default it never asked for. Resolve to the old default when neither is
    # given, so a bare GET still returns the newest 100 rows it always did.
    if last_n_ticks is not None and limit is not None and last_n_ticks != limit:
        raise HTTPException(
            400,
            f"last_n_ticks={last_n_ticks} conflicts with limit={limit}; pass one or the other",
        )
    page_size = next(n for n in (limit, last_n_ticks, DEFAULT_PAGE_SIZE) if n is not None)

    if industry == "support":
        select = ("stat_id, recorded_at, tickets_generated, calls_generated, "
                  "chat_sessions_generated, surveys_generated, scenario_tag, "
                  "simulation_dt, wall_clock_ms")
    elif industry == "grocery":
        select = ("stat_id, recorded_at, pos_transactions_generated, "
                  "timeclock_events_generated, orders_generated, scenario_tag, "
                  "simulation_dt, wall_clock_ms")
    else:
        select = ("stat_id, recorded_at, pos_transactions_generated, "
                  "fuel_transactions_generated, inventory_receipts_generated, "
                  "scenario_tag, simulation_dt, wall_clock_ms")

    filters, params = ["TRUE"], []
    if start_dt:
        filters.append("simulation_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("simulation_dt <= %s"); params.append(end_dt)
    if created_after:
        filters.append("recorded_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("recorded_at <= %s"); params.append(created_before)
    where = " AND ".join(filters)

    total = query(f"SELECT COUNT(*) AS n FROM control.generation_stats WHERE {where}",
                  params, industry)[0]["n"]

    rows = query(f"""
        SELECT {select}
        FROM control.generation_stats WHERE {where}
        ORDER BY recorded_at DESC, stat_id DESC LIMIT %s OFFSET %s
    """, params + [page_size, offset], industry)
    return {"data": rows, "total": total, "limit": page_size, "offset": offset}


@app.get("/{industry}/stats/range", tags=["Stats"])
def stats_range(
    industry: str,
    recorded_after: Optional[datetime] = None,
    recorded_before: Optional[datetime] = None,
    interval: str = Query("hour", pattern="^(minute|hour|day)$"),
    include_ticks: bool = False,
):
    """
    Tick statistics over a time RANGE, bucketed by `interval` — the tick history the card
    was missing.

    `/stats/generation` answers "what did the last N ticks do", which is a *recency* window:
    `last_n_ticks` is bounded at 1000 and it always ends now. That cannot answer the
    questions a dashboard or a postmortem actually asks — how many transactions did the
    generator produce on Tuesday, what did tick latency look like across the 30-day backfill,
    did volume collapse after a config change at 14:00. So this takes a window and
    aggregates, instead of returning raw rows.

    **The window is `recorded_after`/`recorded_before`, and it means `recorded_at`.** Both
    routes on this relation spell the two clocks the same way (t_ac80c514): `start_dt`/
    `end_dt` always bound `simulation_dt`, the *business* hour a tick simulated, and
    `recorded_after`/`recorded_before` (or `created_after`/`created_before` on
    `/stats/generation`) always bound `recorded_at`, the wall clock the tick finished.
    Two adjacent routes may not spell one clock two ways, and a bare `start`/`end` here
    would have read as business time to anyone who had used the other route.

    This route buckets on `recorded_at` because that is the axis an operator reads a
    timeline on: `simulation_dt` runs *ahead* of wall clock in realtime (a 30 s tick
    simulates 15 min), so bucketing on it drops realtime ticks into future buckets.

    Defaults to the last 24 hours when no window is given, so the route is useful with no
    parameters at all.

    `include_ticks=true` additionally returns the raw per-tick rows in the window,
    capped, for when the aggregates are not the resolution needed. Without it the response
    is one row per bucket, so a 30-day `minute` request cannot return unbounded rows.
    """
    pool_for(industry)
    now = datetime.now()
    start = recorded_after or (now - timedelta(hours=24))
    end = recorded_before or now
    if end < start:
        raise HTTPException(
            400,
            f"recorded_before ({end}) is before recorded_after ({start})",
        )

    trunc = {"minute": "minute", "hour": "hour", "day": "day"}[interval]
    metrics = {
        "support": [
            "tickets_generated", "calls_generated",
            "chat_sessions_generated", "surveys_generated",
        ],
        "grocery": [
            "pos_transactions_generated", "timeclock_events_generated",
            "orders_generated",
        ],
    }.get(industry, [
        "pos_transactions_generated", "fuel_transactions_generated",
        "inventory_receipts_generated",
    ])

    sums = ",\n                   ".join(
        f"COALESCE(SUM({column}), 0) AS {column.replace('_generated', '')}"
        for column in metrics
    )
    buckets = query(f"""
        SELECT DATE_TRUNC('{trunc}', recorded_at) AS bucket,
               COUNT(*)                           AS ticks,
               {sums},
               ROUND(AVG(wall_clock_ms)::numeric, 2) AS avg_wall_clock_ms,
               MAX(wall_clock_ms)                 AS max_wall_clock_ms
        FROM control.generation_stats
        WHERE recorded_at >= %s AND recorded_at <= %s
        GROUP BY 1 ORDER BY 1
    """, [start, end], industry)

    totals = query(f"""
        SELECT COUNT(*) AS ticks,
               {sums},
               ROUND(AVG(wall_clock_ms)::numeric, 2) AS avg_wall_clock_ms,
               MIN(recorded_at) AS first_tick,
               MAX(recorded_at) AS last_tick
        FROM control.generation_stats
        WHERE recorded_at >= %s AND recorded_at <= %s
    """, [start, end], industry)[0]

    payload: Dict[str, Any] = {
        "industry": industry,
        "recorded_after": start.isoformat(),
        "recorded_before": end.isoformat(),
        "interval": interval,
        "buckets": buckets,
        "totals": totals,
    }

    if include_ticks:
        select = ", ".join(metrics)
        payload["ticks"] = query(f"""
            SELECT stat_id, recorded_at, simulation_dt, {select},
                   scenario_tag, wall_clock_ms
            FROM control.generation_stats
            WHERE recorded_at >= %s AND recorded_at <= %s
            ORDER BY recorded_at LIMIT %s
        """, [start, end, 5000], industry)
    return payload


@app.get("/{industry}/stats/today", tags=["Stats"])
def stats_today(industry: str):
    pool_for(industry)
    if industry == "support":
        return query("""
            SELECT
                COALESCE(SUM(tickets_generated), 0)         AS tickets,
                COALESCE(SUM(calls_generated), 0)           AS calls,
                COALESCE(SUM(chat_sessions_generated), 0)   AS chats,
                COALESCE(SUM(surveys_generated), 0)         AS surveys,
                COUNT(*) AS ticks,
                MIN(recorded_at) AS first_tick,
                MAX(recorded_at) AS last_tick
            FROM control.generation_stats
            WHERE recorded_at >= CURRENT_DATE
        """, None, industry)[0]
    if industry == "grocery":
        return query("""
            SELECT
                COALESCE(SUM(pos_transactions_generated), 0)  AS pos_transactions,
                COALESCE(SUM(timeclock_events_generated), 0)  AS timeclock_events,
                COALESCE(SUM(orders_generated), 0)            AS orders,
                COUNT(*) AS ticks,
                MIN(recorded_at) AS first_tick,
                MAX(recorded_at) AS last_tick
            FROM control.generation_stats
            WHERE recorded_at >= CURRENT_DATE
        """, None, industry)[0]
    return query("""
        SELECT
            COALESCE(SUM(pos_transactions_generated), 0)   AS pos_transactions,
            COALESCE(SUM(fuel_transactions_generated), 0)  AS fuel_transactions,
            COALESCE(SUM(inventory_receipts_generated), 0) AS inventory_receipts,
            COUNT(*) AS ticks,
            MIN(recorded_at) AS first_tick,
            MAX(recorded_at) AS last_tick
        FROM control.generation_stats
        WHERE recorded_at >= CURRENT_DATE
    """, None, industry)[0]


# ---------------------------------------------------------------------------
# Grocery only: HR Schedules
# ---------------------------------------------------------------------------

@app.get("/grocery/hr/schedules", tags=["Grocery — HR"])
def hr_schedules(
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    location_id: Optional[str] = None,
    employee_id: Optional[str] = None,
    status: Optional[str] = None,
    limit: int = Query(2000, le=10000),
    offset: int = 0,
):
    filters, params = ["TRUE"], []
    if start_date:
        filters.append("scheduled_date >= %s")
        params.append(start_date)
    if end_date:
        filters.append("scheduled_date <= %s")
        params.append(end_date)
    if location_id:
        filters.append("location_id = %s::uuid")
        params.append(location_id)
    if employee_id:
        filters.append("employee_id = %s::uuid")
        params.append(employee_id)
    if status:
        filters.append("status = %s")
        params.append(status)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM hr.schedules WHERE {where}", params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT schedule_id, location_id, employee_id, scheduled_date,
               department, shift_start, shift_end, status, created_at
        FROM hr.schedules WHERE {where}
        ORDER BY scheduled_date DESC, location_id, schedule_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Grocery only: Loyalty Point Transactions
# ---------------------------------------------------------------------------

@app.get("/grocery/pos/loyalty-point-transactions", tags=["Grocery — POS"])
def loyalty_point_transactions(
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    member_id: Optional[str] = None,
    limit: int = Query(2000, le=10000),
    offset: int = 0,
):
    filters, params = ["TRUE"], []
    if start_dt:
        filters.append("created_at >= %s")
        params.append(start_dt)
    if end_dt:
        filters.append("created_at <= %s")
        params.append(end_dt)
    if member_id:
        filters.append("member_id = %s::uuid")
        params.append(member_id)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM pos.loyalty_point_transactions WHERE {where}", params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT pt_id, member_id, transaction_id, points_earned, points_redeemed,
               reason, balance_after, created_at
        FROM pos.loyalty_point_transactions WHERE {where}
        ORDER BY created_at DESC, pt_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Grocery only: Shrinkage Events
# ---------------------------------------------------------------------------

@app.get("/grocery/inventory/shrinkage-events", tags=["Grocery — Inventory"])
def inventory_shrinkage_events(
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    location_id: Optional[str] = None,
    reason: Optional[str] = None,
    limit: int = Query(2000, le=10000),
    offset: int = 0,
):
    filters, params = ["TRUE"], []
    if start_dt:
        filters.append("recorded_at >= %s")
        params.append(start_dt)
    if end_dt:
        filters.append("recorded_at <= %s")
        params.append(end_dt)
    if location_id:
        filters.append("location_id = %s::uuid")
        params.append(location_id)
    if reason:
        filters.append("reason = %s")
        params.append(reason)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM inv.shrinkage_events WHERE {where}", params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT shrinkage_id, product_id, location_id, quantity, reason,
               estimated_cost, recorded_at, recorded_by
        FROM inv.shrinkage_events WHERE {where}
        ORDER BY recorded_at DESC, shrinkage_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Grocery only: Pricing
# ---------------------------------------------------------------------------

@app.get("/grocery/pricing/weekly-ads", tags=["Grocery — Pricing"])
def pricing_weekly_ads(limit: int = Query(500, le=2000), offset: int = 0):
    total = query("SELECT COUNT(*) AS n FROM pricing.weekly_ads", None, "grocery")[0]["n"]
    rows = query("""
        SELECT ad_id, ad_name, start_date, end_date, created_at
        FROM pricing.weekly_ads
        ORDER BY start_date DESC, ad_id DESC LIMIT %s OFFSET %s
    """, [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/grocery/pricing/ad-items", tags=["Grocery — Pricing"])
def pricing_ad_items(
    ad_id: Optional[str] = None,
    limit: int = Query(2000, le=10000),
    offset: int = 0,
):
    filters, params = ["TRUE"], []
    if ad_id:
        filters.append("ad_id = %s::uuid")
        params.append(ad_id)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM pricing.ad_items WHERE {where}", params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT ad_item_id, ad_id, product_id, promoted_price, discount_pct, created_at
        FROM pricing.ad_items WHERE {where}
        ORDER BY ad_id, product_id, ad_item_id LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Grocery only: Ordering items
# ---------------------------------------------------------------------------

@app.get("/grocery/ordering/order-items", tags=["Grocery — Ordering"])
def ordering_order_items(
    order_id: Optional[str] = None,
    limit: int = Query(2000, le=10000),
    offset: int = 0,
):
    filters, params = ["TRUE"], []
    if order_id:
        filters.append("order_id = %s::uuid")
        params.append(order_id)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM ordering.store_order_items WHERE {where}", params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT item_id, order_id, product_id, quantity_requested, quantity_approved, notes
        FROM ordering.store_order_items WHERE {where}
        ORDER BY order_id, item_id LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Grocery only: Fulfillment items
# ---------------------------------------------------------------------------

@app.get("/grocery/fulfillment/items", tags=["Grocery — Fulfillment"])
def fulfillment_items(
    fulfillment_id: Optional[str] = None,
    limit: int = Query(2000, le=10000),
    offset: int = 0,
):
    filters, params = ["TRUE"], []
    if fulfillment_id:
        filters.append("fulfillment_id = %s::uuid")
        params.append(fulfillment_id)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM fulfillment.items WHERE {where}", params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT item_id, fulfillment_id, product_id, quantity_requested,
               quantity_picked, pick_status
        FROM fulfillment.items WHERE {where}
        ORDER BY fulfillment_id, item_id LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Grocery only: Transport load items
# ---------------------------------------------------------------------------

@app.get("/grocery/transport/load-items", tags=["Grocery — Transport"])
def transport_load_items(
    load_id: Optional[str] = None,
    limit: int = Query(2000, le=10000),
    offset: int = 0,
):
    filters, params = ["TRUE"], []
    if load_id:
        filters.append("load_id = %s::uuid")
        params.append(load_id)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM transport.load_items WHERE {where}", params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT item_id, load_id, fulfillment_id, store_order_id
        FROM transport.load_items WHERE {where}
        ORDER BY load_id, item_id LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Stats
# ---------------------------------------------------------------------------

@app.get("/{industry}/stats/backfill-progress", tags=["Stats"])
def stats_backfill_progress(industry: str):
    pool_for(industry)
    state = query("""
        SELECT mode, backfill_start_date, backfill_end_date, backfill_current_date
        FROM control.generator_state WHERE state_id = 1
    """, None, industry)[0]
    if state["mode"] != "backfill" or not state["backfill_start_date"]:
        return {"in_progress": False}
    start = state["backfill_start_date"]
    end = state["backfill_end_date"]
    current = state["backfill_current_date"] or start
    total_days = max(1, (end - start).days)
    done_days = (current - start).days
    pct = round(done_days / total_days * 100, 1)
    return {
        "in_progress": True,
        "start": str(start),
        "end": str(end),
        "current": str(current),
        "pct_complete": pct,
        "days_remaining": total_days - done_days,
    }


@app.get("/{industry}/stats/recent", tags=["Stats"])
def stats_recent(industry: str, minutes: int = Query(60, ge=1, le=1440)):
    pool_for(industry)
    if industry == "support":
        rows = query("""
            SELECT
                COALESCE(SUM(tickets_generated), 0)         AS tickets,
                COALESCE(SUM(calls_generated), 0)           AS calls,
                COALESCE(SUM(chat_sessions_generated), 0)   AS chats,
                COALESCE(SUM(surveys_generated), 0)         AS surveys,
                COUNT(*)                                    AS ticks,
                MIN(recorded_at)                            AS first_tick_at,
                MAX(recorded_at)                            AS last_tick_at,
                ARRAY_AGG(DISTINCT scenario_tag) FILTER (WHERE scenario_tag IS NOT NULL) AS scenario_tags
            FROM control.generation_stats
            WHERE recorded_at >= NOW() - (%s * INTERVAL '1 minute')
        """, [minutes], industry)
        result = rows[0]
        result["window_minutes"] = minutes
        result["recent_tickets"] = query("""
            SELECT t.ticket_id, t.ticket_number, t.subject, t.status, t.priority,
                   t.channel, q.name AS queue, t.created_dt
            FROM support.tickets t
            JOIN support.queues q ON q.queue_id = t.queue_id
            WHERE t.created_dt >= NOW() - (%s * INTERVAL '1 minute')
            ORDER BY t.created_dt DESC LIMIT 20
        """, [minutes], industry)
        return result
    rows = query("""
        SELECT
            COALESCE(SUM(pos_transactions_generated), 0)  AS pos_transactions,
            COALESCE(SUM(timeclock_events_generated), 0)  AS timeclock_events,
            COALESCE(SUM(orders_generated), 0)            AS orders,
            COUNT(*)                                      AS ticks,
            MIN(recorded_at)                              AS first_tick_at,
            MAX(recorded_at)                              AS last_tick_at,
            ARRAY_AGG(DISTINCT scenario_tag) FILTER (WHERE scenario_tag IS NOT NULL) AS scenario_tags
        FROM control.generation_stats
        WHERE recorded_at >= NOW() - (%s * INTERVAL '1 minute')
    """, [minutes], industry)
    result = rows[0]
    result["window_minutes"] = minutes

    if industry == "grocery":
        txn_rows = query("""
            SELECT t.transaction_id, l.name AS store, t.transaction_dt,
                   t.total, t.payment_method, t.scenario_tag
            FROM pos.transactions t
            JOIN hr.locations l ON l.location_id = t.location_id
            WHERE t.transaction_dt >= NOW() - (%s * INTERVAL '1 minute')
            ORDER BY t.transaction_dt DESC LIMIT 20
        """, [minutes], industry)
        result["recent_transactions"] = txn_rows
    return result


# ---------------------------------------------------------------------------
# Stats — Data distributions
# ---------------------------------------------------------------------------

@app.get("/{industry}/stats/distributions", tags=["Stats"])
def stats_distributions(industry: str, days: int = Query(30, ge=1, le=365)):
    """
    Returns record-count distributions grouped by day and key classification
    columns for the given look-back window (default 30 days).
    """
    pool_for(industry)

    if industry == "support":
        return _support_distributions(days)

    result: Dict[str, Any] = {}

    # Transactions per day
    result["transactions_by_day"] = query("""
        SELECT DATE_TRUNC('day', transaction_dt)::date AS day,
               COUNT(*)                               AS transaction_count,
               ROUND(SUM(total)::numeric, 2)          AS total_revenue
        FROM pos.transactions
        WHERE transaction_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s
        GROUP BY 1 ORDER BY 1
    """, [days], industry)

    # Transactions by store
    result["transactions_by_store"] = query("""
        SELECT l.name AS store_name,
               COUNT(*) AS transaction_count,
               ROUND(SUM(t.total)::numeric, 2) AS total_revenue
        FROM pos.transactions t
        JOIN hr.locations l ON l.location_id = t.location_id
        WHERE t.transaction_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s
        GROUP BY l.name ORDER BY 2 DESC
    """, [days], industry)

    # Transactions by scenario tag
    result["transactions_by_scenario"] = query("""
        SELECT COALESCE(scenario_tag, 'normal') AS scenario_tag,
               COUNT(*) AS transaction_count
        FROM pos.transactions
        WHERE transaction_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s
        GROUP BY 1 ORDER BY 2 DESC
    """, [days], industry)

    # Transactions by payment method
    result["transactions_by_payment"] = query("""
        SELECT payment_method, COUNT(*) AS transaction_count
        FROM pos.transactions
        WHERE transaction_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s
        GROUP BY 1 ORDER BY 2 DESC
    """, [days], industry)

    # Employees by department (current active)
    result["employees_by_department"] = query("""
        SELECT department, COUNT(*) AS employee_count
        FROM hr.employees
        WHERE status = 'active'
        GROUP BY 1 ORDER BY 2 DESC
    """, None, industry)

    if industry == "grocery":
        # Timeclock events per day
        result["timeclock_by_day"] = query("""
            SELECT DATE_TRUNC('day', event_dt)::date AS day,
                   COUNT(*) AS event_count
            FROM timeclock.events
            WHERE event_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s
            GROUP BY 1 ORDER BY 1
        """, [days], industry)

        # Timeclock by event type
        result["timeclock_by_type"] = query("""
            SELECT event_type, COUNT(*) AS event_count
            FROM timeclock.events
            WHERE event_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s
            GROUP BY 1 ORDER BY 2 DESC
        """, [days], industry)

        # Store orders per day
        result["orders_by_day"] = query("""
            SELECT DATE_TRUNC('day', order_dt)::date AS day,
                   COUNT(*) AS order_count
            FROM ordering.store_orders
            WHERE order_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s
            GROUP BY 1 ORDER BY 1
        """, [days], industry)

        # Orders by status
        result["orders_by_status"] = query("""
            SELECT status, COUNT(*) AS order_count
            FROM ordering.store_orders
            WHERE order_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s
            GROUP BY 1 ORDER BY 2 DESC
        """, [days], industry)

        # Products by department (active)
        result["products_by_department"] = query("""
            SELECT d.name AS department_name, COUNT(*) AS product_count
            FROM pos.products p
            JOIN pos.departments d ON d.department_id = p.department_id
            WHERE p.is_active = TRUE
            GROUP BY 1 ORDER BY 2 DESC
        """, None, industry)

        # Shrinkage events per day
        result["shrinkage_by_day"] = query("""
            SELECT DATE_TRUNC('day', recorded_at)::date AS day,
                   COUNT(*) AS event_count,
                   ROUND(COALESCE(SUM(estimated_cost), 0)::numeric, 2) AS total_cost
            FROM inv.shrinkage_events
            WHERE recorded_at >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s
            GROUP BY 1 ORDER BY 1
        """, [days], industry)

        # Shrinkage by reason
        result["shrinkage_by_reason"] = query("""
            SELECT reason, COUNT(*) AS event_count,
                   ROUND(COALESCE(SUM(estimated_cost), 0)::numeric, 2) AS total_cost
            FROM inv.shrinkage_events
            WHERE recorded_at >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s
            GROUP BY 1 ORDER BY 2 DESC
        """, [days], industry)

    return result


# ---------------------------------------------------------------------------
# Grocery only: Customer Returns & Refunds
# ---------------------------------------------------------------------------

@app.get("/grocery/pos/returns", tags=["Grocery — POS"])
def grocery_returns(
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    location_id: Optional[str] = None,
    reason: Optional[str] = None,
    limit: int = Query(1000, le=5000),
    offset: int = 0,
):
    """Customer returns, with **two** independent time windows.

    ``start_dt``/``end_dt`` bound the *business* time (``return_dt``) — when the
    return happened.

    ``created_after``/``created_before`` bound the *ingest* time (``created_at``)
    — when the row was written. Use them for an incremental load: ``return_dt`` is
    backdated by the generator (``return_dt = transaction_dt + rand(2..21) days``,
    clamped to the simulated now), so one nightly batch carries ``return_dt`` values
    spread over the previous month. A watermark of ``MAX(return_dt)`` therefore
    cannot reach the older half of every later batch — measured on the dev seed,
    4055 of 9185 rows sat more than a day below the batch's own clamp value.
    ``created_at`` is stamped at insert time and never moves backwards, so
    ``created_after=<MAX(created_at) of the last load>`` is a complete delta
    (t_5d2e2ab0).
    """
    filters, params = ["TRUE"], []
    if start_dt:
        filters.append("r.return_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("r.return_dt <= %s"); params.append(end_dt)
    if created_after:
        filters.append("r.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("r.created_at <= %s"); params.append(created_before)
    if location_id:
        filters.append("r.location_id = %s::uuid"); params.append(location_id)
    if reason:
        filters.append("r.reason = %s"); params.append(reason)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM pos.returns r WHERE {where}",
                  params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT r.return_id, r.transaction_id, r.location_id, r.member_id,
               r.return_dt, r.reason, r.refund_method, r.refund_amount,
               r.is_restocked, r.scenario_tag, r.created_at
        FROM pos.returns r WHERE {where}
        ORDER BY r.return_dt DESC, r.return_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/grocery/pos/return-items", tags=["Grocery — POS"])
def grocery_return_items(
    return_id: Optional[str] = None,
    product_id: Optional[str] = None,
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    limit: int = Query(1000, le=5000),
    offset: int = 0,
):
    """Return lines, with the same two windows as ``/grocery/pos/returns``.

    ``start_dt``/``end_dt`` bound ``pos.returns.return_dt`` (business time);
    ``created_after``/``created_before`` bound ``pos.returns.created_at`` (ingest
    time). ``pos.return_items`` has no timestamp of its own — its row is written in
    the same batch as its header, so the header's ``created_at`` *is* the line's
    ingest time, and it is returned in the payload so a consumer can watermark on it
    (t_5d2e2ab0).
    """
    filters, params = ["TRUE"], []
    if return_id:
        filters.append("ri.return_id = %s::uuid"); params.append(return_id)
    if product_id:
        filters.append("ri.product_id = %s::uuid"); params.append(product_id)
    if start_dt:
        filters.append("r.return_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("r.return_dt <= %s"); params.append(end_dt)
    if created_after:
        filters.append("r.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("r.created_at <= %s"); params.append(created_before)
    where = " AND ".join(filters)
    # r is joined for the date filters, so the count has to join it too.
    total = query(f"""SELECT COUNT(*) AS n FROM pos.return_items ri
                      JOIN pos.returns r ON r.return_id = ri.return_id WHERE {where}""",
                  params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT ri.return_item_id, ri.return_id, ri.transaction_item_id,
               ri.product_id, p.name AS product_name, ri.quantity,
               ri.refund_amount, r.return_dt, r.transaction_id, r.created_at
        FROM pos.return_items ri
        JOIN pos.products p ON p.product_id = ri.product_id
        JOIN pos.returns r ON r.return_id = ri.return_id
        WHERE {where}
        ORDER BY r.return_dt DESC, ri.return_item_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Grocery only: Online orders (e-commerce pickup + delivery)
# ---------------------------------------------------------------------------

@app.get("/grocery/online/orders", tags=["Grocery — Online"])
def online_orders(
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    updated_after: Optional[datetime] = None,
    updated_before: Optional[datetime] = None,
    location_id: Optional[str] = None,
    status: Optional[str] = None,
    fulfillment_type: Optional[str] = None,
    limit: int = Query(1000, le=5000),
    offset: int = 0,
):
    """Online orders, with **three** independent windows.

    ``start_dt``/``end_dt`` bound the *business* time (``placed_dt``) — when the
    order was placed.

    ``created_after``/``created_before`` bound the *ingest* time (``created_at``)
    — when the row was written. ``placed_dt`` is backdated by the generator during
    a backfill (and by a gap-fill of days older than the stored ones), so a
    ``MAX(placed_dt)`` watermark cannot reach the rows a later batch writes below
    it: on the 2026-09-21 dev seed, 10699 of 11062 orders sat more than a day
    below the table's own last insert. ``created_at`` is ``DEFAULT NOW()``,
    written by the same statement as the row and monotone, so
    ``created_after=<MAX(created_at) of the last load>`` is a complete delta
    (t_6d2ebc52).

    ``updated_after``/``updated_before`` bound the *state* clock (``updated_at``)
    — which version of the row the reader sees. ``status`` is mutated in place at
    every lifecycle tick and ``updated_at`` is bumped by that same statement
    (``grocery/generator/models/online.py::advance_online_lifecycle``), so the
    column is the moment the row last changed. It is the *only* way a reader can
    bound the state it sees: a window on ``created_at`` alone still returns the
    current state of every row, so an order that completes while the ingest is
    reading is loaded ``completed`` while its terminal event is only readable on
    the next run — the residual that failed
    ``assert_online_orders_reconcile`` (t_51bbc12e). The generator writes a
    status change and the event that explains it in **one** transaction, so
    ``orders.updated_at == MAX(order_events.created_at)`` for that order
    (measured on the whole CT106 table: 34531 of 34531 orders, 0 differing), and
    a reader that ends both routes at the same instant ``B``
    (``updated_before=B`` here, ``created_before=B`` on ``/order-events``) reads a
    consistent snapshot: every order it loads as ``completed`` already has its
    terminal event in the same read.
    """
    filters, params = ["TRUE"], []
    if start_dt:
        filters.append("o.placed_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("o.placed_dt <= %s"); params.append(end_dt)
    if created_after:
        filters.append("o.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("o.created_at <= %s"); params.append(created_before)
    if updated_after:
        filters.append("o.updated_at >= %s"); params.append(updated_after)
    if updated_before:
        filters.append("o.updated_at <= %s"); params.append(updated_before)
    if location_id:
        filters.append("o.location_id = %s::uuid"); params.append(location_id)
    if status:
        filters.append("o.status = %s"); params.append(status)
    if fulfillment_type:
        filters.append("o.fulfillment_type = %s"); params.append(fulfillment_type)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM online.orders o WHERE {where}",
                  params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT o.order_id, o.order_number, o.location_id, o.member_id,
               o.placed_dt, o.fulfillment_type, o.status, o.subtotal,
               o.service_fee, o.tax, o.total, o.payment_method,
               o.pickup_window_start, o.pickup_window_end,
               o.promised_delivery_dt, o.completed_dt, o.scenario_tag,
               o.created_at, o.updated_at
        FROM online.orders o WHERE {where}
        ORDER BY o.placed_dt DESC, o.order_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/grocery/online/order-items", tags=["Grocery — Online"])
def online_order_items(
    order_id: Optional[str] = None,
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    limit: int = Query(2000, le=5000),
    offset: int = 0,
):
    """Order lines, with the same two windows as ``/grocery/online/orders``.

    ``start_dt``/``end_dt`` bound ``online.orders.placed_dt`` (business time);
    ``created_after``/``created_before`` bound ``online.orders.created_at``
    (ingest time). ``online.order_items`` has no timestamp of its own — its rows
    are written in the same statement batch as their header, so the header's
    ``created_at`` *is* the line's ingest time, and it is returned in the payload
    so a consumer can watermark on it (t_6d2ebc52).
    """
    filters, params = ["TRUE"], []
    if order_id:
        filters.append("oi.order_id = %s::uuid"); params.append(order_id)
    if start_dt:
        filters.append("o.placed_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("o.placed_dt <= %s"); params.append(end_dt)
    if created_after:
        filters.append("o.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("o.created_at <= %s"); params.append(created_before)
    where = " AND ".join(filters)
    # o is joined for the date filters, so the count has to join it too.
    total = query(f"""SELECT COUNT(*) AS n FROM online.order_items oi
                      JOIN online.orders o ON o.order_id = oi.order_id WHERE {where}""",
                  params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT oi.item_id, oi.order_id, oi.product_id, p.name AS product_name,
               oi.quantity, oi.unit_price, oi.line_total, o.placed_dt, o.created_at
        FROM online.order_items oi
        JOIN online.orders o ON o.order_id = oi.order_id
        JOIN pos.products p ON p.product_id = oi.product_id
        WHERE {where}
        ORDER BY o.placed_dt DESC, oi.item_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/grocery/online/order-events", tags=["Grocery — Online"])
def online_order_events(
    order_id: Optional[str] = None,
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    limit: int = Query(2000, le=5000),
    offset: int = 0,
):
    """Lifecycle events, with the same two windows as ``/grocery/online/orders``.

    ``start_dt``/``end_dt`` bound ``event_dt`` — the *business* time, when the
    event happened. It is written by the generator per event and is backdated by
    a backfill or a gap-fill, so it cannot drive an incremental load: on CT106 on
    2026-09-21, 58139 of 170364 events sat more than a day below the table's own
    last insert. Without a window on anything else the data-lab ingest had to read
    this route ``strategy="full"`` — the whole table on every run, on the
    pipeline's critical path (t_51bbc12e).

    ``created_after``/``created_before`` bound ``created_at``, the *insert* clock
    (``DEFAULT NOW()``, written by the same statement as the row, monotone), which
    is the column an incremental load watermarks on. It is returned in the payload
    so the consumer can hold that watermark in its own raw table. Paired with
    ``updated_before`` on ``/grocery/online/orders`` (the order's state clock,
    which is bumped by the same transaction that writes the event) both routes can
    be ended at one instant and read as a consistent snapshot.
    """
    filters, params = ["TRUE"], []
    if order_id:
        filters.append("e.order_id = %s::uuid"); params.append(order_id)
    if start_dt:
        filters.append("e.event_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("e.event_dt <= %s"); params.append(end_dt)
    if created_after:
        filters.append("e.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("e.created_at <= %s"); params.append(created_before)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM online.order_events e WHERE {where}",
                  params, "grocery")[0]["n"]
    rows = query(f"""
        SELECT e.event_id, e.order_id, e.event_type, e.event_dt, e.note, e.created_at
        FROM online.order_events e WHERE {where}
        ORDER BY e.event_dt, e.event_id LIMIT %s OFFSET %s
    """, params + [limit, offset], "grocery")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/grocery/online/summary", tags=["Grocery — Online"])
def online_summary(start_dt: Optional[datetime] = None,
                   end_dt: Optional[datetime] = None):
    filters, params = ["TRUE"], []
    if start_dt:
        filters.append("placed_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("placed_dt <= %s"); params.append(end_dt)
    where = " AND ".join(filters)
    return query(f"""
        SELECT COUNT(*) AS orders_placed,
               COUNT(*) FILTER (WHERE status = 'completed') AS completed,
               COUNT(*) FILTER (WHERE status = 'cancelled') AS cancelled,
               COUNT(*) FILTER (WHERE status = 'no_show') AS no_shows,
               COUNT(*) FILTER (WHERE fulfillment_type = 'pickup') AS pickups,
               COUNT(*) FILTER (WHERE fulfillment_type = 'delivery') AS deliveries,
               ROUND(SUM(total)::numeric, 2) AS total_revenue,
               ROUND(AVG(EXTRACT(EPOCH FROM (completed_dt - placed_dt))/3600)
                     FILTER (WHERE completed_dt IS NOT NULL)::numeric, 2) AS avg_fulfillment_hours
        FROM online.orders WHERE {where}
    """, params, "grocery")[0]


# ---------------------------------------------------------------------------
# Support — distributions helper
# ---------------------------------------------------------------------------

def _support_distributions(days: int) -> Dict[str, Any]:
    ind = "support"
    win = "INTERVAL '1 day' * %s"
    result: Dict[str, Any] = {}
    result["tickets_by_day"] = query(f"""
        SELECT DATE_TRUNC('day', created_dt)::date AS day,
               COUNT(*) AS ticket_count,
               COUNT(*) FILTER (WHERE status IN ('resolved','closed')) AS resolved_count
        FROM support.tickets
        WHERE created_dt >= CURRENT_TIMESTAMP - {win}
        GROUP BY 1 ORDER BY 1
    """, [days], ind)
    result["tickets_by_queue"] = query(f"""
        SELECT q.name AS queue_name, COUNT(*) AS ticket_count
        FROM support.tickets t JOIN support.queues q ON q.queue_id = t.queue_id
        WHERE t.created_dt >= CURRENT_TIMESTAMP - {win}
        GROUP BY 1 ORDER BY 2 DESC
    """, [days], ind)
    result["tickets_by_status"] = query(f"""
        SELECT status, COUNT(*) AS ticket_count
        FROM support.tickets
        WHERE created_dt >= CURRENT_TIMESTAMP - {win}
        GROUP BY 1 ORDER BY 2 DESC
    """, [days], ind)
    result["tickets_by_priority"] = query(f"""
        SELECT priority, COUNT(*) AS ticket_count
        FROM support.tickets
        WHERE created_dt >= CURRENT_TIMESTAMP - {win}
        GROUP BY 1 ORDER BY 2 DESC
    """, [days], ind)
    result["tickets_by_channel"] = query(f"""
        SELECT channel, COUNT(*) AS ticket_count
        FROM support.tickets
        WHERE created_dt >= CURRENT_TIMESTAMP - {win}
        GROUP BY 1 ORDER BY 2 DESC
    """, [days], ind)
    result["tickets_by_sentiment"] = query(f"""
        SELECT COALESCE(sentiment, 'unknown') AS sentiment, COUNT(*) AS ticket_count
        FROM support.tickets
        WHERE created_dt >= CURRENT_TIMESTAMP - {win}
        GROUP BY 1 ORDER BY 2 DESC
    """, [days], ind)
    result["calls_by_day"] = query(f"""
        SELECT DATE_TRUNC('day', offered_dt)::date AS day,
               COUNT(*) AS call_count,
               ROUND(AVG(wait_seconds)::numeric, 1)  AS avg_wait_seconds,
               ROUND(AVG(talk_seconds)::numeric, 1)  AS avg_talk_seconds,
               COUNT(*) FILTER (WHERE abandoned)     AS abandoned_count
        FROM voice.calls
        WHERE offered_dt >= CURRENT_TIMESTAMP - {win}
        GROUP BY 1 ORDER BY 1
    """, [days], ind)
    result["calls_by_disposition"] = query(f"""
        SELECT disposition, COUNT(*) AS call_count
        FROM voice.calls
        WHERE offered_dt >= CURRENT_TIMESTAMP - {win}
        GROUP BY 1 ORDER BY 2 DESC
    """, [days], ind)
    result["chats_by_day"] = query(f"""
        SELECT DATE_TRUNC('day', started_dt)::date AS day,
               COUNT(*) AS session_count,
               ROUND(AVG(wait_seconds)::numeric, 1) AS avg_wait_seconds
        FROM chat.sessions
        WHERE started_dt >= CURRENT_TIMESTAMP - {win}
        GROUP BY 1 ORDER BY 1
    """, [days], ind)
    result["chats_by_platform"] = query(f"""
        SELECT platform, COUNT(*) AS session_count
        FROM chat.sessions
        WHERE started_dt >= CURRENT_TIMESTAMP - {win}
        GROUP BY 1 ORDER BY 2 DESC
    """, [days], ind)
    result["surveys_by_bucket"] = query(f"""
        SELECT CASE WHEN nps_score >= 9 THEN 'promoter'
                    WHEN nps_score >= 7 THEN 'passive'
                    ELSE 'detractor' END AS bucket,
               COUNT(*) AS survey_count
        FROM survey.surveys
        WHERE is_complete AND sent_dt >= CURRENT_TIMESTAMP - {win}
        GROUP BY 1 ORDER BY 2 DESC
    """, [days], ind)
    result["training_by_status"] = query(f"""
        SELECT a.status, COUNT(*) AS assignment_count
        FROM training.assignments a
        JOIN training.courses c ON c.course_id = a.course_id
        GROUP BY 1 ORDER BY 2 DESC
    """, None, ind)
    result["employees_by_department"] = query("""
        SELECT department, COUNT(*) AS employee_count
        FROM hr.employees WHERE status = 'active'
        GROUP BY 1 ORDER BY 2 DESC
    """, None, ind)
    return result


# ---------------------------------------------------------------------------
# Support only: Queues & categories
# ---------------------------------------------------------------------------

@app.get("/support/queues", tags=["Support — Queues"])
def support_queues(active_only: bool = True):
    where = "WHERE is_active = TRUE" if active_only else ""
    return query(f"""
        SELECT queue_id, code, name, description, sla_hours,
               avg_resolve_hours, is_active FROM support.queues {where}
        ORDER BY code
    """, None, "support")


@app.get("/support/categories", tags=["Support — Queues"])
def support_categories(queue_id: Optional[str] = None):
    filters, params = ["TRUE"], []
    if queue_id:
        filters.append("c.queue_id = %s::uuid")
        params.append(queue_id)
    return query(f"""
        SELECT c.category_id, c.queue_id, q.code AS queue_code, c.name,
               c.severity, c.is_active
        FROM support.categories c
        JOIN support.queues q ON q.queue_id = c.queue_id
        WHERE {" AND ".join(filters)} ORDER BY q.code, c.name
    """, params, "support")


# ---------------------------------------------------------------------------
# Support only: Customers
# ---------------------------------------------------------------------------

@app.get("/support/customers", tags=["Support — Customers"])
def support_customers(
    tier: Optional[str] = None,
    limit: int = Query(200, le=2000),
    offset: int = 0,
):
    filters, params = ["TRUE"], []
    if tier:
        filters.append("tier = %s")
        params.append(tier)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM support.customers WHERE {where}",
                  params, "support")[0]["n"]
    rows = query(f"""
        SELECT customer_id, first_name, last_name, email, phone, tier,
               signup_date, lifetime_value
        FROM support.customers WHERE {where}
        ORDER BY customer_id LIMIT %s OFFSET %s
    """, params + [limit, offset], "support")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Support only: Tickets + comments + actions
# ---------------------------------------------------------------------------

@app.get("/support/tickets", tags=["Support — Tickets"])
def support_tickets(
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    updated_after: Optional[datetime] = None,
    updated_before: Optional[datetime] = None,
    queue_id: Optional[str] = None,
    status: Optional[str] = None,
    priority: Optional[str] = None,
    channel: Optional[str] = None,
    agent_id: Optional[str] = None,
    limit: int = Query(200, le=2000),
    offset: int = 0,
):
    """Tickets, with **three** independent time windows.

    ``start_dt``/``end_dt`` bound the *business* time (``created_dt``) — when the
    customer raised the ticket.

    ``created_after``/``created_before`` bound the *insert* clock (``created_at``)
    — when the row was written. Use them for an incremental load:
    ``created_dt`` is backdated by the generator (a backfill writes a whole day's
    tickets at one instant, and a gap-fill writes days older than the ones already
    stored), so a ``MAX(created_dt)`` watermark sits above every row a later batch
    backdates below it — measured on the CT106 support source on 2026-11-22, the
    whole table's ``created_at`` began at one instant (2026-10-04 03:36:51, the
    14-day backfill) while ``created_dt`` ran back to 2026-09-20.

    ``updated_after``/``updated_before`` bound the *state* clock (``updated_at``)
    — which version of the row the reader sees. A ticket is mutated in place long
    after it is inserted (``models/tickets.py`` assigns an agent, stamps
    ``first_response_dt``, resolves, auto-closes, reopens) and every one of those
    statements bumps ``updated_at``. An insert-clock window alone still returns
    the CURRENT state of a row, so a reader that ends both windows at the same
    instant ``B`` (``created_before=B`` and ``updated_before=B``) reads a
    consistent snapshot, and ``updated_after=<watermark>`` is how a state change
    (new → resolved → closed, reopen_count) reaches an incremental consumer at
    all. Same shape as ``/{industry}/online/orders`` (t_51bbc12e, t_6d2ebc52).
    """
    filters, params = ["TRUE"], []
    if start_dt:
        filters.append("t.created_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("t.created_dt <= %s"); params.append(end_dt)
    if created_after:
        filters.append("t.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("t.created_at <= %s"); params.append(created_before)
    if updated_after:
        filters.append("t.updated_at >= %s"); params.append(updated_after)
    if updated_before:
        filters.append("t.updated_at <= %s"); params.append(updated_before)
    if queue_id:
        filters.append("t.queue_id = %s::uuid"); params.append(queue_id)
    if status:
        filters.append("t.status = %s"); params.append(status)
    if priority:
        filters.append("t.priority = %s"); params.append(priority)
    if channel:
        filters.append("t.channel = %s"); params.append(channel)
    if agent_id:
        filters.append("t.assigned_agent_id = %s::uuid"); params.append(agent_id)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM support.tickets t WHERE {where}",
                  params, "support")[0]["n"]
    rows = query(f"""
        SELECT t.ticket_id, t.ticket_number, t.customer_id, t.queue_id, q.code AS queue_code,
               t.category_id, t.assigned_agent_id, t.subject, t.description,
               t.channel, t.priority, t.status,
               t.sentiment, t.created_dt, t.first_response_dt, t.resolved_dt, t.closed_dt,
               t.reopen_count, t.touch_count, t.scenario_tag,
               t.created_at, t.updated_at
        FROM support.tickets t
        JOIN support.queues q ON q.queue_id = t.queue_id
        WHERE {where}
        ORDER BY t.created_dt DESC, t.ticket_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "support")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/support/tickets/{ticket_id}", tags=["Support — Tickets"])
def support_ticket_detail(ticket_id: str):
    rows = query("""
        SELECT t.*, q.code AS queue_code, q.name AS queue_name,
               c.first_name || ' ' || c.last_name AS customer_name, c.tier AS customer_tier
        FROM support.tickets t
        JOIN support.queues q ON q.queue_id = t.queue_id
        JOIN support.customers c ON c.customer_id = t.customer_id
        WHERE t.ticket_id = %s::uuid
    """, [ticket_id], "support")
    if not rows:
        raise HTTPException(404, "Ticket not found")
    comments = query("""
        SELECT comment_id, author_type, author_id, body, is_internal, created_dt
        FROM support.ticket_comments WHERE ticket_id = %s::uuid
        ORDER BY created_dt
    """, [ticket_id], "support")
    actions = query("""
        SELECT action_id, action_type, from_value, to_value, performed_by, created_dt
        FROM support.ticket_actions WHERE ticket_id = %s::uuid
        ORDER BY created_dt
    """, [ticket_id], "support")
    ticket = rows[0]
    ticket["comments"] = comments
    ticket["actions"] = actions
    return ticket


def _ticket_keyset_cursor(created_before, created_before_id, offset):
    """Validate the ticket routes' keyset cursor pair; True when one is in play.

    Shared by `/support/ticket-comments` and `/support/ticket-actions`
    (t_194a7be7). The two cursor halves are one pair: a half without its partner
    is a 422, not a silently ignored filter. A cursor with a non-zero `offset`
    is a 422 as well (the cursor query is OFFSET 0 — page by one scheme or the
    other; `offset=0`, the default, is tolerated because it agrees with the
    cursor). The id side is validated as a UUID here so a malformed cursor is a
    422 rather than a Postgres 22P02 surfacing as a 500.
    """
    if (created_before is None) != (created_before_id is None):
        raise HTTPException(
            422,
            "created_before and created_before_id are one keyset cursor: supply "
            "both (rows strictly older than that (created_dt, id) pair) or neither",
        )
    if created_before is None:
        return False
    if offset:
        raise HTTPException(
            422,
            "created_before cursor paging cannot be combined with a non-zero "
            "offset: the cursor query runs at OFFSET 0, so page with one or the other",
        )
    try:
        uuid.UUID(str(created_before_id))
    except (ValueError, TypeError, AttributeError):
        raise HTTPException(422, "created_before_id must be a UUID")
    return True


@app.get("/support/ticket-comments", tags=["Support — Tickets"])
def support_ticket_comments(
    ticket_id: Optional[str] = None,
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    limit: int = Query(500, le=5000),
    offset: int = 0,
    created_before: Optional[datetime] = None,
    created_before_id: Optional[str] = None,
    count: bool = True,
):
    """Ticket comments, newest first, paged by OFFSET or by the keyset cursor.

    Without the cursor pair this route is byte-for-byte the contract before
    t_194a7be7: the envelope is ``{data, total, limit, offset}`` over
    ``ORDER BY created_dt DESC, comment_id DESC LIMIT %s OFFSET %s``. With
    ``created_before`` (exclusive ``created_dt``) + ``created_before_id`` (the
    ``comment_id`` at that instant) the query is the literal two-column row
    comparison ``(created_dt, comment_id) < (%s::timestamptz, %s::uuid)`` at
    OFFSET 0 — one Index Scan on ``idx_tcom_created``, flat 2-3 ms at any table
    depth instead of a walk that grows with the offset — and the envelope adds
    ``next_created_before`` + ``next_created_before_id`` (the last row's cursor,
    null on an empty page) for the following page. ``total`` still counts the
    rows matching the filters (the cursor does not narrow it); ``count=false``
    skips the per-page ``COUNT(*)`` and omits ``total`` from the envelope. A
    cursor half without its partner, or a cursor with a non-zero ``offset``, is
    a 422.
    """
    cursor = _ticket_keyset_cursor(created_before, created_before_id, offset)
    filters, params = ["TRUE"], []
    if ticket_id:
        filters.append("ticket_id = %s::uuid"); params.append(ticket_id)
    if start_dt:
        filters.append("created_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("created_dt <= %s"); params.append(end_dt)
    where = " AND ".join(filters)
    total = None
    if count:
        total = query(f"SELECT COUNT(*) AS n FROM support.ticket_comments WHERE {where}",
                      params, "support")[0]["n"]
    if cursor:
        rows = query(f"""
            SELECT comment_id, ticket_id, author_type, author_id, body, is_internal, created_dt
            FROM support.ticket_comments
            WHERE {where} AND (created_dt, comment_id) < (%s::timestamptz, %s::uuid)
            ORDER BY created_dt DESC, comment_id DESC LIMIT %s
        """, params + [created_before, created_before_id, limit], "support")
    else:
        rows = query(f"""
            SELECT comment_id, ticket_id, author_type, author_id, body, is_internal, created_dt
            FROM support.ticket_comments WHERE {where}
            ORDER BY created_dt DESC, comment_id DESC LIMIT %s OFFSET %s
        """, params + [limit, offset], "support")
    body = {"data": rows}
    if count:
        body["total"] = total
    body["limit"] = limit
    body["offset"] = offset
    if cursor:
        body["next_created_before"] = rows[-1]["created_dt"].isoformat() if rows else None
        body["next_created_before_id"] = str(rows[-1]["comment_id"]) if rows else None
    return body


@app.get("/support/ticket-actions", tags=["Support — Tickets"])
def support_ticket_actions(
    ticket_id: Optional[str] = None,
    action_type: Optional[str] = None,
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    limit: int = Query(500, le=5000),
    offset: int = 0,
    created_before: Optional[datetime] = None,
    created_before_id: Optional[str] = None,
    count: bool = True,
):
    """Ticket actions, newest first, paged by OFFSET or by the keyset cursor.

    Same contract as ``/support/ticket-comments`` (t_194a7be7), over
    ``support.ticket_actions`` with ``action_id`` as the tiebreaker and
    ``idx_tact_created`` as the index: cursor pages use the literal
    ``(created_dt, action_id) < (%s::timestamptz, %s::uuid)`` row comparison at
    OFFSET 0 and carry ``next_created_before`` + ``next_created_before_id``;
    the offset envelope and its rows are unchanged; ``count=false`` omits
    ``total``; a cursor half alone or a cursor with a non-zero ``offset`` is a
    422.
    """
    cursor = _ticket_keyset_cursor(created_before, created_before_id, offset)
    filters, params = ["TRUE"], []
    if ticket_id:
        filters.append("ticket_id = %s::uuid"); params.append(ticket_id)
    if action_type:
        filters.append("action_type = %s"); params.append(action_type)
    if start_dt:
        filters.append("created_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("created_dt <= %s"); params.append(end_dt)
    where = " AND ".join(filters)
    total = None
    if count:
        total = query(f"SELECT COUNT(*) AS n FROM support.ticket_actions WHERE {where}",
                      params, "support")[0]["n"]
    if cursor:
        rows = query(f"""
            SELECT action_id, ticket_id, action_type, from_value, to_value,
                   performed_by, created_dt
            FROM support.ticket_actions
            WHERE {where} AND (created_dt, action_id) < (%s::timestamptz, %s::uuid)
            ORDER BY created_dt DESC, action_id DESC LIMIT %s
        """, params + [created_before, created_before_id, limit], "support")
    else:
        rows = query(f"""
            SELECT action_id, ticket_id, action_type, from_value, to_value,
                   performed_by, created_dt
            FROM support.ticket_actions WHERE {where}
            ORDER BY created_dt DESC, action_id DESC LIMIT %s OFFSET %s
        """, params + [limit, offset], "support")
    body = {"data": rows}
    if count:
        body["total"] = total
    body["limit"] = limit
    body["offset"] = offset
    if cursor:
        body["next_created_before"] = rows[-1]["created_dt"].isoformat() if rows else None
        body["next_created_before_id"] = str(rows[-1]["action_id"]) if rows else None
    return body


# ---------------------------------------------------------------------------
# Support only: Voice ACD calls
# ---------------------------------------------------------------------------

@app.get("/support/voice/calls", tags=["Support — Voice ACD"])
def support_calls(
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    queue_id: Optional[str] = None,
    agent_id: Optional[str] = None,
    abandoned: Optional[bool] = None,
    disposition: Optional[str] = None,
    limit: int = Query(200, le=2000),
    offset: int = 0,
):
    """Voice ACD calls, with **two** independent time windows.

    ``start_dt``/``end_dt`` bound the *business* time (``offered_dt``) — when the
    call rang.

    ``created_after``/``created_before`` bound the *insert* clock (``created_at``)
    — when the row was written. ``offered_dt`` is backdated by the generator, so a
    ``MAX(offered_dt)`` watermark cannot reach the rows a later backfill writes
    below it: measured on the CT106 support source on 2026-11-04, 47.1% of calls
    sat below the table's own newest ``offered_dt``. ``voice.calls`` is written by
    ONE INSERT per call (``models/voice.py``; the row is complete when it lands —
    no later statement touches it), so ``created_after=<MAX(created_at) of the last
    load>`` is a complete delta. Projection carries both ``offered_dt`` and
    ``created_at`` so a consumer can hold the insert watermark itself.
    """
    filters, params = ["TRUE"], []
    if start_dt:
        filters.append("c.offered_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("c.offered_dt <= %s"); params.append(end_dt)
    if created_after:
        filters.append("c.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("c.created_at <= %s"); params.append(created_before)
    if queue_id:
        filters.append("c.queue_id = %s::uuid"); params.append(queue_id)
    if agent_id:
        filters.append("c.agent_id = %s::uuid"); params.append(agent_id)
    if abandoned is not None:
        filters.append("c.abandoned = %s"); params.append(abandoned)
    if disposition:
        filters.append("c.disposition = %s"); params.append(disposition)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM voice.calls c WHERE {where}",
                  params, "support")[0]["n"]
    rows = query(f"""
        SELECT c.call_id, c.queue_id, q.code AS queue_code, c.customer_id,
               c.agent_id, c.transferred_to_queue_id, c.direction,
               c.offered_dt, c.queued_dt, c.ring_dt, c.connect_dt, c.end_dt,
               c.wait_seconds, c.talk_seconds, c.hold_seconds, c.hold_count,
               c.after_call_work_seconds, c.abandoned, c.disposition,
               c.has_ticket, c.recording_url, c.scenario_tag, c.created_at
        FROM voice.calls c JOIN support.queues q ON q.queue_id = c.queue_id
        WHERE {where}
        ORDER BY c.offered_dt DESC, c.call_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "support")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/support/voice/summary", tags=["Support — Voice ACD"])
def support_voice_summary(start_dt: Optional[datetime] = None,
                          end_dt: Optional[datetime] = None):
    filters, params = ["TRUE"], []
    if start_dt:
        filters.append("offered_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("offered_dt <= %s"); params.append(end_dt)
    where = " AND ".join(filters)
    return query(f"""
        SELECT COUNT(*) AS offered,
               COUNT(*) FILTER (WHERE NOT abandoned) AS answered,
               COUNT(*) FILTER (WHERE abandoned) AS abandoned,
               ROUND(AVG(wait_seconds) FILTER (WHERE NOT abandoned)::numeric, 1) AS avg_wait_seconds,
               ROUND(AVG(talk_seconds) FILTER (WHERE NOT abandoned)::numeric, 1) AS avg_talk_seconds,
               ROUND(AVG(after_call_work_seconds)::numeric, 1) AS avg_acw_seconds,
               ROUND(100.0 * COUNT(*) FILTER (WHERE abandoned) / NULLIF(COUNT(*),0), 2) AS abandonment_pct,
               ROUND(100.0 * COUNT(*) FILTER (WHERE disposition = 'resolved') / NULLIF(COUNT(*) FILTER (WHERE NOT abandoned),0), 2) AS resolution_pct
        FROM voice.calls WHERE {where}
    """, params, "support")[0]


# ---------------------------------------------------------------------------
# Support only: Chat sessions + messages
# ---------------------------------------------------------------------------

@app.get("/support/chat/sessions", tags=["Support — Chat"])
def support_chat_sessions(
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    queue_id: Optional[str] = None,
    agent_id: Optional[str] = None,
    status: Optional[str] = None,
    limit: int = Query(200, le=2000),
    offset: int = 0,
):
    """Chat sessions, with **two** independent time windows.

    ``start_dt``/``end_dt`` bound the *business* time (``started_dt``) — when the
    visitor joined.

    ``created_after``/``created_before`` bound the *insert* clock (``created_at``)
    — when the row was written. ``started_dt`` is backdated by the generator, so a
    ``MAX(started_dt)`` watermark cannot reach the rows a later backfill writes
    below it: measured on the CT106 support source on 2026-11-04, 100% of sessions
    sat below the table's own newest ``started_dt``. A session is written by ONE
    INSERT, complete (``models/chat.py`` builds the whole conversation, then
    inserts the session and its messages together), so no later statement moves
    the row and ``created_after=<MAX(created_at) of the last load>`` is a complete
    delta.
    """
    filters, params = ["TRUE"], []
    if start_dt:
        filters.append("s.started_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("s.started_dt <= %s"); params.append(end_dt)
    if created_after:
        filters.append("s.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("s.created_at <= %s"); params.append(created_before)
    if queue_id:
        filters.append("s.queue_id = %s::uuid"); params.append(queue_id)
    if agent_id:
        filters.append("s.agent_id = %s::uuid"); params.append(agent_id)
    if status:
        filters.append("s.status = %s"); params.append(status)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM chat.sessions s WHERE {where}",
                  params, "support")[0]["n"]
    rows = query(f"""
        SELECT s.session_id, s.queue_id, q.code AS queue_code, s.customer_id,
               s.agent_id, s.started_dt, s.first_response_dt, s.ended_dt,
               s.status, s.platform, s.transferred_to_ticket, s.message_count,
               s.wait_seconds, s.duration_seconds, s.scenario_tag, s.created_at
        FROM chat.sessions s JOIN support.queues q ON q.queue_id = s.queue_id
        WHERE {where}
        ORDER BY s.started_dt DESC, s.session_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "support")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/support/chat/messages", tags=["Support — Chat"])
def support_chat_messages(
    session_id: Optional[str] = None,
    sender_type: Optional[str] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    limit: int = Query(1000, le=5000),
    offset: int = 0,
):
    """Chat messages, with an insert-clock window.

    ``sent_dt`` is business time (backdated by the generator), and this route has
    no business window of its own — a consumer selects messages by ``session_id``
    or by the *insert* clock. ``created_after``/``created_before`` bound
    ``created_at``: measured on the CT106 support source on 2026-11-04, 100% of
    messages sat below the table's own newest ``sent_dt``, so a ``MAX(sent_dt)``
    watermark can never reach a backfilled row. A message is INSERTed once, with
    its session (``models/chat.py``), so the insert clock is a complete delta.
    """
    filters, params = ["TRUE"], []
    if session_id:
        filters.append("session_id = %s::uuid"); params.append(session_id)
    if sender_type:
        filters.append("sender_type = %s"); params.append(sender_type)
    if created_after:
        filters.append("created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("created_at <= %s"); params.append(created_before)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM chat.messages WHERE {where}",
                  params, "support")[0]["n"]
    rows = query(f"""
        SELECT message_id, session_id, sender_type, sender_id, body, sent_dt,
               created_at
        FROM chat.messages WHERE {where}
        ORDER BY sent_dt, message_id LIMIT %s OFFSET %s
    """, params + [limit, offset], "support")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Support only: sNPS surveys
# ---------------------------------------------------------------------------

@app.get("/support/surveys", tags=["Support — Surveys"])
def support_surveys(
    channel: Optional[str] = None,
    agent_id: Optional[str] = None,
    bucket: Optional[str] = Query(None, pattern="^(promoter|passive|detractor)$"),
    is_complete: bool = Query(
        True,
        description="true (default) = responded surveys only, the historical "
                    "behaviour; false = the surveys SENT and never answered"),
    start_dt: Optional[datetime] = None,
    end_dt: Optional[datetime] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    updated_after: Optional[datetime] = None,
    updated_before: Optional[datetime] = None,
    limit: int = Query(200, le=2000),
    offset: int = 0,
):
    """sNPS surveys, answering only RESPONDED surveys unless told otherwise.

    ``is_complete`` defaults to ``true`` — this route's behaviour since it was
    written, so an existing caller that wants the sNPS *population* keeps it.
    Pass ``is_complete=false`` for the surveys SENT and never answered: they are
    the denominator of a response rate, and an sNPS computed over respondents
    alone is biased UP exactly when service is worst, because non-response
    correlates with a bad experience. Both halves are visible now; a caller that
    wants the whole table makes the two calls (``true`` and ``false``) and gets an
    exact ``sent`` count to divide by (t_d2f7dae5). Rows with
    ``is_complete = false`` carry ``nps_score IS NULL`` by construction — the
    ``bucket`` filter selects on a score, so it never returns them.

    ``start_dt``/``end_dt`` bound the *business* time (``sent_dt``) — when the
    survey went out.

    ``created_after``/``created_before`` bound the *insert* clock (``created_at``).
    ``sent_dt`` is backdated by the generator, so a ``MAX(sent_dt)`` watermark
    cannot reach the rows a later backfill writes below it: measured on the CT106
    support source on 2026-11-04, 100% of surveys sat below the table's own newest
    ``sent_dt``.

    ``updated_after``/``updated_before`` bound the *state* clock (``updated_at``).
    A survey is inserted unanswered and RESPONDED IN PLACE on a later tick
    (``models/survey.py`` sets ``responded_dt``/``nps_score``/``is_complete`` in
    one UPDATE), so an insert-clock window alone would load every survey as
    unanswered and never see a score. ``updated_after=<watermark>`` is the only
    way that transition reaches an incremental consumer — the same reason
    ``/{industry}/online/orders`` carries one (t_51bbc12e).
    """
    filters = ["is_complete = %s"]
    params: list = [is_complete]
    if channel:
        filters.append("channel = %s"); params.append(channel)
    if agent_id:
        filters.append("agent_id = %s::uuid"); params.append(agent_id)
    if bucket == 'promoter':
        filters.append("nps_score >= 9")
    elif bucket == 'passive':
        filters.append("nps_score BETWEEN 7 AND 8")
    elif bucket == 'detractor':
        filters.append("nps_score <= 6")
    if start_dt:
        filters.append("sent_dt >= %s"); params.append(start_dt)
    if end_dt:
        filters.append("sent_dt <= %s"); params.append(end_dt)
    if created_after:
        filters.append("created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("created_at <= %s"); params.append(created_before)
    if updated_after:
        filters.append("updated_at >= %s"); params.append(updated_after)
    if updated_before:
        filters.append("updated_at <= %s"); params.append(updated_before)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM survey.surveys WHERE {where}",
                  params, "support")[0]["n"]
    rows = query(f"""
        SELECT survey_id, channel, interaction_id, customer_id, agent_id,
               sent_dt, responded_dt, nps_score, csat_score, reason_tag, verbatim,
               is_complete, created_at, updated_at
        FROM survey.surveys WHERE {where}
        ORDER BY sent_dt DESC, survey_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "support")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


@app.get("/support/surveys/scorecard", tags=["Support — Surveys"])
def support_survey_scorecard(days: int = Query(30, ge=1, le=365),
                             agent_id: Optional[str] = None):
    """sNPS rollup over a window, with its own denominator.

    ``snps`` is unchanged: promoters minus detractors over RESPONSES. What is new
    is that the route states the denominator instead of leaving it implicit —
    ``surveys_sent`` counts every survey in the window (responded or not) and
    ``response_rate_pct`` is ``responses / surveys_sent``. Reporting an sNPS
    without it is the statistic most likely to look best exactly when service is
    worst, because non-response correlates with a bad experience (t_d2f7dae5).
    """
    filters = ["sent_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s"]
    params: list = [days]
    if agent_id:
        filters.append("agent_id = %s::uuid"); params.append(agent_id)
    where = " AND ".join(filters)
    return query(f"""
        SELECT COUNT(*) AS surveys_sent,
               COUNT(*) FILTER (WHERE is_complete) AS responses,
               ROUND(100.0 * COUNT(*) FILTER (WHERE is_complete)
                     / NULLIF(COUNT(*),0), 1) AS response_rate_pct,
               ROUND(100.0 * COUNT(*) FILTER (WHERE is_complete AND nps_score >= 9)
                     / NULLIF(COUNT(*) FILTER (WHERE is_complete),0), 1) AS promoter_pct,
               ROUND(100.0 * COUNT(*) FILTER (WHERE is_complete AND nps_score <= 6)
                     / NULLIF(COUNT(*) FILTER (WHERE is_complete),0), 1) AS detractor_pct,
               ROUND(100.0 * (COUNT(*) FILTER (WHERE is_complete AND nps_score >= 9) -
                              COUNT(*) FILTER (WHERE is_complete AND nps_score <= 6))
                     / NULLIF(COUNT(*) FILTER (WHERE is_complete),0), 1) AS snps,
               ROUND(AVG(csat_score) FILTER (WHERE is_complete)::numeric, 2) AS avg_csat
        FROM survey.surveys WHERE {where}
    """, params, "support")[0]


# ---------------------------------------------------------------------------
# Support only: Training
# ---------------------------------------------------------------------------

@app.get("/support/training/courses", tags=["Support — Training"])
def support_courses(category: Optional[str] = None,
                    is_active: Optional[bool] = Query(
                        None,
                        description="omit (default) = live courses only, the "
                                    "historical behaviour; false = RETIRED courses; "
                                    "true = live courses")):
    """Training courses — live ones only unless ``is_active`` says otherwise.

    The route filtered on ``is_active`` without projecting it, so a retired course
    was not merely unlisted, it was indistinguishable from a course that had never
    existed (t_d2f7dae5). The flag is now in the payload and selectable:
    ``is_active=false`` returns the retired ones, ``is_active=true`` (or omitting
    it) returns the live ones. A caller that wants every course with its flag
    makes the two calls — the default stays "live only" so an existing consumer
    sees the same rows it always did.
    """
    filters = ["is_active = %s"]
    params: list = [True if is_active is None else is_active]
    if category:
        filters.append("category = %s"); params.append(category)
    return query(f"""
        SELECT course_id, code, name, category, duration_minutes, pass_score,
               is_mandatory, target_departments, is_active, created_at
        FROM training.courses WHERE {" AND ".join(filters)} ORDER BY code
    """, params, "support")


@app.get("/support/training/assignments", tags=["Support — Training"])
def support_assignments(
    agent_id: Optional[str] = None,
    course_id: Optional[str] = None,
    status: Optional[str] = None,
    trigger_reason: Optional[str] = None,
    created_after: Optional[datetime] = None,
    created_before: Optional[datetime] = None,
    updated_after: Optional[datetime] = None,
    updated_before: Optional[datetime] = None,
    limit: int = Query(200, le=2000),
    offset: int = 0,
):
    """Training assignments, with an insert clock and a state clock.

    ``assigned_dt`` is business time and is backdated by the generator: measured
    on the CT106 support source on 2026-11-04, 97.4% of assignments sat below the
    table's own newest ``assigned_dt``, so a ``MAX(assigned_dt)`` watermark can
    never reach a backfilled row. ``created_after``/``created_before`` bound
    ``created_at``, the insert clock.

    ``updated_after``/``updated_before`` bound ``updated_at``. An assignment is
    written once and then DRIVEN THROUGH ITS STATUS LADDER in place
    (``models/training.py`` moves it to in_progress, scores it, completes or
    expires it), so an insert-clock window alone returns the row as it stands
    rather than as it was, and a state change that happens after the insert never
    reaches an incremental consumer. When an assignment misses its ``due_dt`` the
    ladder writes ``status='expired'`` with no business timestamp of its own, so
    ``updated_at`` is the only clock that can report it.
    """
    filters, params = ["TRUE"], []
    if agent_id:
        filters.append("a.agent_id = %s::uuid"); params.append(agent_id)
    if course_id:
        filters.append("a.course_id = %s::uuid"); params.append(course_id)
    if status:
        filters.append("a.status = %s"); params.append(status)
    if trigger_reason:
        filters.append("a.trigger_reason = %s"); params.append(trigger_reason)
    if created_after:
        filters.append("a.created_at >= %s"); params.append(created_after)
    if created_before:
        filters.append("a.created_at <= %s"); params.append(created_before)
    if updated_after:
        filters.append("a.updated_at >= %s"); params.append(updated_after)
    if updated_before:
        filters.append("a.updated_at <= %s"); params.append(updated_before)
    where = " AND ".join(filters)
    total = query(f"SELECT COUNT(*) AS n FROM training.assignments a WHERE {where}",
                  params, "support")[0]["n"]
    rows = query(f"""
        SELECT a.assignment_id, a.agent_id, a.course_id, c.code AS course_code,
               c.name AS course_name, a.assigned_dt, a.due_dt, a.started_dt,
               a.completed_dt, a.status, a.score_pct, a.attempts, a.trigger_reason,
               a.created_at, a.updated_at
        FROM training.assignments a
        JOIN training.courses c ON c.course_id = a.course_id
        WHERE {where}
        ORDER BY a.assigned_dt DESC, a.assignment_id DESC LIMIT %s OFFSET %s
    """, params + [limit, offset], "support")
    return {"data": rows, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Support only: Agent performance
# ---------------------------------------------------------------------------

@app.get("/support/agents/performance", tags=["Support — Agents"])
def support_agent_performance(days: int = Query(30, ge=1, le=365)):
    """Per-agent rollup: tickets handled, calls, chats, sNPS."""
    return query("""
        SELECT e.employee_id, e.first_name, e.last_name, e.department,
            (SELECT COUNT(*) FROM support.tickets t
             WHERE t.assigned_agent_id = e.employee_id
               AND t.created_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s) AS tickets_assigned,
            (SELECT COUNT(*) FROM support.tickets t
             WHERE t.assigned_agent_id = e.employee_id AND t.status IN ('resolved','closed')
               AND t.created_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s) AS tickets_resolved,
            (SELECT COUNT(*) FROM voice.calls c
             WHERE c.agent_id = e.employee_id
               AND c.offered_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s) AS calls_handled,
            (SELECT COALESCE(ROUND(AVG(c.talk_seconds)::numeric),0) FROM voice.calls c
             WHERE c.agent_id = e.employee_id AND NOT c.abandoned
               AND c.offered_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s) AS avg_talk_seconds,
            (SELECT COUNT(*) FROM chat.sessions s
             WHERE s.agent_id = e.employee_id
               AND s.started_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s) AS chats_handled,
            (SELECT COUNT(*) FROM survey.surveys sv
             WHERE sv.agent_id = e.employee_id AND sv.is_complete) AS survey_responses,
            (SELECT ROUND(100.0 * (COUNT(*) FILTER (WHERE sv2.nps_score >= 9) -
                                   COUNT(*) FILTER (WHERE sv2.nps_score <= 6))
                          / NULLIF(COUNT(*),0), 1)
             FROM survey.surveys sv2
             WHERE sv2.agent_id = e.employee_id AND sv2.is_complete
               AND sv2.sent_dt >= CURRENT_TIMESTAMP - INTERVAL '1 day' * %s) AS agent_snps
        FROM hr.employees e
        WHERE e.status = 'active' AND e.department IN ('agent','team_lead')
        ORDER BY tickets_assigned DESC
    """, [days] * 6, "support")


# ---------------------------------------------------------------------------
# Support — Multi-scenario management (activate/deactivate/schedules)
# ---------------------------------------------------------------------------

@app.get("/support/generator/scenarios", tags=["Support — Scenarios"])
def support_list_active_scenarios():
    return query(
        "SELECT scenario_id, scenario_name, activated_at FROM control.active_scenarios "
        "ORDER BY activated_at", None, "support")


@app.post("/support/generator/scenarios", tags=["Support — Scenarios"])
def support_activate_scenario(req: ScenarioActivateRequest):
    valid = VALID_SCENARIOS.get("support", set())
    if req.scenario_name not in valid:
        raise HTTPException(400, f"scenario_name must be one of {sorted(valid)}")
    execute("""
        INSERT INTO control.active_scenarios (scenario_name) VALUES (%s)
        ON CONFLICT (scenario_name) DO NOTHING
    """, [req.scenario_name], "support")
    return query(
        "SELECT scenario_id, scenario_name, activated_at FROM control.active_scenarios "
        "ORDER BY activated_at", None, "support")


@app.delete("/support/generator/scenarios/{scenario_name}", tags=["Support — Scenarios"])
def support_deactivate_scenario(scenario_name: str):
    execute("DELETE FROM control.active_scenarios WHERE scenario_name = %s",
            [scenario_name], "support")
    return query(
        "SELECT scenario_id, scenario_name, activated_at FROM control.active_scenarios "
        "ORDER BY activated_at", None, "support")


@app.get("/support/generator/scenario-schedules", tags=["Support — Scenarios"])
def support_list_scenario_schedules():
    return query("""
        SELECT schedule_id, scenario_name, start_date, end_date, label, created_at
        FROM control.scenario_schedules ORDER BY start_date, scenario_name
    """, None, "support")


@app.post("/support/generator/scenario-schedules", tags=["Support — Scenarios"])
def support_create_scenario_schedule(req: ScenarioScheduleRequest):
    valid = VALID_SCENARIOS.get("support", set())
    if req.scenario_name not in valid:
        raise HTTPException(400, f"scenario_name must be one of {sorted(valid)}")
    if req.end_date < req.start_date:
        raise HTTPException(400, "end_date must be >= start_date")
    execute("""
        INSERT INTO control.scenario_schedules (scenario_name, start_date, end_date, label)
        VALUES (%s, %s, %s, %s)
    """, [req.scenario_name, req.start_date, req.end_date, req.label], "support")
    return query("""
        SELECT schedule_id, scenario_name, start_date, end_date, label, created_at
        FROM control.scenario_schedules ORDER BY start_date, scenario_name
    """, None, "support")


@app.delete("/support/generator/scenario-schedules/{schedule_id}", tags=["Support — Scenarios"])
def support_delete_scenario_schedule(schedule_id: str):
    rows = execute(
        "DELETE FROM control.scenario_schedules WHERE schedule_id = %s::uuid",
        [schedule_id], "support")
    if rows == 0:
        raise HTTPException(404, "Schedule not found")
    return {"deleted": schedule_id}



# ---------------------------------------------------------------------------
# Grocery — Multi-scenario management
# ---------------------------------------------------------------------------

@app.get("/grocery/generator/scenarios", tags=["Grocery — Scenarios"])
def list_active_scenarios():
    return query(
        "SELECT scenario_id, scenario_name, activated_at FROM control.active_scenarios ORDER BY activated_at",
        None, "grocery"
    )


@app.post("/grocery/generator/scenarios", tags=["Grocery — Scenarios"])
def activate_scenario(req: ScenarioActivateRequest):
    valid = VALID_SCENARIOS.get("grocery", set())
    if req.scenario_name not in valid:
        raise HTTPException(400, f"scenario_name must be one of {sorted(valid)}")
    execute("""
        INSERT INTO control.active_scenarios (scenario_name)
        VALUES (%s)
        ON CONFLICT (scenario_name) DO NOTHING
    """, [req.scenario_name], "grocery")
    return query(
        "SELECT scenario_id, scenario_name, activated_at FROM control.active_scenarios ORDER BY activated_at",
        None, "grocery"
    )


@app.delete("/grocery/generator/scenarios/{scenario_name}", tags=["Grocery — Scenarios"])
def deactivate_scenario(scenario_name: str):
    execute("DELETE FROM control.active_scenarios WHERE scenario_name = %s", [scenario_name], "grocery")
    return query(
        "SELECT scenario_id, scenario_name, activated_at FROM control.active_scenarios ORDER BY activated_at",
        None, "grocery"
    )


@app.get("/grocery/generator/scenario-schedules", tags=["Grocery — Scenarios"])
def list_scenario_schedules():
    return query("""
        SELECT schedule_id, scenario_name, start_date, end_date, label, created_at
        FROM control.scenario_schedules
        ORDER BY start_date, scenario_name
    """, None, "grocery")


@app.post("/grocery/generator/scenario-schedules", tags=["Grocery — Scenarios"])
def create_scenario_schedule(req: ScenarioScheduleRequest):
    valid = VALID_SCENARIOS.get("grocery", set())
    if req.scenario_name not in valid:
        raise HTTPException(400, f"scenario_name must be one of {sorted(valid)}")
    if req.end_date < req.start_date:
        raise HTTPException(400, "end_date must be >= start_date")
    execute("""
        INSERT INTO control.scenario_schedules (scenario_name, start_date, end_date, label)
        VALUES (%s, %s, %s, %s)
    """, [req.scenario_name, req.start_date, req.end_date, req.label], "grocery")
    return query("""
        SELECT schedule_id, scenario_name, start_date, end_date, label, created_at
        FROM control.scenario_schedules ORDER BY start_date, scenario_name
    """, None, "grocery")


@app.delete("/grocery/generator/scenario-schedules/{schedule_id}", tags=["Grocery — Scenarios"])
def delete_scenario_schedule(schedule_id: str):
    rows = execute(
        "DELETE FROM control.scenario_schedules WHERE schedule_id = %s::uuid",
        [schedule_id], "grocery"
    )
    if rows == 0:
        raise HTTPException(404, "Schedule not found")
    return {"deleted": schedule_id}


# ---------------------------------------------------------------------------
# Grocery — Coupon management (CRUD)
# ---------------------------------------------------------------------------

@app.post("/grocery/pos/coupons", tags=["Grocery — POS"])
def create_coupon(req: CouponCreate):
    valid_types = {'percent_off', 'dollar_off', 'bogo', 'free_item'}
    if req.coupon_type not in valid_types:
        raise HTTPException(400, f"coupon_type must be one of {sorted(valid_types)}")
    rows = query_write("""
        INSERT INTO pos.coupons
            (code, description, coupon_type, discount_value, min_purchase,
             department_id, product_id, max_uses, valid_from, valid_until, is_active)
        VALUES (%s, %s, %s, %s, %s,
                %s::uuid, %s::uuid, %s, %s, %s, %s)
        RETURNING *
    """, [
        req.code, req.description, req.coupon_type, req.discount_value, req.min_purchase,
        req.department_id, req.product_id, req.max_uses, req.valid_from, req.valid_until, req.is_active
    ], "grocery")
    return rows[0]


@app.patch("/grocery/pos/coupons/{coupon_id}", tags=["Grocery — POS"])
def update_coupon(coupon_id: str, req: CouponPatch):
    updates, params = [], []
    for field, col in [
        ("description", "description"), ("discount_value", "discount_value"),
        ("min_purchase", "min_purchase"), ("valid_from", "valid_from"),
        ("valid_until", "valid_until"), ("is_active", "is_active"), ("max_uses", "max_uses"),
    ]:
        val = getattr(req, field)
        if val is not None:
            updates.append(f"{col} = %s")
            params.append(val)
    if not updates:
        raise HTTPException(400, "No fields to update")
    params.append(coupon_id)
    rows = query_write(
        f"UPDATE pos.coupons SET {', '.join(updates)} WHERE coupon_id = %s::uuid RETURNING *",
        params, "grocery"
    )
    if not rows:
        raise HTTPException(404, "Coupon not found")
    return rows[0]


@app.delete("/grocery/pos/coupons/{coupon_id}", tags=["Grocery — POS"])
def delete_coupon(coupon_id: str):
    """Delete a coupon, unless the sales history still depends on it.

    Why the guard exists (t_f963eeb1)
    ---------------------------------
    `pos.transaction_items.coupon_id` is a real FK to `pos.coupons`
    (`generator/schema.sql:230`), and this route used to DELETE unconditionally.
    That is not safe, because the FK only bites once a line references the
    coupon: a DELETE against a coupon whose redemptions have not been written
    yet succeeds, returns 200, and leaves the generator holding a coupon_id
    that no longer exists. The generator keeps its coupon set in memory and
    refreshes it every 20 ticks, so it then tags a line with a dangling id and
    the whole insert fails.

    Measured on CT106 2026-10-04: this exact route, called eight times by
    airflow-worker (data-lab's EDW, resetting coupon fixtures), returned 200 OK
    each time. At 08:11:05 the generator hit
    `transaction_items_coupon_id_fkey` and stopped writing — and because the
    main loop never rolled the transaction back, one FK violation became 446
    permanent failures and 74 minutes of silence behind a healthy
    `docker ps`.

    So a routine consumer action, with a success code as its receipt, took the
    generator down. Retire the coupon instead — `PATCH is_active=false` is what
    the generator itself does when a coupon's window passes
    (`models/pos.py::seed_coupons`), precisely because "the redemptions it
    earned are still on disk". An unreferenced coupon is still deletable, so
    this does not take the capability away.
    """
    referencing = query("""
        SELECT count(*) AS n
        FROM pos.transaction_items
        WHERE coupon_id = %s::uuid
    """, [coupon_id], "grocery")
    if referencing and int(referencing[0]['n']) > 0:
        raise HTTPException(
            409,
            f"Coupon {coupon_id} is referenced by {referencing[0]['n']} "
            f"pos.transaction_items row(s) and cannot be deleted — those rows "
            f"record what the shopper actually paid. Retire it with "
            f"PATCH /grocery/pos/coupons/{coupon_id} is_active=false instead."
        )
    rows = execute("DELETE FROM pos.coupons WHERE coupon_id = %s::uuid", [coupon_id], "grocery")
    if rows == 0:
        raise HTTPException(404, "Coupon not found")
    return {"deleted": coupon_id}


# ---------------------------------------------------------------------------
# Grocery — Weekly Ad management (CRUD)
# ---------------------------------------------------------------------------

@app.post("/grocery/pricing/weekly-ads", tags=["Grocery — Pricing"])
def create_weekly_ad(req: WeeklyAdCreate):
    if req.end_date < req.start_date:
        raise HTTPException(400, "end_date must be >= start_date")
    rows = query_write("""
        INSERT INTO pricing.weekly_ads (ad_name, start_date, end_date)
        VALUES (%s, %s, %s)
        RETURNING *
    """, [req.ad_name, req.start_date, req.end_date], "grocery")
    return rows[0]


@app.patch("/grocery/pricing/weekly-ads/{ad_id}", tags=["Grocery — Pricing"])
def update_weekly_ad(ad_id: str, req: WeeklyAdPatch):
    updates, params = [], []
    for field, col in [("ad_name", "ad_name"), ("start_date", "start_date"), ("end_date", "end_date")]:
        val = getattr(req, field)
        if val is not None:
            updates.append(f"{col} = %s")
            params.append(val)
    if not updates:
        raise HTTPException(400, "No fields to update")
    params.append(ad_id)
    rows = query_write(
        f"UPDATE pricing.weekly_ads SET {', '.join(updates)} WHERE ad_id = %s::uuid RETURNING *",
        params, "grocery"
    )
    if not rows:
        raise HTTPException(404, "Weekly ad not found")
    return rows[0]


@app.delete("/grocery/pricing/weekly-ads/{ad_id}", tags=["Grocery — Pricing"])
def delete_weekly_ad(ad_id: str):
    rows = execute("DELETE FROM pricing.weekly_ads WHERE ad_id = %s::uuid", [ad_id], "grocery")
    if rows == 0:
        raise HTTPException(404, "Weekly ad not found")
    return {"deleted": ad_id}


@app.post("/grocery/pricing/ad-items", tags=["Grocery — Pricing"])
def create_ad_item(req: AdItemCreate):
    rows = query_write("""
        INSERT INTO pricing.ad_items (ad_id, product_id, promoted_price, discount_pct)
        VALUES (%s::uuid, %s::uuid, %s, %s)
        ON CONFLICT (ad_id, product_id) DO UPDATE
            SET promoted_price = EXCLUDED.promoted_price,
                discount_pct   = EXCLUDED.discount_pct
        RETURNING *
    """, [req.ad_id, req.product_id, req.promoted_price, req.discount_pct], "grocery")
    return rows[0]


@app.delete("/grocery/pricing/ad-items/{ad_item_id}", tags=["Grocery — Pricing"])
def delete_ad_item(ad_item_id: str):
    rows = execute("DELETE FROM pricing.ad_items WHERE ad_item_id = %s::uuid", [ad_item_id], "grocery")
    if rows == 0:
        raise HTTPException(404, "Ad item not found")
    return {"deleted": ad_item_id}
