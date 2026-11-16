"""
The demand ledger must not accumulate across a re-generated day (t_7e719944).

THE DEFECT
----------
`inventory.flush_sales` writes `inv.sku_demand_daily` with an ACCUMULATING
upsert:

    ON CONFLICT (location_id, product_id, demand_date) DO UPDATE SET
        lost_units = inv.sku_demand_daily.lost_units + EXCLUDED.lost_units, ...

That is the right shape for a day with many writers — 120 realtime ticks an
hour, or one backfill tick per simulated hour — and it is the wrong shape the
moment a day is REPLAYED on top of itself, because the replay adds to the day it
replaced. Every other stream a replay touches is deleted first
(`inv.stockout_events`, `timeclock.events`, the POS/online fact tables); this one
was not, so the re-generated day read old + new.

Measured 2026-11-16:

    dev/106  30-day window force-backfilled twice
             ledger 308,882.6 lost units vs events 112,041.8   (2.76x;
             13,356 store-SKU-days with events < ledger, 0 the other way)
    test/107 written once, never re-written
             279,515.2 on both sides — exactly 1:1 on every closed day above
             the retention floor

`mart_lost_sales_safety_stock` publishes lost_units / lost_value / fill_rate from
the ledger, so the inflation was a published number.

WHAT THESE TESTS PIN
--------------------
1. `inventory.reset_demand_ledger_day` empties exactly one day — its own
   `demand_date`, one statement, never the whole table — and reports the rows it
   removed.
2. `run_backfill` resets a day it owns from hour 0 (``day_was_empty``), and does
   it before the hourly loop. A day it *resumes* after its newest row must not
   be reset: the hours already on disk are not rewritten, so their ledger
   contribution is still the right one.
3. SEMA-37 states the invariant the fix exists to make true: on a closed day,
   `sku_demand_daily.lost_units` equals the sum of the `stockout_events`
   `lost_quantity` written for it — at (location, product, day) grain, with a
   FULL OUTER JOIN so a pair missing from either side cannot vanish.

No database here. The delete's SQL is answered by a scripted cursor; the live
end-to-end proof (two passes over the same window, before and after the fix) was
run on a scratch data dir inside the test container and is recorded on the card.
"""
import ast
from datetime import date
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
GEN_MAIN = REPO / "grocery" / "generator" / "main.py"

DAY = date(2026, 11, 14)


class _Cursor:
    """Records statements; `rowcount` is whatever the delete "matched"."""

    def __init__(self, rowcount: int = 0):
        self.executed = []
        self.rowcount = rowcount
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.closed = True
        return False

    def execute(self, sql, params=None):
        self.executed.append((sql, params))


class _Conn:
    def __init__(self, cursor: _Cursor):
        self._cursor = cursor
        self.commits = 0

    def cursor(self):
        return self._cursor

    def commit(self):
        self.commits += 1


def _reset(cursor: _Cursor):
    from grocery.generator.models import inventory
    conn = _Conn(cursor)
    return inventory.reset_demand_ledger_day(conn, DAY), conn


# ---------------------------------------------------------------------------
# 1. the reset itself
# ---------------------------------------------------------------------------
def test_reset_deletes_exactly_the_given_day_and_commits():
    cur = _Cursor(rowcount=7)
    cleared, conn = _reset(cur)

    assert cleared == 7
    assert conn.commits == 1, "the reset must be durable on its own"
    assert len(cur.executed) == 1, (
        "one statement, not one per store-SKU: %r" % (cur.executed,))
    sql, params = cur.executed[0]
    assert sql.startswith("DELETE FROM inv.sku_demand_daily"), sql
    assert "WHERE demand_date = %s" in sql, (
        "the reset is scoped to a day; an unscoped delete would empty the whole "
        "ledger: %r" % sql)
    assert params == (DAY,), params


def test_reset_reports_zero_when_the_day_holds_nothing():
    """A day the generator is about to write from scratch usually has no rows —
    the call must be free, and it must be a no-op rather than a silent skip."""
    cleared, conn = _reset(_Cursor(rowcount=0))
    assert cleared == 0
    assert conn.commits == 1


# ---------------------------------------------------------------------------
# 2. the call site
# ---------------------------------------------------------------------------
def _run_backfill_source() -> str:
    src = GEN_MAIN.read_text(encoding="utf-8")
    tree = ast.parse(src)
    fn = next(node for node in tree.body
              if isinstance(node, ast.FunctionDef) and node.name == "run_backfill")
    segment = ast.get_source_segment(src, fn)
    assert segment is not None, "run_backfill source could not be read back"
    return segment


def test_run_backfill_resets_a_day_it_owns_from_hour_zero():
    body = _run_backfill_source()
    call = "inventory.reset_demand_ledger_day(conn, cur_date)"
    assert call in body, (
        "run_backfill no longer resets the day's ledger before writing it from "
        "hour 0 — a re-generated day accumulates on top of itself (t_7e719944)")

    guard = body.index("if plan['day_was_empty']:")
    assert guard < body.index(call), (
        "the reset must be guarded by `plan['day_was_empty']`: a day that holds "
        "sales rows is RESUMED after its newest row, and its earlier hours' "
        "ledger rows are still the right ones")

    assert body.index("if plan['punch_repair_only']:") < body.index(call), (
        "the punch-repair branch writes no sales, so it must never reach the "
        "reset")
    assert body.index(call) < body.index("for hour in range(start_hour, end_hour + 1):"), (
        "the reset has to happen BEFORE the first hourly flush accumulates into "
        "the day")


# ---------------------------------------------------------------------------
# 3. the assertion that keeps it visible
# ---------------------------------------------------------------------------
def _sema37():
    from grocery.generator.tests import cross_schema_integrity as csi
    return next(spec for spec in csi.ASSERTIONS if spec.id == "SEMA-37")


def test_sema37_compares_the_ledger_with_the_event_feed_at_pair_grain():
    sql = _sema37().sql
    upper = sql.upper()

    assert "INV.SKU_DEMAND_DAILY" in upper and "INV.STOCKOUT_EVENTS" in upper
    assert "LOST_UNITS" in upper and "LOST_QUANTITY" in upper, (
        "the assertion must compare the ledger's lost_units with the feed's "
        "lost_quantity, or it asserts nothing about this defect")
    assert "FULL OUTER JOIN" in upper, (
        "an inner join would hide a store-SKU-day the ledger never wrote, and a "
        "left join would hide one written only by the ledger")
    assert "DEMAND_DATE" in upper and "LOCATION_ID" in upper
    assert "< CURRENT_DATE" in upper, (
        "a partial day is a snapshot of an in-flight pass, not a disagreement")
