"""The price-history bootstrap guard: seed once, on an EMPTY table (t_a8d65c28).

THE DEFECT
==========
`seed_price_history` used to skip only when some row predated
`pricing.price_history_backfill_days` (90). That is the one state a source
retention prune *creates*: the prune deletes every row older than its cutoff
and leaves the window's rows behind, so the table always ends up with "nothing
older than 90 days" — and every generator restart re-inserted the 90-day walk
the prune had just deleted. Measured on dev/106, 2026-12-07: retention deleted
4,455 rows older than the 2026-11-06 cutoff at 13:03 EST; the 13:32 EST restart
(`first_run=0`, data dir untouched) had all 4,455 back by 13:50, on the walk's
7-day grid from `today - 90` to `today - 34`.

WHAT THESE TESTS PIN
====================
1. an EMPTY table still gets the full walk (fresh-database coverage, the reason
   the seed exists — elasticity analysis);
2. the post-prune state — rows exist, none older than 90 days — seeds NOTHING;
3. an already-aged table still seeds nothing (the old behaviour is kept);
4. the guard is a plain existence probe: `SELECT 1 FROM pos.price_history LIMIT
   1`, not a predicate over `changed_at`, so no retention cutoff can make it
   fire again;
5. an empty catalogue returns before touching the database at all.

The fake connection evaluates the probe against the fixture rows the way
PostgreSQL would (`INTERVAL` queries look for an old row; a bare probe asks
whether any row exists), so test 2 really is red against the old predicate
rather than merely documenting the new one.
"""
from datetime import date, datetime, timedelta

import pytest

import grocery.generator.models.pos as pos
from grocery.generator.config import Config

TODAY = date.today()
MIDNIGHT = datetime(TODAY.year, TODAY.month, TODAY.day)
WINDOW = 90


# ---------------------------------------------------------------------------
# Fakes: a psycopg2-shaped connection that records statements and answers the
# existence probe from the fixture's rows.
# `execute_values` needs `cur.connection.encoding` and `cur.mogrify`.
# ---------------------------------------------------------------------------

class _RecordingCursor:
    def __init__(self, conn):
        self.conn = conn
        self.connection = conn
        self._fetchone = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        text = sql.decode() if isinstance(sql, (bytes, bytearray)) else sql
        self.conn.executed.append((text, params))
        self._fetchone = self.conn.answer_probe(text)

    def mogrify(self, template, args):
        # `execute_values` inlines rows through `mogrify`, so the row tuples
        # are visible here one at a time.
        self.conn.mogrified.append(tuple(args))
        return b'(row)'

    def fetchone(self):
        return self._fetchone

    def fetchall(self):
        return []


class FakeConn:
    """`rows` is the `pos.price_history.changed_at` population on disk."""

    def __init__(self, rows=()):
        self.rows = list(rows)
        self.executed = []
        self.mogrified = []
        self.commits = 0
        self.encoding = 'UTF8'

    def cursor(self, *a, **k):
        return _RecordingCursor(self)

    def commit(self):
        self.commits += 1

    def answer_probe(self, sql):
        """Answer a price_history probe the way the DB would.

        A `changed_at < NOW() - INTERVAL` predicate (the OLD guard) matches
        only a row older than the window; a bare `LIMIT 1` (the NEW guard)
        matches any row at all.
        """
        if 'price_history' not in sql:
            return None
        if 'INTERVAL' in sql:
            return (1,) if any(r < MIDNIGHT - timedelta(days=WINDOW) for r in self.rows) else None
        return (1,) if self.rows else None


def _catalogue(n=5, price=4.00):
    return [
        {'product_id': f'00000000-0000-0000-0000-{i:012d}', 'price': price}
        for i in range(n)
    ]


def _walk_size(n_products):
    """The number of points `sample_price_paths` writes per product.

    `days=90, steps=12` walks 90, 83, … 6 and then appends today (0), i.e. 14
    points per SKU — the walk grid seen on the re-seeded dev/106 table.
    """
    step_days = WINDOW // 12
    offsets = list(range(WINDOW, 0, -step_days))
    if offsets[-1] != 0:
        offsets.append(0)
    return len(offsets) * n_products


def _dates_written(conn):
    # records are (product_id, old_price, new_price, changed_at)
    return [row[3] for row in conn.mogrified]


def _post_prune_rows(days=31, per_day=3):
    """What a 31-day source prune leaves: only rows inside the window."""
    return [MIDNIGHT - timedelta(days=d) for d in range(days) for _ in range(per_day)]


# ---------------------------------------------------------------------------
# 1. A fresh database still gets the full walk
# ---------------------------------------------------------------------------

def test_empty_table_seeds_the_full_walk():
    conn = FakeConn(rows=[])
    products = _catalogue(5)

    pos.seed_price_history(conn, Config(), products)

    assert len(conn.mogrified) == _walk_size(len(products))
    assert conn.commits == 1
    dates = _dates_written(conn)
    assert min(dates) == MIDNIGHT - timedelta(days=WINDOW)
    # The newest point is today, so realtime continues from the seeded history.
    assert max(dates) == MIDNIGHT


# ---------------------------------------------------------------------------
# 2. The post-prune state seeds nothing — and the old guard WOULD have fired
# ---------------------------------------------------------------------------

def test_table_inside_the_window_is_not_re_seeded():
    """A prune leaves only the window's rows: non-empty, nothing older than 90 days."""
    rows = _post_prune_rows()
    # Teeth: this is exactly the state the old predicate ("any row older than
    # 90 days?") treated as "needs seeding", while the table is NOT empty.
    assert rows, "the post-prune fixture must leave rows behind"
    assert not [r for r in rows if r < MIDNIGHT - timedelta(days=WINDOW)], \
        "the fixture must be the state the OLD guard re-seeded"

    conn = FakeConn(rows=rows)
    pos.seed_price_history(conn, Config(), _catalogue(5))

    assert conn.mogrified == [], "a restart after a prune must not re-create it"
    assert conn.commits == 0


# ---------------------------------------------------------------------------
# 3. An already-aged table still seeds nothing (old behaviour kept)
# ---------------------------------------------------------------------------

def test_aged_table_is_not_re_seeded():
    rows = [MIDNIGHT - timedelta(days=120), MIDNIGHT - timedelta(days=95)]
    conn = FakeConn(rows=rows)
    pos.seed_price_history(conn, Config(), _catalogue(5))
    assert conn.mogrified == []
    assert conn.commits == 0


# ---------------------------------------------------------------------------
# 4. The guard is an existence probe, not a 90-day window predicate
# ---------------------------------------------------------------------------

def test_guard_asks_whether_the_table_is_empty():
    conn = FakeConn(rows=_post_prune_rows())
    pos.seed_price_history(conn, Config(), _catalogue(5))

    checks = [sql for sql, _ in conn.executed if 'price_history' in sql]
    assert checks == ["SELECT 1 FROM pos.price_history LIMIT 1"]
    assert 'INTERVAL' not in checks[0]
    assert 'changed_at' not in checks[0]


# ---------------------------------------------------------------------------
# 5. No catalogue, no SQL
# ---------------------------------------------------------------------------

def test_empty_catalogue_does_not_touch_the_database():
    conn = FakeConn(rows=[])
    pos.seed_price_history(conn, Config(), [])
    assert conn.executed == []
    assert conn.commits == 0
