"""
Keyset paging for `/support/ticket-comments` and `/support/ticket-actions`
(t_194a7be7).

Both ticket-table routes paged by OFFSET over ~3M-row tables:

    ORDER BY created_dt DESC, <id> DESC LIMIT %s OFFSET %s

so a deep page walked every skipped index entry — measured on the test/107
support DB 2026-12-27: 3.4 ms at offset 0, 469.7 ms at 1.4M, 950.1 ms at 2.8M
in-DB (`t_cbf61112`).  This card adds an optional keyset cursor beside the
untouched offset path:

* cursor pair `created_before` (timestamptz) + `created_before_id` (uuid) — the
  route runs the literal two-column row comparison
  `(created_dt, <id>) < (%s::timestamptz, %s::uuid)` at OFFSET 0
  (`ORDER BY created_dt DESC, <id> DESC LIMIT %s`), which plans as a single
  Index Scan on `idx_tcom_created` / `idx_tact_created` — measured flat
  2.1–3.4 ms at any depth;
* envelope: the offset path (no cursor) is byte-for-byte the old
  `{data, total, limit, offset}` — no extra keys, so the existing consumer is
  unchanged.  A cursor page adds `next_created_before` +
  `next_created_before_id` (the last row's cursor, or None on an empty page);
* `count=false` skips the per-page `COUNT(*)` and omits `total` from the
  envelope (default true keeps it);
* a cursor half without its partner, a cursor id that is not a UUID, or a
  cursor with a non-zero `offset`, is a 422.

Three halves, deliberately:

1. **source half (always runs, no fastapi, no postgres):** AST checks on the
   two route bodies in `base/api/main.py` — both SQL shapes, the row comparison,
   no CTE/cross-join seed, the params and defaults;
2. **behaviour half (runs where fastapi is installed — support's own CI job
   installs it and runs this blocking):** the route module is loaded with
   `query` replaced by a recorder, so the envelope, the 422s and the exact
   SQL/params are executed rather than described.  The grocery CI job has no
   fastapi and skips these (`pytest.importorskip`), the same split
   `test_contract_route_scoping.py` makes;
3. **live database half (skips unless `SUPPORT_TEST_DB` names an EMPTY scratch
   database):** applies `support/generator/schema.sql`, seeds a tie-heavy
   table, walks it page by page through the real route + real SQL, and
   prepends rows mid-walk — every seeded row lands exactly once (no gap, no
   duplicate).  The fixture refuses (skips) any database that already has
   `support.ticket_comments`, because it applies schema.sql and drops the
   schemas at teardown (pitfall F5 §19).  Run it with:

       SUPPORT_TEST_DB=postgresql://postgres:***@127.0.0.1:55432/postgres \
           pytest support/generator/tests/test_support_ticket_keyset_paging.py
"""
import ast
import datetime
import importlib.util
import os
import pathlib
import re
import sys
import types
import uuid

import pytest

REPO = pathlib.Path(__file__).resolve().parents[3]
API_SRC = REPO / "base" / "api" / "main.py"
API_DIR = API_SRC.parent
SCHEMA = REPO / "support" / "generator" / "schema.sql"

# a CTE seed looks like "(WITH x AS (" / "WITH x AS (" — the 845 ms shape
_CTE_RE = re.compile(r"(?:^|\()\s*WITH\s+[A-Z_][A-Z0-9_]*\s+AS\s*\(")

# (route path, SQL tiebreaker == response id key)
ROUTES = (
    ("/support/ticket-comments", "comment_id"),
    ("/support/ticket-actions", "action_id"),
)

ROWS_WHEN = datetime.datetime(2026, 12, 27, 1, 0, 0, 123456,
                              tzinfo=datetime.timezone(datetime.timedelta(hours=-5)))


# ── source half: the SQL shapes, no deps ────────────────────────────────────

def _route_node(path):
    source = API_SRC.read_text()
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for decorator in node.decorator_list:
            if not isinstance(decorator, ast.Call) or not decorator.args:
                continue
            target = decorator.args[0]
            if isinstance(target, ast.Constant) and target.value == path:
                return source, node
    raise AssertionError(f"route {path} not found in base/api/main.py")


def _route_source(path):
    source, node = _route_node(path)
    return ast.get_source_segment(source, node)


def _route_params(path):
    _source, node = _route_node(path)
    args = node.args.args[-len(node.args.defaults):] if node.args.defaults else []
    return {arg.arg: ast.unparse(default)
            for arg, default in zip(args, node.args.defaults)}


@pytest.mark.parametrize("path,tiebreaker", ROUTES)
def test_cursor_branch_is_the_literal_two_column_row_comparison(path, tiebreaker):
    """The measured 2 ms plan is a literal ROW comparison, not a joined seed.

    The CTE/cross-join formulation planned as Nested Loop + Join Filter and took
    845 ms on the same data (t_cbf61112) — this pins the shape that plans as one
    Index Scan with no Sort.
    """
    src = _route_source(path)
    assert (f"(created_dt, {tiebreaker}) < (%s::timestamptz, %s::uuid)") in src, (
        f"{path} cursor branch is not the literal two-column row comparison on "
        f"(created_dt, {tiebreaker})")
    sql_parts = [
        part for part in src.split('"""')
        if "SELECT " in part and f"ORDER BY created_dt DESC, {tiebreaker}" in part
    ]
    cursor_branch = [part for part in sql_parts if "OFFSET %s" not in part]
    assert cursor_branch, (
        f"{path} has no cursor SQL (`ORDER BY created_dt DESC, {tiebreaker} DESC "
        "LIMIT %s`, no OFFSET)")
    for part in sql_parts:
        upper = part.upper()
        assert "CROSS JOIN" not in upper, (
            f"{path} must not formulate the cursor as a CTE/cross-join seed")
        assert not _CTE_RE.search(upper), (
            f"{path} must not formulate the cursor as a CTE seed: {part[:200]}")
    assert any("LIMIT %s OFFSET %s" in part for part in sql_parts), (
        f"{path} lost its untouched OFFSET branch")


@pytest.mark.parametrize("path,tiebreaker", ROUTES)
def test_offset_branch_and_defaults_are_unchanged(path, tiebreaker):
    src = _route_source(path)
    assert f"ORDER BY created_dt DESC, {tiebreaker} DESC LIMIT %s OFFSET %s" in src
    params = _route_params(path)
    assert params["limit"].startswith("Query(500, le=5000)"), params["limit"]
    assert params["offset"] == "0", params["offset"]
    assert params["created_before"] == "None", params["created_before"]
    assert params["created_before_id"] == "None", params["created_before_id"]
    assert params["count"] == "True", params["count"]
    # the cursor fields the envelope carries are named in the route source
    assert "next_created_before" in src and "next_created_before_id" in src
    assert f'rows[-1]["{tiebreaker}"]' in src


# ── behaviour half: the route module executed with a recording query ────────

def _load_api() -> types.ModuleType:
    """`base/api/main.py` as a module, without leaving its dir on sys.path.

    Same loader shape as `test_contract_route_scoping._load_api`: main.py
    imports its siblings (`csv_export`, `generator_reset`) as plain modules
    because the build copies the three files into `/app/api` together, so that
    directory must be importable only while the module body executes.
    """
    sys.path.insert(0, str(API_DIR))
    try:
        spec = importlib.util.spec_from_file_location(
            "verisim_base_api_main_keyset_paging", API_SRC)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        try:
            sys.path.remove(str(API_DIR))
        except ValueError:  # pragma: no cover - someone else removed it first
            pass
    return module


def _fake_row(id_key, *, when):
    """One RealDictCursor-shaped row: UUID id + tz-aware datetime (as psycopg2)."""
    return {
        id_key: uuid.UUID(int=when.microsecond + 1),
        "ticket_id": uuid.uuid4(),
        "author_type": "agent",
        "action_type": "created",
        "from_value": None,
        "to_value": None,
        "author_id": uuid.uuid4(),
        "performed_by": uuid.uuid4(),
        "body": "row",
        "is_internal": False,
        "created_dt": when,
    }


class _Recorder:
    """Stubs `query` for the route module: counts COUNT(*) and returns pages."""

    def __init__(self, rows, total):
        self.rows = rows
        self.total = total
        self.calls = []

    def __call__(self, sql, params, industry):
        self.calls.append((sql, list(params), industry))
        if sql.lstrip().startswith("SELECT COUNT"):
            return [{"n": self.total}]
        return [dict(r) for r in self.rows]


@pytest.fixture(scope="module")
def api() -> types.ModuleType:
    pytest.importorskip(
        "fastapi",
        reason=("the generator test job that runs this suite without fastapi "
                "installed still gets the source half above; support's own job "
                "installs fastapi and runs these"))
    pytest.importorskip("httpx", reason="fastapi TestClient needs httpx")
    return _load_api()


@pytest.fixture
def client(api):
    from fastapi.testclient import TestClient

    # no `with` on purpose: entering the context runs the app lifespan, which
    # opens a real psycopg2 pool for every configured industry. These cases are
    # DB-free (query is replaced per test).
    return TestClient(api.app, raise_server_exceptions=False)


@pytest.mark.parametrize("path,tiebreaker", ROUTES)
def test_offset_path_envelope_is_exactly_the_old_four_keys(api, client, monkeypatch,
                                                           path, tiebreaker):
    """`?limit=&offset=` returns the same envelope a pre-t_194a7be7 consumer read.

    Key SET and ORDER are pinned: an additive key on the offset path would break
    the byte-for-byte backwards-compatibility promise.
    """
    rows = [_fake_row(tiebreaker, when=ROWS_WHEN - datetime.timedelta(seconds=i))
            for i in range(3)]
    rec = _Recorder(rows, 42)
    monkeypatch.setattr(api, "query", rec)

    resp = client.get(path, params={"limit": 3, "offset": 0})
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert list(body) == ["data", "total", "limit", "offset"], (
        f"{path} offset envelope changed: {list(body)}")
    assert body["total"] == 42 and body["limit"] == 3 and body["offset"] == 0
    assert [r[tiebreaker] for r in body["data"]] == [str(r[tiebreaker]) for r in rows]

    (count_sql, count_params, _), (row_sql, row_params, _) = rec.calls
    assert count_sql.startswith("SELECT COUNT(*) AS n FROM")
    assert count_params == []
    assert "LIMIT %s OFFSET %s" in row_sql
    assert row_params[-2:] == [3, 0], row_params[-2:]


@pytest.mark.parametrize("path,tiebreaker", ROUTES)
def test_cursor_page_runs_the_row_comparison_at_offset_zero(api, client, monkeypatch,
                                                            path, tiebreaker):
    rows = [_fake_row(tiebreaker, when=ROWS_WHEN - datetime.timedelta(seconds=i))
            for i in range(2)]
    rec = _Recorder(rows, 42)
    monkeypatch.setattr(api, "query", rec)
    cursor_dt = "2026-12-27T02:00:00.000001-05:00"
    cursor_id = str(uuid.UUID(int=7))

    resp = client.get(path, params={"limit": 2, "created_before": cursor_dt,
                                    "created_before_id": cursor_id})
    assert resp.status_code == 200, resp.text
    body = resp.json()

    (_count_sql, count_params, _), (row_sql, row_params, _) = rec.calls
    assert count_params == []  # no filters: total counts the whole table
    assert f"(created_dt, {tiebreaker}) < (%s::timestamptz, %s::uuid)" in row_sql
    assert "OFFSET" not in row_sql.upper(), (
        f"{path} cursor branch must run at OFFSET 0; SQL was:\n{row_sql}")
    assert row_params[-3] == datetime.datetime.fromisoformat(cursor_dt)
    assert row_params[-2] == cursor_id and row_params[-1] == 2

    assert list(body) == ["data", "total", "limit", "offset",
                          "next_created_before", "next_created_before_id"]
    assert body["total"] == 42 and body["limit"] == 2 and body["offset"] == 0
    assert body["next_created_before"] == rows[-1]["created_dt"].isoformat()
    assert body["next_created_before_id"] == str(rows[-1][tiebreaker])


@pytest.mark.parametrize("path,tiebreaker", ROUTES)
def test_cursor_page_count_false_skips_the_count_and_omits_total(api, client,
                                                                 monkeypatch, path,
                                                                 tiebreaker):
    rows = [_fake_row(tiebreaker, when=ROWS_WHEN)]
    rec = _Recorder(rows, 42)
    monkeypatch.setattr(api, "query", rec)

    resp = client.get(path, params={"limit": 1, "count": "false",
                                    "created_before": "2026-12-27T02:00:00-05:00",
                                    "created_before_id": str(uuid.UUID(int=7))})
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert len(rec.calls) == 1, "count=false still ran the COUNT(*) query"
    assert "total" not in body, f"count=false must omit total: {sorted(body)}"
    assert list(body) == ["data", "limit", "offset",
                          "next_created_before", "next_created_before_id"]
    assert body["next_created_before"] == rows[-1]["created_dt"].isoformat()


@pytest.mark.parametrize("path,tiebreaker", ROUTES)
def test_empty_cursor_page_carries_null_next_cursor(api, client, monkeypatch, path,
                                                    tiebreaker):
    rec = _Recorder([], 0)
    monkeypatch.setattr(api, "query", rec)
    resp = client.get(path, params={"count": "false",
                                    "created_before": "2026-12-27T02:00:00-05:00",
                                    "created_before_id": str(uuid.UUID(int=7))})
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["data"] == []
    assert body["next_created_before"] is None
    assert body["next_created_before_id"] is None


@pytest.mark.parametrize("path,tiebreaker", ROUTES)
def test_cursor_validation_is_422(api, client, monkeypatch, path, tiebreaker):
    """Every malformed cursor combination is a 422, never a silent preference."""
    rec = _Recorder([], 0)
    monkeypatch.setattr(api, "query", rec)
    good_id = str(uuid.UUID(int=7))

    cases = [
        ("half a cursor (created_before only)",
         {"created_before": "2026-12-27T02:00:00-05:00"}),
        ("half a cursor (created_before_id only)",
         {"created_before_id": good_id}),
        ("cursor + non-zero offset",
         {"created_before": "2026-12-27T02:00:00-05:00",
          "created_before_id": good_id, "offset": 100}),
        ("cursor + negative offset",
         {"created_before": "2026-12-27T02:00:00-05:00",
          "created_before_id": good_id, "offset": -1}),
        ("created_before_id is not a UUID",
         {"created_before": "2026-12-27T02:00:00-05:00",
          "created_before_id": "not-a-uuid"}),
    ]
    for label, params in cases:
        resp = client.get(path, params=params)
        assert resp.status_code == 422, (
            f"{path}: {label} answered {resp.status_code}, expected 422: {resp.text[:200]}")
        assert "created_before" in resp.json().get("detail", "")
    assert not rec.calls, "a rejected cursor must never reach the database"

    # offset=0 is the default and agrees with cursor paging — tolerated.
    ok = client.get(path, params={"created_before": "2026-12-27T02:00:00-05:00",
                                  "created_before_id": good_id, "offset": 0,
                                  "count": "false"})
    assert ok.status_code == 200, ok.text


# ── live database half: a real cursor walk on a seeded tie-heavy table ──────

TIE_WIDTH = 6
COMMENT_SEED = 53
ACTION_SEED = 47
PAGE = 7


def _dsn():
    return os.environ.get("SUPPORT_TEST_DB")


@pytest.fixture(scope="module")
def scratch_conn():
    dsn = _dsn()
    if not dsn:
        pytest.skip(
            "SUPPORT_TEST_DB not set — the cursor-walk test needs an EMPTY "
            "scratch Postgres database (it applies support/generator/schema.sql "
            "and drops the schemas at teardown)")
    psycopg2 = pytest.importorskip("psycopg2")
    try:
        conn = psycopg2.connect(dsn, connect_timeout=5)
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"SUPPORT_TEST_DB is not reachable: {exc}")
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('support.ticket_comments')")
        existing = cur.fetchone()[0]
        if existing is not None:
            conn.close()
            pytest.skip(
                "SUPPORT_TEST_DB already has support.ticket_comments — this "
                "fixture applies schema.sql and drops the schemas at teardown, "
                "so it refuses any database that is not empty")
        cur.execute(SCHEMA.read_text())
    try:
        yield conn
    finally:
        with conn.cursor() as cur:
            for schema in ("hr", "support", "voice", "chat", "survey",
                           "training", "control"):
                cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        conn.close()


@pytest.fixture(scope="module")
def ticket_id(scratch_conn):
    """One queue, customer and ticket — every seeded child row hangs off it."""
    with scratch_conn.cursor() as cur:
        cur.execute(
            "INSERT INTO support.queues (queue_id, code, name) "
            "VALUES (gen_random_uuid(), 'KEY', 'Keyset test queue') RETURNING queue_id")
        queue_id = cur.fetchone()[0]
        cur.execute(
            "INSERT INTO support.customers (customer_id, first_name, last_name, "
            "email, signup_date) VALUES (gen_random_uuid(), 'Ke', 'Yset', "
            "gen_random_uuid()::text || '@example.com', DATE '2026-01-01') "
            "RETURNING customer_id")
        customer_id = cur.fetchone()[0]
        cur.execute(
            "INSERT INTO support.tickets (ticket_id, customer_id, queue_id, subject, "
            "channel, created_dt) VALUES (gen_random_uuid(), %s, %s, "
            "'keyset paging seed', 'email', %s) RETURNING ticket_id",
            (customer_id, queue_id,
             datetime.datetime(2026, 12, 27, tzinfo=datetime.timezone.utc)))
        return cur.fetchone()[0]


class _OneConnPool:
    """pool_for() stand-in handing out the fixture's single connection."""

    def __init__(self, conn):
        self._conn = conn

    def getconn(self):
        return self._conn

    def putconn(self, conn):
        return None


def _seed_rows(conn, id_key, ticket):
    """Reset both child tables to a deterministic tie-heavy seed; return id set.

    `TIE_WIDTH` rows share every `created_dt` instant, so page boundaries land
    inside tie clusters at every page size that is not a multiple of it.
    """
    base = datetime.datetime(2026, 12, 27, 1, 0, tzinfo=datetime.timezone.utc)
    with conn.cursor() as cur:
        cur.execute("DELETE FROM support.ticket_comments")
        cur.execute("DELETE FROM support.ticket_actions")
        if id_key == "comment_id":
            rows = [(str(uuid.UUID(int=1000 + i)), str(ticket), "agent", f"c {i}",
                     bool(i % 2),
                     base + datetime.timedelta(seconds=i // TIE_WIDTH))
                    for i in range(COMMENT_SEED)]
            cur.executemany(
                "INSERT INTO support.ticket_comments (comment_id, ticket_id, "
                "author_type, body, is_internal, created_dt) "
                "VALUES (%s::uuid, %s::uuid, %s, %s, %s, %s)", rows)
            lo, hi = 1000, 1000 + COMMENT_SEED
        else:
            rows = [(str(uuid.UUID(int=5000 + i)), str(ticket), "created",
                     base + datetime.timedelta(seconds=i // (TIE_WIDTH - 1)))
                    for i in range(ACTION_SEED)]
            cur.executemany(
                "INSERT INTO support.ticket_actions (action_id, ticket_id, "
                "action_type, created_dt) "
                "VALUES (%s::uuid, %s::uuid, %s, %s)", rows)
            lo, hi = 5000, 5000 + ACTION_SEED
        table = ("support.ticket_comments" if id_key == "comment_id"
                 else "support.ticket_actions")
        cur.execute(f"SELECT {id_key}::text FROM {table}")
        ids = {r[0] for r in cur.fetchall()}
    assert len(ids) == (hi - lo), f"seed lost rows: {len(ids)} of {hi - lo}"
    return ids


def _live_client(api, monkeypatch, conn):
    from fastapi.testclient import TestClient

    monkeypatch.setattr(api, "pool_for", lambda industry: _OneConnPool(conn))
    return TestClient(api.app, raise_server_exceptions=False)


def _walk(client, path, id_key, limit):
    """First page by OFFSET, then every page by keyset cursor."""
    first = client.get(path, params={"limit": limit, "offset": 0})
    assert first.status_code == 200, first.text
    page = first.json()
    assert list(page) == ["data", "total", "limit", "offset"], (
        f"first page (offset path) envelope changed: {list(page)}")
    rows = list(page["data"])
    if not rows:
        return rows
    cursor_dt = rows[-1]["created_dt"]
    cursor_id = rows[-1][id_key]
    while len(page["data"]) == limit:
        resp = client.get(path, params={
            "limit": limit, "count": "false",
            "created_before": cursor_dt, "created_before_id": cursor_id,
        })
        assert resp.status_code == 200, resp.text
        page = resp.json()
        assert "total" not in page, "count=false cursor page still carried total"
        assert "next_created_before" in page
        batch = page["data"]
        if not batch:
            break
        rows.extend(batch)
        cursor_dt = page["next_created_before"]
        cursor_id = page["next_created_before_id"]
    return rows


def _assert_total_order(rows, id_key):
    """Strictly descending by (created_dt, id) — no duplicates, no gaps."""
    keys = [(r["created_dt"], r[id_key]) for r in rows]
    assert keys == sorted(keys, reverse=True), (
        "rows are not strictly decreasing in (created_dt, id): the cursor "
        "comparison lost its tiebreaker")
    assert len({r[id_key] for r in rows}) == len(rows), "a row was returned twice"


@pytest.mark.parametrize("path,tiebreaker", ROUTES)
def test_cursor_walk_lands_every_seeded_row_exactly_once(scratch_conn, ticket_id,
                                                         api, monkeypatch, path,
                                                         tiebreaker):
    """53 seeded rows over 9 tie instants, page size 7 — every row once."""
    seeded = _seed_rows(scratch_conn, tiebreaker, ticket_id)
    client = _live_client(api, monkeypatch, scratch_conn)

    rows = _walk(client, path, tiebreaker, PAGE)
    ids = [r[tiebreaker] for r in rows]
    assert len(ids) == len(seeded), (
        f"{path}: cursor walk landed {len(ids)} rows but the seeded table holds "
        f"{len(seeded)} — a row was lost or duplicated across a page boundary")
    assert set(ids) == seeded
    _assert_total_order(rows, tiebreaker)


@pytest.mark.parametrize("path,tiebreaker", ROUTES)
def test_cursor_walk_survives_rows_prepended_mid_walk(scratch_conn, ticket_id, api,
                                                      monkeypatch, path, tiebreaker):
    """The moving-head case: rows land above the cursor AND on its tie boundary.

    An OFFSET walk re-reads rows when the head moves (why data-lab needed a 20%
    overlap). A keyset cursor is strictly older than the last row returned, so:
    * rows newer than the cursor (and same-instant rows with a LARGER id) can
      never appear in the in-progress walk — no duplicate;
    * a row on the cursor's own instant with a SMALLER id sorts after the cursor
      and IS returned — no gap;
    * every originally seeded row still lands exactly once.
    """
    original = _seed_rows(scratch_conn, tiebreaker, ticket_id)
    client = _live_client(api, monkeypatch, scratch_conn)

    first = client.get(path, params={"limit": PAGE, "offset": 0}).json()
    seen = [r[tiebreaker] for r in first["data"]]
    cursor_dt = first["data"][-1]["created_dt"]
    cursor_id = first["data"][-1][tiebreaker]

    # prepend after page 1: two rows above the head, one on the cursor instant
    # with a LARGER id (must be excluded), one on the cursor instant with a
    # SMALLER id (must be returned — the row comparison's tie half)
    below_id = str(uuid.UUID(int=1))
    above_id = str(uuid.UUID(int=2 ** 127))
    newer = datetime.datetime(2026, 12, 27, 2, 0, tzinfo=datetime.timezone.utc)
    cursor_when = datetime.datetime.fromisoformat(cursor_dt)
    prepended_above = []
    with scratch_conn.cursor() as cur:
        for pid, when in [
            (str(uuid.UUID(int=2 ** 126)), newer),
            (str(uuid.UUID(int=2 ** 126 + 1)), newer),
            (above_id, cursor_when),
            (below_id, cursor_when),
        ]:
            if tiebreaker == "comment_id":
                cur.execute(
                    "INSERT INTO support.ticket_comments (comment_id, ticket_id, "
                    "author_type, body, is_internal, created_dt) VALUES "
                    "(%s::uuid, %s::uuid, 'system', 'prepended', false, %s)",
                    (pid, ticket_id, when))
            else:
                cur.execute(
                    "INSERT INTO support.ticket_actions (action_id, ticket_id, "
                    "action_type, created_dt) VALUES (%s::uuid, %s::uuid, "
                    "'created', %s)", (pid, ticket_id, when))
            if pid != below_id:
                prepended_above.append(pid)

    while True:
        resp = client.get(path, params={
            "limit": PAGE, "count": "false",
            "created_before": cursor_dt, "created_before_id": cursor_id,
        })
        assert resp.status_code == 200, resp.text
        body = resp.json()
        batch = body["data"]
        if not batch:
            break
        seen.extend(r[tiebreaker] for r in batch)
        cursor_dt = body["next_created_before"]
        cursor_id = body["next_created_before_id"]
        assert cursor_dt is not None, "a non-empty cursor page returned no next cursor"

    assert len(seen) == len(set(seen)), (
        f"{path}: a row appeared twice across the mid-walk prepend — {len(seen)} "
        f"returned for {len(set(seen))} distinct ids")
    missing = original - set(seen)
    assert not missing, (
        f"{path}: the in-progress walk lost {len(missing)} seeded row(s) after "
        "the prepend")
    assert below_id in set(seen), (
        f"{path}: a row on the cursor's own instant with a smaller id was skipped "
        "— the cursor comparison is not the two-column row comparison")
    assert not (set(seen) & set(prepended_above)), (
        f"{path}: a row prepended above/at the cursor was returned by the "
        "in-progress walk; the cursor comparison is not strict in (created_dt, id)")
    unexpected = set(seen) - original - {below_id}
    assert not unexpected, f"{path}: unexpected rows in the walk: {sorted(unexpected)}"

    # a fresh walk from the head sees every row now in the table once
    fresh = _walk(client, path, tiebreaker, PAGE)
    fresh_ids = [r[tiebreaker] for r in fresh]
    assert len(fresh_ids) == len(set(fresh_ids))
    assert set(fresh_ids) == original | set(prepended_above) | {below_id}
    _assert_total_order(fresh, tiebreaker)
