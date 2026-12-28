"""The `/health` payload the API serves is the one the Streamlit UI reads.

t_5797360b. Found reviewing the 1.3.13 images: `base/ui/app.py::get_available_industries`
asked `/health` for DB health under the key ``industries``:

    db_healthy = [slug for slug, ok in r.json().get("industries", {}).items() if ok]

while `base/api/main.py::health` has only ever answered

    {"status": "healthy",   "details": {"support": "healthy"}}
    {"status": "unhealthy", "details": {"support": "unhealthy: …"}}   # HTTP 503

`available` was therefore always `[]`, and every page load took the
`st.error(f"Cannot reach API at …")` + `st.stop()` branch — the dashboard was dead
in every published image while Streamlit's own `/_stcore/health` still answered
200 (the smoke check that let it ship measured that endpoint). The last change to
either file was the 2026-11-23 import commit, so every image carried the pair.

THE CONTRACT IS `details`
=========================
Not a choice made here: data-lab's readiness sensor
(`airflow/dags/verisim_readiness.py`) decides readiness on
`details[<industry>] == "healthy"`, and `support_ingest_api.py` requires a
`support` key under `details`. So the API is the side that stays and the UI is
the side that was wrong. The status VALUE is a string — `"healthy"` or
`"unhealthy: <error>"` — so the UI must compare it to the literal `"healthy"`:
`if ok` on a string counts `"unhealthy: …"` as truthy and would offer a dead DB
as soon as only the key was corrected.

TWO HALVES, AS IN `test_contract_route_scoping.py`
==================================================
* **Source half (no dependencies, runs in every CI job).** `health()`'s returned
  dict keys and the `.get(...)` key `get_available_industries` reads are parsed
  out of `base/api/main.py` and `base/ui/app.py` with `ast` and asserted equal —
  the drift this card is about cannot be reintroduced in either file alone.
* **Behaviour half (needs fastapi + streamlit + pandas + plotly).**
  `base/api/main.py::health()` is EXECUTED with its DB pool replaced, producing
  the real per-industry payload; that exact payload is served by a local stub
  HTTP server and `base/ui/app.py` is executed against it under
  `streamlit.testing.v1.AppTest`. The dashboard must render (no error widget,
  title and tabs present). Change the payload shape at either end and this
  fails instead of a browser discovering it on a published image.

Support's blocking generator-test job installs fastapi, streamlit, pandas and
plotly and runs both halves; the grocery workflow's generator job (no fastapi)
still runs the source half.

Gas-station has its own copy — `gas-station/generator/tests/test_gas_ui_health_contract.py`
(t_892482aa) — because its blocking CI job runs only `gas-station/generator/tests/`;
that job now installs the same UI deps so both halves run there too. The two files
pin the SAME shared pair (`base/api/main.py::health` → `base/ui/app.py`), so a change
to either side must be carried into both.
"""
import ast
import importlib.util
import json
import pathlib
import sys
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

REPO = pathlib.Path(__file__).resolve().parents[3]
API_DIR = REPO / "base" / "api"
API_SRC = API_DIR / "main.py"
UI_SRC = REPO / "base" / "ui" / "app.py"

#: The industries whose standalone images ship this UI + API pair.
INDUSTRIES = ("support", "grocery")

#: The only status string the API writes for a reachable DB.
HEALTHY_STATUS = "healthy"

#: Function names on each side of the contract.
API_HEALTH_DEF = "health"
UI_LOOKUP_DEF = "get_available_industries"


# ── source half: no dependencies, so it runs in every job ────────────────────

def _fn(tree: ast.Module, name: str) -> ast.FunctionDef:
    fn = next((n for n in ast.walk(tree)
               if isinstance(n, ast.FunctionDef) and n.name == name), None)
    assert fn is not None, f"{name}() is gone from the file this test pins"
    return fn


def _api_health_response_keys() -> list:
    """Every dict `health()` returns, healthy or unhealthy branch.

    Unhealthy is wrapped in `JSONResponse({...}, status_code=503)`, healthy is
    the bare dict — both must carry the same keys.
    """
    fn = _fn(ast.parse(API_SRC.read_text()), API_HEALTH_DEF)
    keys = []
    for node in ast.walk(fn):
        if not isinstance(node, ast.Return) or node.value is None:
            continue
        value = node.value
        if isinstance(value, ast.Call):          # JSONResponse({...}, status_code=503)
            literal_dicts = [a for a in value.args if isinstance(a, ast.Dict)]
            assert literal_dicts, (
                "health()'s JSONResponse no longer wraps a dict literal, so the "
                "payload keys cannot be pinned from source")
            value = literal_dicts[0]
        if isinstance(value, ast.Dict):
            assert all(isinstance(k, ast.Constant) for k in value.keys), (
                "health()'s response dict now unpacks keys — it can no longer be "
                "pinned from source")
            keys.append({ast.literal_eval(k) for k in value.keys})
    assert keys, "health() returns no dict literal — nothing to pin"
    return keys


def _ui_health_keys_read() -> set:
    """String keys `get_available_industries` reads from the /health JSON."""
    fn = _fn(ast.parse(UI_SRC.read_text()), UI_LOOKUP_DEF)
    return {
        node.args[0].value
        for node in ast.walk(fn)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute) and node.func.attr == "get"
        and node.args and isinstance(node.args[0], ast.Constant)
        and isinstance(node.args[0].value, str)
    }


def test_health_answers_status_plus_details_on_both_branches():
    """The API's payload shape, fixed because data-lab reads `details`."""
    for keys in _api_health_response_keys():
        assert keys == {"status", "details"}, (
            f"health() answers {sorted(keys)}; data-lab's readiness sensor and "
            "support_ingest_api read `details[<industry>]`, so 'details' is the "
            "contract — and the UI reads the same key (this file pins the pair)")


def test_the_ui_reads_the_key_the_api_answers():
    """No drift in either file alone: UI reads exactly the API's data key."""
    api_payload_keys = _api_health_response_keys()
    api_data_keys = set.intersection(*api_payload_keys) - {"status"}
    assert api_data_keys == {"details"}, api_data_keys
    assert _ui_health_keys_read() == api_data_keys, (
        f"{UI_LOOKUP_DEF}() reads {sorted(_ui_health_keys_read())} from /health, "
        f"but the API serves the per-industry map under {sorted(api_data_keys)} — "
        "this is the t_5797360b defect: an empty map makes every page load hit "
        "the 'Cannot reach API' guard and st.stop()")


def test_the_ui_counts_only_the_exact_healthy_status_as_up():
    """`details` values are STRINGS; `"unhealthy: …"` must not be truthy as up."""
    fn = _fn(ast.parse(UI_SRC.read_text()), UI_LOOKUP_DEF)
    comparisons = [
        node for node in ast.walk(fn)
        if isinstance(node, ast.Compare)
        and any(isinstance(op, ast.Eq) for op in node.ops)
        and any(isinstance(c, ast.Constant) and c.value == HEALTHY_STATUS
                for c in node.comparators)
    ]
    assert comparisons, (
        f"{UI_LOOKUP_DEF}() no longer compares an industry's status to the "
        f"literal {HEALTHY_STATUS!r} — the details values are strings "
        "(\"healthy\" / \"unhealthy: <error>\"), so a truthiness test reports a "
        "dead database as up")


# ── behaviour half: executes the API handler and the Streamlit app ───────────

def _load_api():
    """`base/api/main.py` as a module, without leaving its directory on sys.path.

    Same reason as `test_contract_route_scoping._load_api`: main.py imports its
    siblings (`csv_export`, `generator_reset`) as plain modules because the image
    copies the three files into `/app/api` together.
    """
    pytest.importorskip(
        "fastapi",
        reason=("the behaviour half loads base/api/main.py, which imports "
                "fastapi; support's CI generator-test job installs it and runs "
                "this, the grocery job does not"))
    sys.path.insert(0, str(API_DIR))
    try:
        spec = importlib.util.spec_from_file_location(
            "verisim_base_api_main_ui_health", API_SRC)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        try:
            sys.path.remove(str(API_DIR))
        except ValueError:  # pragma: no cover - someone else removed it first
            pass
    return module


class _FakeCursor:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        # health()'s only statement is the reachability probe.
        assert sql == "SELECT 1", sql


class _FakeConn:
    def cursor(self, **kwargs):
        return _FakeCursor()


class _FakePool:
    """A DB pool that answers `SELECT 1`, or fails like an unreachable DB."""

    def __init__(self, up: bool = True):
        self.up = up

    def getconn(self):
        if not self.up:
            raise RuntimeError("connection refused")
        return _FakeConn()

    def putconn(self, conn):
        pass


@pytest.fixture(scope="module")
def api():
    """`base/api/main.py` loaded with no real database behind `pool_for`."""
    return _load_api()


def _real_health_payload(api_module, industry: str, db_up: bool = True):
    """Execute `health()` for a single-industry image.

    Returns `(http_status, body_dict)` exactly as the image would answer: 200
    with `{"status": "healthy", "details": {<industry>: "healthy"}}`, or — when
    the fake pool refuses — FastAPI's 503 `JSONResponse` body.
    """
    orig_dbs, orig_pool_for = api_module.INDUSTRY_DBS, api_module.pool_for
    api_module.INDUSTRY_DBS = {industry: f"verisim_{industry}"}
    api_module.pool_for = lambda slug: _FakePool(up=db_up)
    try:
        body = api_module.health()
    finally:
        api_module.INDUSTRY_DBS, api_module.pool_for = orig_dbs, orig_pool_for
    if hasattr(body, "status_code") and hasattr(body, "body"):   # JSONResponse
        return body.status_code, json.loads(body.body.decode())
    return 200, body


@pytest.mark.parametrize("industry", INDUSTRIES)
def test_health_produces_the_documented_payload(api, industry):
    """The real handler's healthy answer, executed — this is what the UI gets."""
    status, body = _real_health_payload(api, industry)

    assert status == 200
    assert body == {"status": "healthy", "details": {industry: "healthy"}}, body


@pytest.mark.parametrize("industry", INDUSTRIES)
def test_an_unreachable_db_is_a_503_with_a_truthy_unhealthy_string(api, industry):
    """Why the UI compares to "healthy": the unhealthy value is a non-empty str."""
    status, body = _real_health_payload(api, industry, db_up=False)

    assert status == 503
    assert body["status"] == "unhealthy"
    value = body["details"][industry]
    assert value.startswith("unhealthy:")
    assert value != HEALTHY_STATUS
    assert bool(value), "the unhealthy value is a non-empty string — truthy"


# ── a local stub API so AppTest drives the real app.py end to end ────────────

def _stub_payloads(industry: str) -> dict:
    """Benign minimal answers for the other routes app.py calls on first paint.

    Only `/health` is the subject of this test; these exist so the dashboard can
    finish rendering without an error widget. Shapes are the routes' own
    (`{"data": [], "total": …}` envelopes, lists, the `state` dict), read from
    `base/api/main.py`.
    """
    pfx = f"/{industry}"
    if industry == "support":
        today = {"tickets": 0, "calls": 0, "chats": 0, "surveys": 0, "ticks": 0}
        recent = {"tickets": 0, "calls": 0, "chats": 0, "surveys": 0, "ticks": 0,
                  "recent_tickets": []}
        distributions = {"tickets_by_day": []}
    else:
        today = {"pos_transactions": 0, "timeclock_events": 0, "orders": 0, "ticks": 0}
        recent = {"pos_transactions": 0, "timeclock_events": 0, "orders": 0,
                  "ticks": 0, "recent_transactions": []}
        distributions = {"transactions_by_day": []}

    payloads = {
        f"{pfx}/status": {
            "state": {
                "mode": "stopped",
                "active_scenario": "normal",
                "volume_multiplier": 1.0,
                "tick_interval_seconds": 30,
                "last_tick_at": None,
            },
            "today": {},
        },
        f"{pfx}/stats/today": today,
        f"{pfx}/stats/generation": {"data": [], "total": 0, "limit": 200, "offset": 0},
        f"{pfx}/stats/backfill-progress": {"in_progress": False},
        f"{pfx}/stats/recent": recent,
        f"{pfx}/stats/distributions": distributions,
        f"{pfx}/generator/scenarios": [],
        f"{pfx}/generator/scenario-schedules": [],
        f"{pfx}/pos/combo-deals": [],
    }
    if industry == "grocery":
        payloads.update({
            "/grocery/pos/coupons": {"data": [], "total": 0, "limit": 500, "offset": 0},
            "/grocery/pos/departments": [],
            "/grocery/pos/products": {"data": [], "total": 0, "limit": 2000, "offset": 0},
            "/grocery/pricing/weekly-ads": {"data": [], "total": 0, "limit": 100,
                                            "offset": 0},
        })
    return payloads


class _StubAPI:
    """Localhost HTTP server: the real /health payload, stubs for the rest."""

    def __init__(self, health_status: int, health_body: dict, payloads: dict):
        self.health_status = health_status
        self.health_body = health_body
        self.payloads = payloads
        self.hits = []
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):      # keep pytest output clean
                pass

            def do_GET(self):
                path = self.path.split("?", 1)[0]
                owner.hits.append(path)
                if path == "/health":
                    owner._reply(self, owner.health_status, owner.health_body)
                    return
                if path in owner.payloads:
                    owner._reply(self, 200, owner.payloads[path])
                    return
                owner._reply(self, 404, {"detail": f"stub: no route {path}"})

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self._server.server_address[1]}"

    @staticmethod
    def _reply(handler, code: int, body):
        raw = json.dumps(body).encode()
        handler.send_response(code)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(len(raw)))
        handler.end_headers()
        handler.wfile.write(raw)

    def __enter__(self):
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._server.shutdown()
        self._server.server_close()
        return False


@contextmanager
def _app_test_run(health_status: int, health_body: dict, payloads: dict):
    """Run `base/ui/app.py` under AppTest against the stub API."""
    pytest.importorskip(
        "streamlit",
        reason=("AppTest executes base/ui/app.py, which imports streamlit, pandas "
                "and plotly — support's blocking generator-test job installs them "
                "and runs this half"))
    pytest.importorskip("pandas")
    pytest.importorskip("plotly")
    import streamlit as st
    from streamlit.testing.v1 import AppTest

    import os

    with _StubAPI(health_status, health_body, payloads) as stub:
        old_base_url = os.environ.get("API_BASE_URL")
        os.environ["API_BASE_URL"] = stub.base_url
        try:
            # `get_available_industries` takes no arguments, so its cache key is
            # identical across runs in one process: a cached [] from the defect
            # (or from the previous parametrized case) would be reused.
            st.cache_data.clear()
            at = AppTest.from_file(str(UI_SRC), default_timeout=120)
            at.run()
            yield at, stub
        finally:
            if old_base_url is None:
                os.environ.pop("API_BASE_URL", None)
            else:
                os.environ["API_BASE_URL"] = old_base_url


@pytest.mark.parametrize("industry", INDUSTRIES)
def test_the_ui_renders_the_dashboard_from_the_real_health_payload(api, industry):
    """Executed pair: API's own health() payload → app.py renders its 8 tabs."""
    status, body = _real_health_payload(api, industry)
    assert status == 200

    with _app_test_run(status, body, _stub_payloads(industry)) as (at, stub):
        assert "/health" in stub.hits, (
            "AppTest never asked the stub for /health — the test did not drive "
            "the contract it claims to pin")
        assert len(at.exception) == 0, [e.value for e in at.exception]
        assert not at.error, (
            "the dashboard raised error widgets for a HEALTHY /health payload: "
            f"{[e.value for e in at.error]} — that is the t_5797360b defect "
            "(every page load died on 'Cannot reach API' while /_stcore/health "
            "was still 200)")
        titles = [t.value for t in at.title]
        assert titles, "no st.title rendered — the app stopped before the layout"
        assert any("Verisim" in t for t in titles), titles
        tabs = [t.label for t in at.tabs]
        assert "📊 Dashboard" in tabs, f"tabs did not render: {tabs}"


def test_an_unhealthy_health_payload_stops_the_ui_at_the_error(api):
    """The 503 the API really answers when the DB is down is not a dashboard."""
    status, body = _real_health_payload(api, "support", db_up=False)
    assert status == 503

    with _app_test_run(status, body, _stub_payloads("support")) as (at, stub):
        assert len(at.exception) == 0, [e.value for e in at.exception]
        assert at.error, (
            "a 503 /health payload must surface the 'Cannot reach API' error — "
            "rendering a dashboard on an unhealthy DB is the other defect shape")
        assert any("Cannot reach API" in e.value for e in at.error), \
            [e.value for e in at.error]
        assert not at.tabs, "a dashboard rendered despite /health answering 503"
