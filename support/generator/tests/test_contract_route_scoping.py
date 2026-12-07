"""`GET /{industry}/generator/contract` must not promise a write that never comes.

t_2a7996b5. The route is shared by all three industries, but only grocery's
generator publishes `control.generator_contract`: grocery clamps every writer to
`generator.backfill_window_days`, while gas-station and support have no bounded
backfill window at all — `support/generator/config.py` refuses even to accept the
knob, because a configured key with no reader is the "configured and silently
ignored" failure that file exists to prevent. Until this card the route answered
support with `published: false` and "the generator has not published the contract
yet", which reads as a container still seeding: a caller could not tell "wait"
from "never", and a reader that treats the route as authoritative for retention
saw a permanent "not yet".

Two halves, deliberately:

* **Source half (always runs).** `CONTRACT_PUBLISHING_INDUSTRIES` is DERIVED from
  the shipped engines — the schema.sql that declares the table, cross-checked
  against a `contract.py` — and the non-publishing branch's returned dict is read
  out of `base/api/main.py` with `ast`. This needs no dependencies, so it also runs
  in the grocery workflow's job, which runs this suite without fastapi installed
  (the same split `tools/check_strip_scripts.py` makes, see
  `gas-station/generator/tests/test_build_checks.py`).
* **Behaviour half (runs where fastapi is installed).** The route function is
  loaded and called with `pool_for` replaced, so the numbers, the flags and the
  no-read-of-the-table rule are executed rather than parsed. Support's own CI job
  installs fastapi and runs this suite blocking.

The live half — that the BUILT image says this — is
`support/api/tests/test_endpoints.py::test_contract_route_reports_not_published_by_design`.
"""
import ast
import datetime
import importlib.util
import pathlib
import sys
import types

import pytest

REPO = pathlib.Path(__file__).resolve().parents[3]
API_DIR = REPO / "base" / "api"
API_SRC = API_DIR / "main.py"

#: Every industry `base/api/main.py` serves, and where its engine lives.
INDUSTRIES = ("grocery", "gas-station", "support")

#: The shared route under test.
ROUTE_DEF = "generator_contract"

#: The note the pre-fix route answered EVERY industry with. On support that is a
#: pending write that never arrives, which is the defect this file pins.
PENDING_NOTE = "has not published the contract yet"


# ── source half: no dependencies, so it runs in every job ────────────────────

def _api_tree() -> ast.Module:
    return ast.parse(API_SRC.read_text())


def _declared_contract_industries() -> set:
    """Industries whose generator schema declares `control.generator_contract`."""
    declared = set()
    for industry in INDUSTRIES:
        text = (REPO / industry / "generator" / "schema.sql").read_text()
        if "control.generator_contract" in text:
            declared.add(industry)
    return declared


def _publisher_constant() -> set:
    """`CONTRACT_PUBLISHING_INDUSTRIES` as written in the API source."""
    for node in _api_tree().body:
        if not isinstance(node, ast.Assign):
            continue
        if not any(isinstance(t, ast.Name) and t.id == "CONTRACT_PUBLISHING_INDUSTRIES"
                   for t in node.targets):
            continue
        value = node.value
        if isinstance(value, ast.Call):        # frozenset({...})
            value = value.args[0]
        return set(ast.literal_eval(value))
    raise AssertionError(
        "base/api/main.py no longer defines CONTRACT_PUBLISHING_INDUSTRIES — the "
        "route has no way to say which industries publish a contract")


def _joined_str_text(node) -> str:
    """The literal text of an f-string, with its `{…}` slots dropped."""
    if isinstance(node, ast.Constant):
        return str(node.value)
    if isinstance(node, ast.JoinedStr):
        return "".join(_joined_str_text(v) for v in node.values
                       if isinstance(v, ast.Constant))
    raise AssertionError(f"unexpected note node: {ast.dump(node)[:120]}")


def _non_publishing_branch() -> dict:
    """The dict the route returns for an industry outside the publisher set."""
    route = next((n for n in ast.walk(_api_tree())
                  if isinstance(n, ast.FunctionDef) and n.name == ROUTE_DEF), None)
    assert route is not None, f"{ROUTE_DEF}() is gone from base/api/main.py"

    for node in route.body:
        if not isinstance(node, ast.If):
            continue
        if "CONTRACT_PUBLISHING_INDUSTRIES" not in ast.dump(node.test):
            continue
        returned = [sub for sub in node.body if isinstance(sub, ast.Return)]
        if not returned:
            continue
        body = returned[0].value
        assert isinstance(body, ast.Dict), (
            "the non-publishing branch no longer returns a dict literal, so the "
            "response shape cannot be checked from source")
        assert all(isinstance(k, ast.Constant) for k in body.keys), (
            "the non-publishing branch's response now unpacks keys, so it cannot "
            "be read from source")
        return {ast.literal_eval(k): v for k, v in zip(body.keys, body.values)}

    raise AssertionError(
        "the route has no `if industry not in CONTRACT_PUBLISHING_INDUSTRIES:` "
        "branch returning a body — gas-station and support would fall through to "
        "the publisher path and answer 'not published yet' forever (t_2a7996b5)")


def test_the_publisher_set_is_the_set_whose_schema_declares_the_table():
    """A new publisher (or a removed one) must move the API constant with it."""
    declared = _declared_contract_industries()
    constant = _publisher_constant()
    assert constant == declared, (
        f"base/api/main.py's CONTRACT_PUBLISHING_INDUSTRIES ({sorted(constant)}) "
        f"does not match the engines that declare control.generator_contract "
        f"({sorted(declared)}). The route's note, its defaults and the backfill "
        "clamp all follow this set — update it in the same commit as the schema.")


def test_a_declared_table_comes_with_a_publisher_module():
    """A schema that declares the table must have something that PUBLISHES it.

    `contract.py` is the only writer (nothing inserts rows from SQL — the running
    generator owns them), so a declared table without it is a route that can only
    ever answer `published: false` with a pending note.
    """
    for industry in sorted(_declared_contract_industries()):
        module = REPO / industry / "generator" / "contract.py"
        assert module.is_file(), (
            f"{industry}/generator/schema.sql declares control.generator_contract "
            f"but {module} does not exist — nothing would publish it")


def test_support_and_gas_station_are_not_publishers():
    """The design decision this card records, stated where it can fail."""
    assert "support" not in _declared_contract_industries()
    assert "gas-station" not in _declared_contract_industries()


def test_the_non_publishing_branch_answers_by_design_not_pending():
    """`publishes_contract: false` and a by-design note, not a pending one."""
    body = _non_publishing_branch()

    assert set(body) >= {
        "industry", "published", "publishes_contract", "backfill_window_days",
        "backfill_floor_date", "min_source_retention_days", "contract", "note",
    }, f"a non-publisher's response lost a key: {sorted(map(str, body))}"
    assert ast.literal_eval(body["published"]) is False
    assert ast.literal_eval(body["publishes_contract"]) is False, (
        "the non-publishing branch must carry publishes_contract=False: the whole "
        "point of t_2a7996b5 is that this answer is permanent")
    assert ast.literal_eval(body["contract"]) == {}

    note = _joined_str_text(body["note"])
    assert "by design" in note
    assert "no write is pending" in note
    assert PENDING_NOTE not in note, (
        "the non-publishing note still calls the contract PENDING — that write "
        "never comes, so a reader cannot tell 'still seeding' from 'never'")


# ── behaviour half: needs fastapi, skipped where it is not installed ─────────

def _load_api() -> types.ModuleType:
    """`base/api/main.py` as a module, without leaving its directory on sys.path.

    `main.py` imports its siblings (`csv_export`, `generator_reset`) as plain
    modules because the build copies the three files into `/app/api` together, so
    the directory has to be importable while the module body executes — and only
    while, or this suite would change how every later support test resolves its
    own `config`/`models` packages.
    """
    sys.path.insert(0, str(API_DIR))
    try:
        spec = importlib.util.spec_from_file_location(
            "verisim_base_api_main_contract_scope", API_SRC)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        try:
            sys.path.remove(str(API_DIR))
        except ValueError:  # pragma: no cover - someone else removed it first
            pass
    return module


@pytest.fixture(scope="module")
def api() -> types.ModuleType:
    """The route module with `pool_for` replaced: these cases must not open a DB.

    `psycopg2.pool.SimpleConnectionPool(minconn=1, ...)` connects during
    construction, so the real `pool_for` cannot be called without a server.
    Nothing below depends on the 404-for-an-unknown-industry branch.
    """
    pytest.importorskip(
        "fastapi",
        reason=("the generator test job that runs this suite without fastapi "
                "installed still gets the source half above; support's own job "
                "installs fastapi and runs these"))
    module = _load_api()
    module.pool_for = lambda industry: None
    return module


@pytest.mark.parametrize("industry", ["support", "gas-station"])
def test_a_non_publisher_answers_by_design_not_pending(api, industry):
    body = api.generator_contract(industry)

    assert body["industry"] == industry
    assert body["published"] is False
    assert body["publishes_contract"] is False, (
        f"{industry} must report publishes_contract=False: its generator has no "
        "bounded backfill window, so no contract write is coming")
    assert body["contract"] == {}

    window = body["backfill_window_days"]
    assert isinstance(window, int) and window >= 1
    assert body["min_source_retention_days"] == window + 1
    expected_floor = (datetime.date.today()
                      - datetime.timedelta(days=window)).isoformat()
    assert body["backfill_floor_date"] == expected_floor

    assert "by design" in body["note"]
    assert "no write is pending" in body["note"]
    assert PENDING_NOTE not in body["note"], (
        f"the note calls {industry}'s missing contract PENDING — that write never "
        "comes, so a reader cannot tell 'still seeding' from 'never' "
        "(t_2a7996b5)")


@pytest.mark.parametrize("industry", ["support", "gas-station"])
def test_the_non_publishing_branch_never_reads_the_table(api, industry, monkeypatch):
    """A leftover contract row must not turn support's answer into a publish."""
    def _explode(name):
        raise AssertionError(
            f"the route read control.generator_contract for {name!r}; only "
            f"{sorted(api.CONTRACT_PUBLISHING_INDUSTRIES)} publish it")

    monkeypatch.setattr(api, "_backfill_contract", _explode)

    body = api.generator_contract(industry)
    assert body["published"] is False and body["publishes_contract"] is False

    with pytest.raises(AssertionError):
        api.generator_contract("grocery")


@pytest.mark.parametrize("industry", ["support", "gas-station"])
def test_backfill_floor_stays_unbounded_with_a_contract_row_present(
        api, industry, monkeypatch):
    """The API clamp must not honour a floor the engine does not enforce.

    Measured shape: a grocery-shaped contract sitting in a support data dir (an
    image that once wrote one, or a mis-mounted database). Clamping a support
    `backfill_start` to it would refuse a range the support engine would honour.
    """
    grocery_shaped = {"contract_version": "1",
                      "backfill_window_days": "30",
                      "backfill_floor_date": "2026-11-07",
                      "min_source_retention_days": "31"}
    monkeypatch.setattr(api, "_backfill_contract", lambda name: dict(grocery_shaped))

    today = datetime.date(2026, 12, 7)
    assert api._backfill_floor(industry, today) is None
    # ...and the same row is still a real floor for the industry that publishes it.
    assert api._backfill_floor("grocery", today) == datetime.date(2026, 11, 7)


def test_a_publisher_with_no_rows_still_says_pending(api, monkeypatch):
    monkeypatch.setattr(api, "_backfill_contract", lambda name: {})
    body = api.generator_contract("grocery")
    assert body["published"] is False
    assert body["publishes_contract"] is True
    assert PENDING_NOTE in body["note"]
    assert body["contract"] == {}


def test_a_publisher_with_rows_is_published(api, monkeypatch):
    contract = {"contract_version": "1",
                "backfill_window_days": "30",
                "backfill_floor_date": "2026-11-07",
                "min_source_retention_days": "31"}
    monkeypatch.setattr(api, "_backfill_contract", lambda name: dict(contract))

    body = api.generator_contract("grocery")
    assert body["published"] is True
    assert body["publishes_contract"] is True
    assert body["backfill_window_days"] == 30
    assert body["min_source_retention_days"] == 31
    assert body["backfill_floor_date"] == "2026-11-07"
    assert body["contract"] == contract
