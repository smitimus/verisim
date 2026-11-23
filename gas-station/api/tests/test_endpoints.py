"""API contract tests for the gas-station standalone image (t_a6ecb731).

Runs against a live container (CI starts one on port 8011).

What is asserted, and why each one is here:

* **/docs lists only gas-station's routes.** The strip script rewrites the title
  and deletes other industries' sections by matching the banner comment above
  each one — which means a renamed banner silently changes the API while the
  image still builds and still imports. The static form of this check is
  tools/check_strip_scripts.py; this is the form that sees the real artifact.
* **Every gas-station route answers 200, not 500.** A route whose table is missing
  from that product's schema.sql passes every static check and fails only here.
* **The paginated route pages without losing or duplicating a row.** That route
  orders by `transaction_dt DESC, transaction_id DESC` — the PK-terminated form
  the rest of Verisim requires after t_7c88f2f9 / t_d7892e10. This walks it and
  asserts the ids are unique and the count matches `total`.
* **The summary route agrees with the rows it summarises.**

Note the routes are NOT uniform, and the tests follow the real contract rather
than assuming one: only `/fuel/transactions` is paginated (and it *requires*
`start_dt`/`end_dt`), while grades, pumps and price-history return bare lists.
A suite that assumed `{data, total}` everywhere would pass on a route that had
silently stopped paginating, which is the opposite of what it is for.
"""
import time

import httpx
import pytest

from .conftest import GAS_STATION_ROUTES

# Routes that take no parameters and return a bare list.
BARE_LIST_ROUTES = (
    "/gas-station/fuel/grades",
    "/gas-station/fuel/pumps",
)

# /fuel/price-history: filtered, limit-bounded, not offset-paginated.
PRICE_HISTORY = "/gas-station/fuel/price-history"

# The one paginated route. start_dt/end_dt are required, so the walk has to
# supply a window wide enough to hold everything the backfill wrote.
TRANSACTIONS = "/gas-station/fuel/transactions"
WINDOW = {"start_dt": "2000-01-01T00:00:00", "end_dt": "2100-01-01T00:00:00"}

# The routes that must exist. /status is checked separately because it 503s
# before the generator has written control.generator_state.
DATA_ROUTES = (
    "/gas-station/fuel/grades",
    "/gas-station/fuel/pumps",
    PRICE_HISTORY,
    TRANSACTIONS,
    "/gas-station/fuel/transactions/summary",
)


def _get(client, path, **params):
    resp = client.get(path, params=params)
    assert resp.status_code == 200, f"{path} returned {resp.status_code}: {resp.text[:300]}"
    return resp.json()


# ── platform ─────────────────────────────────────────────────────────────────

def test_health(client):
    body = client.get("/health")
    assert body.status_code == 200
    assert body.json(), "/health returned an empty body"


def test_docs_is_gas_station_only(client):
    """/docs must describe a gas-station API, not a multi-industry one.

    The paths are checked in the form FastAPI documents them: the shared routes
    appear as `/{industry}/...` templates, not as `/gas-station/...`. The
    expanded paths are still callable (asserted below), they are just not what
    /docs lists.
    """
    spec = client.get("/openapi.json").json()
    assert "Gas Station" in spec["info"]["title"], (
        f"expected a gas-station title, got {spec['info']['title']!r} — the strip "
        f"script did not run, or its title rewrite stopped matching"
    )

    paths = set(spec["paths"])
    missing = [p for p in GAS_STATION_ROUTES if p not in paths]
    assert not missing, f"gas-station routes missing from /docs: {missing}"

    foreign = sorted(p for p in paths if p.startswith(("/grocery/", "/support/")))
    assert not foreign, f"another industry's routes survived the strip: {foreign[:5]}"


def test_the_templated_status_route_answers_for_gas_station(client):
    """`/{industry}/status` must resolve for gas-station, not just be documented.

    The OpenAPI spec proves the route is registered; this proves the industry
    name in the path reaches the right database. A `/{industry}` route that
    resolves for grocery and 500s or 404s for gas-station passes every static
    check in the repo — it is only visible on a live container.
    """
    resp = client.get("/gas-station/status")
    assert resp.status_code == 200, (
        f"/gas-station/status returned {resp.status_code}; the route is declared as "
        f"a {{industry}} template, so this also proves the industry name is bound "
        f"correctly: {resp.text[:200]}"
    )
    assert "state" in resp.json(), f"/gas-station/status has no state: {resp.text[:200]}"


# ── every route answers ──────────────────────────────────────────────────────

@pytest.mark.parametrize("path", DATA_ROUTES)
def test_route_answers(client, path):
    """A route must answer 200, not 500.

    A 500 here means the route's table is not in gas-station's schema.sql — the
    failure that passes the static strip check because the API source and the
    schema are each individually valid.
    """
    params = dict(WINDOW) if path in (TRANSACTIONS, "/gas-station/fuel/transactions/summary") else {}
    _get(client, path, **params)


def test_status_answers_once_the_generator_has_written_state(client):
    """/gas-station/status 503s until control.generator_state exists, and never after."""
    resp = client.get("/gas-station/status")
    assert resp.status_code == 200, (
        f"/gas-station/status returned {resp.status_code} after the backfill "
        f"finished: {resp.text[:300]}"
    )
    body = resp.json()
    assert "state" in body, f"/gas-station/status has no state: {sorted(body)}"


# ── the shared inventory routes, whose projections are guarded (t_04e1e8be) ──

#: Each of these is a SHARED `/{industry}/...` route (`base/api/main.py` runs one
#: SQL string for every industry) that names a column only grocery's schema.sql
#: declares. Both answered HTTP 500 `42703` on this data dir — `column r.load_id
#: does not exist`, `column ip.supplier_id does not exist` — until they probed
#: for the column; the payload must now omit the key instead.
GUARDED_SHARED_ROUTES = {
    "/gas-station/inventory/receipts": "load_id",
    "/gas-station/inventory/products": "supplier_id",
}


@pytest.mark.parametrize("path", tuple(GUARDED_SHARED_ROUTES))
def test_shared_inventory_route_omits_the_column_this_schema_lacks(client, path):
    """200, an envelope, and no key for a column gas-station's schema lacks.

    The static half of this guard is `tools/check_api_schema_agreement.py` (it
    audits the projection against every industry's schema.sql); this is the half
    that sees the real image and the real data dir. A route that re-acquired an
    unguarded projection fails here with the psycopg2 error in the response body,
    which is the evidence a reader needs.
    """
    body = _get(client, path, limit=5)
    assert isinstance(body, dict) and isinstance(body.get("data"), list), (
        f"{path} did not return the {{data, total, limit, offset}} envelope: "
        f"{type(body).__name__}")
    absent = GUARDED_SHARED_ROUTES[path]
    if not body["data"]:
        # No rows yet is not a failure of the projection — the 200 above is the
        # assertion that matters, and CI waits for the backfill before this runs.
        pytest.skip(f"{path} has no rows yet on this data dir")
    assert absent not in body["data"][0], (
        f"{path} serves `{absent}`, which `gas-station/generator/schema.sql` does "
        f"not declare — the shared projection must be guarded with "
        f"`_has_column(industry, ...)` and omit the key here (t_04e1e8be). "
        f"Keys were: {sorted(body['data'][0])}")


# ── shape ────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("path", BARE_LIST_ROUTES)
def test_bare_list_routes_return_lists(client, path):
    body = _get(client, path)
    assert isinstance(body, list), f"{path} returned {type(body).__name__}, expected a list"
    assert body, f"{path} returned no rows after the backfill"


def test_price_history_is_bounded_and_ordered(client):
    """price-history takes a limit, not an offset, and must honour both.

    A route that grows a limit but loses the ORDER BY would return an arbitrary
    slice of the table — the same class of bug as an unterminated pagination
    ORDER BY, where the caller cannot tell a stable answer from a random one.
    """
    rows = _get(client, PRICE_HISTORY, limit=5, **WINDOW)
    assert isinstance(rows, list)
    assert len(rows) <= 5, f"limit=5 returned {len(rows)} rows"

    if len(rows) > 1:
        stamps = [r["changed_at"] for r in rows]
        assert stamps == sorted(stamps, reverse=True), (
            f"price-history is not newest-first: {stamps}"
        )


def test_transactions_is_paginated(client):
    """The one paginated route returns the documented envelope and honours limit."""
    body = _get(client, TRANSACTIONS, limit=5, **WINDOW)
    for key in ("data", "total", "limit", "offset"):
        assert key in body, f"{TRANSACTIONS} response is missing {key!r}: {sorted(body)}"
    assert isinstance(body["data"], list)
    assert len(body["data"]) <= 5, f"limit=5 returned {len(body['data'])} rows"
    assert body["total"] >= len(body["data"]), (
        f"total {body['total']} < page size {len(body['data'])}"
    )


# ── the pagination contract ──────────────────────────────────────────────────

def test_transactions_pagination_loses_no_rows(quiesced):
    """Walking every page returns each row exactly once.

    The t_7c88f2f9 failure in its general form: a route whose ORDER BY ends on
    something other than the primary key can hand one row to two pages while
    `total` still matches, so the client cannot detect the loss. This asserts the
    collected ids are unique and that the walk saw exactly `total` rows — which
    only holds if the ORDER BY is PK-terminated.
    """
    page_size = 50
    seen: list[str] = []
    offset = 0
    total = None

    while True:
        body = _get(quiesced, TRANSACTIONS, limit=page_size, offset=offset, **WINDOW)
        total = body["total"]
        rows = body["data"]
        if not rows:
            break
        for row in rows:
            assert "transaction_id" in row, (
                f"{TRANSACTIONS} row has no transaction_id: {sorted(row)}"
            )
            seen.append(row["transaction_id"])
        offset += page_size
        if offset >= total:
            break

    assert total is not None
    assert len(seen) == total, (
        f"walked {len(seen)} rows but the route reports total={total} — a row is "
        f"duplicated across pages or lost"
    )
    assert len(set(seen)) == len(seen), f"duplicate transaction_id across pages"


def test_transactions_require_the_window(client):
    """start_dt/end_dt are required — a consumer must not get an unbounded scan.

    Asserted because the required-ness is easy to lose: making them Optional
    would let a caller pull the whole table in one request, and the route has no
    offset-stable ordering guarantee across that many rows.
    """
    resp = client.get(TRANSACTIONS, params={"limit": 5})
    assert resp.status_code == 422, (
        f"{TRANSACTIONS} accepted a request with no time window "
        f"(got {resp.status_code}); start_dt/end_dt are required by contract"
    )


# ── internal consistency ─────────────────────────────────────────────────────

def test_summary_agrees_with_the_transactions_it_summarises(quiesced):
    """The summary must cover the same rows the list route serves.

    The summary groups by day over the requested window; summing its counts must
    equal the paginated route's `total` for the same window. They are two
    separate SQL statements against the same table, so a disagreement means one
    of them has a different filter — which is exactly the sort of drift a
    consumer cannot see.
    """
    summary = quiesced.get(
        "/gas-station/fuel/transactions/summary", params={**WINDOW, "group_by": "day"}
    )
    assert summary.status_code == 200, summary.text[:300]
    buckets = summary.json()
    assert isinstance(buckets, list)

    listed = _get(quiesced, TRANSACTIONS, limit=1, **WINDOW)
    assert listed["total"] > 0, (
        "no fuel transactions after the backfill — the summary cannot be checked "
        "against an empty table"
    )

    summed = sum(b["transaction_count"] for b in buckets)
    assert summed == listed["total"], (
        f"summary covers {summed} transactions but the list route reports "
        f"{listed['total']} for the same window — the two disagree about which "
        f"rows they describe"
    )


def test_grade_join_resolves_on_every_transaction(quiesced):
    """Every transaction row must carry its grade's name.

    `/fuel/transactions` inner-joins fuel.grades, so an unresolved grade does not
    500 — it silently disappears from the page while `total` counts it. That is
    the pagination-loss failure wearing a different hat, and it is the reason this
    test asserts on the returned rows rather than only on their number.
    """
    body = _get(quiesced, TRANSACTIONS, limit=100, **WINDOW)
    assert body["data"], "no transaction rows to check"
    unresolved = [r for r in body["data"] if not r.get("grade_name")]
    assert not unresolved, (
        f"{len(unresolved)} of {len(body['data'])} transaction rows have no "
        f"grade_name — they were dropped by the inner join but still counted in "
        f"total={body['total']}"
    )


# ---------------------------------------------------------------------------
# PATCH /gas-station/generator/config — the scenario lever that IS live
# ---------------------------------------------------------------------------

TICK_TIMEOUT_SECONDS = 180.0
TICK_SAMPLE_SECONDS = 3.0

# `scenarios.scenario_engine.get_scenario_context` does NOT tag a tick with the
# manual scenario alone: it rebuilds the tag as the MANUAL half (the part the
# PATCH sets, and the only half it reads) plus the regimes the CLOCK owns,
# re-derived from the simulated hour on every tick. gas-station's clock half is
# `rush_hour`, stacked when the tick's hour is in `cfg.scenarios.rush_hour_hours`
# — `[7, 8, 16, 17, 18]` (`gas-station/generator/config.py`). The contract
# container sets no `TZ`, so that clock is UTC.
#
# So the tick after a PATCH can legitimately report `weekend` OR
# `weekend+rush_hour`, decided by when the push happened and nothing else. Run
# 510 (job 1365) went red at 17:3x UTC on an equality assertion that could not
# tell the clock's half from a lost lever (t_1f0ebe7d). The exhaustive
# hour -> tag mapping is pinned deterministically in
# gas-station/generator/tests/test_gas_scenario_engine.py; the live tick below
# proves the MANUAL half survived and that nothing else joined it.
DERIVED_SCENARIOS = ("rush_hour",)


def _gas_state(client):
    return client.get("/gas-station/status").json()["state"]


def _manual_half(tag):
    """The part of a composed scenario tag the operator owns.

    `get_scenario_context` strips the clock-derived names from the column before
    using it as its input, so a column read back mid-rush-hour says
    `weekend+rush_hour` while the lever's own value is still `weekend`. The PATCH
    whitelist accepts only the plain names, so restoring the composite value
    answers 400 and the cleanup silently changes nothing.
    """
    for name in str(tag or "").split("+"):
        if name and name != "normal" and name not in DERIVED_SCENARIOS:
            return name
    return "normal"


def test_patch_active_scenario_is_the_live_lever(client):
    """gas-station's engine READS the state column, so the PATCH is live (t_5f448f49).

    Grocery and support derive their tag from `control.active_scenarios` every tick,
    so `PATCH .../generator/config {"active_scenario": …}` was accepted there and
    overwritten by the next tick while no regime ran; that route now refuses the
    field for them and names `POST .../generator/scenarios`. gas-station is the
    opposite shape — `run_tick` passes `state['active_scenario']` straight into
    `get_scenario_context` — so here the PATCH IS the lever and the Streamlit
    Scenarios tab arms this industry through it.

    Proven with a tick rather than with the response body: `run_tick` re-writes
    `active_scenario` on every tick from the context the tick generated under, so a
    value still present after `last_tick_at` has moved is a regime that ran, not a
    column something wrote once.

    The assertion is on the tag's MANUAL half, not the whole string: the engine
    legitimately stacks the clock's own `rush_hour` on top of the manual scenario
    whenever the tick's hour is in `rush_hour_hours`, so equality with `wanted`
    alone is a test that goes red at 07:00-08:59 and 16:00-18:59 UTC and green
    everywhere else (t_1f0ebe7d, run 510 job 1365). What the lever means is that
    the manual half the PATCH wrote is what the next tick BUILT ITS TAG FROM —
    `compose_tag` stamps it first — and that nothing else joined it.
    """
    state = _gas_state(client)
    if not state.get("is_running") or state.get("mode") != "realtime":
        pytest.skip(
            f"generator is not ticking in realtime (state: {state.get('mode')}, "
            f"running={state.get('is_running')}) — no tick can prove the lever is live"
        )

    # The session-scoped `quiesced` fixture pauses the generator for the paging walks
    # and keeps it paused until the session ends, so by the time this test runs it is
    # normally paused. Resume for the duration and restore the pause afterwards rather
    # than depending on the test order to be live.
    was_paused = bool(state.get("is_paused"))
    if was_paused:
        client.post("/gas-station/generator/resume")

    original = state.get("active_scenario")
    manual_original = _manual_half(original)
    wanted = "weekend" if manual_original != "weekend" else "promotion"
    tick_before = state.get("last_tick_at")
    try:
        resp = client.patch("/gas-station/generator/config",
                            json={"active_scenario": wanted})
        assert resp.status_code == 200, (
            f"PATCH active_scenario answered {resp.status_code} on gas-station; this "
            f"industry's engine reads the column, so the lever must stay live. "
            f"Body: {resp.text[:300]}"
        )
        assert resp.json().get("active_scenario") == wanted

        deadline = time.monotonic() + TICK_TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            time.sleep(TICK_SAMPLE_SECONDS)
            if _gas_state(client).get("last_tick_at") != tick_before:
                break

        after = _gas_state(client)
        assert after.get("last_tick_at") != tick_before, (
            f"no tick ran within {TICK_TIMEOUT_SECONDS:.0f}s, so the PATCH could not "
            f"be shown to survive one"
        )
        tag = after.get("active_scenario") or ""
        parts = tag.split("+")
        tick_hour = (after.get("last_tick_at") or "?")[11:13]
        # `compose_tag` stamps the manual half first, so this IS `_base_scenario`
        # without importing the generator (the contract suite runs on the runner
        # and deliberately has no generator deps): the tick read the column and
        # rebuilt its tag FROM it. A tick that overwrote the column with a derived
        # tag — the grocery/support shape — reports `normal` or `rush_hour` here.
        assert parts[0] == wanted, (
            f"the tick after the PATCH reported active_scenario={tag!r}; its manual "
            f"half is {parts[0]!r}, not {wanted!r} — gas-station's engine must keep "
            f"reading control.generator_state.active_scenario"
        )
        # Only a clock-derived regime may be stacked on it, and each name at most
        # once (`add_tag` is a set union). Together those pin the composed tag to
        # exactly `wanted` or `wanted+rush_hour` — no stale name, no accumulated
        # repeat (the t_3cb838fe ratchet). `tick_hour` above is the hour
        # `last_tick_at` reports, quoted in the failure message.
        assert set(parts) <= {wanted, *DERIVED_SCENARIOS}, (
            f"the tick after the PATCH (last_tick_at hour {tick_hour} on the "
            f"container's clock) reported active_scenario={tag!r}; the only name "
            f"allowed beside the manual {wanted!r} is a clock-derived one "
            f"{DERIVED_SCENARIOS}, so the tag must be {wanted!r} or "
            f"{wanted + '+rush_hour'!r}"
        )
        assert len(parts) == len(set(parts)), (
            f"active_scenario={tag!r} repeats a name; the tag is composed with "
            f"`add_tag`, a set union, and a repeat is the t_3cb838fe ratchet"
        )
    finally:
        if original:
            # Restore the MANUAL half, not the composed column: a composite value
            # is not in the PATCH whitelist and would answer 400, leaving the
            # generator on this test's scenario for the next one.
            client.patch("/gas-station/generator/config",
                         json={"active_scenario": manual_original})
        if was_paused:
            client.post("/gas-station/generator/pause")


def test_patch_active_scenario_still_validates_against_the_whitelist(client):
    """The name still has to be one gas-station's engine honours."""
    resp = client.patch("/gas-station/generator/config",
                        json={"active_scenario": "moon_phase"})
    assert resp.status_code == 400, resp.text[:300]
    assert "active_scenario must be one of" in resp.json().get("detail", "")
