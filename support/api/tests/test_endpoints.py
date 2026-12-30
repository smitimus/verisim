"""API contract tests for the support standalone image (t_72ed75f4).

Runs against a live container. What is asserted, and why each one is here:

* **/docs lists only support's routes.** `support/standalone/strip_support.py`
  rewrites the title and deletes the other industries' sections by matching the
  banner comment above each one, so a renamed banner silently changes which
  routes the image serves while the script still exits 0 and the image still
  imports. `tools/check_strip_scripts.py` is the static form of the check; this
  is the form that sees the real artifact. Note the shared routes are declared
  `/{industry}/...` and `/docs` carries the TEMPLATE, not the expanded path.
* **Every support route answers 200, not 500.** A route whose table is missing
  from `support/generator/schema.sql` — or a shared `/{industry}/...` route whose
  projection names a column only another industry declares (t_04e1e8be) —
  passes every static check and fails only here, on a real data dir.
* **The generation ledger is read with SUPPORT's columns.** `/{industry}/stats/
  generation` and `/{industry}/stats/today` branch per industry because
  `control.generation_stats` has a different shape per product
  (`tickets_generated`/`calls_generated`/`chat_sessions_generated`/
  `surveys_generated` here). Copying grocery's `pos_transactions_generated`
  into support's projection is a parse-time 42703 → HTTP 500, and this is where
  that shows up.
* **The paginated routes page without losing or duplicating a row.** They order
  by `(timestamp DESC, pk DESC)` — the PK-terminated form the rest of Verisim
  requires after t_7c88f2f9 / t_d7892e10. The walk asserts the ids are unique and
  the count matches `total`.
* **The scenario lever contract.** `PATCH /support/generator/config
  {"active_scenario": …}` must be REFUSED with a 400 naming
  `POST /support/generator/scenarios`: support's `run_tick` derives the tag from
  `control.active_scenarios` + `control.scenario_schedules` every tick and
  overwrites `control.generator_state.active_scenario` with the merged tag, so a
  value written by the PATCH survived one tick and no regime ever ran
  (t_5f448f49). The volume and tick levers are live and must stay 200. Until this
  file existed that contract was pinned only by a source-parity test in the
  grocery suite plus a hand run — a route that 500s on support reached `main`
  green.
"""
import time
import uuid
from datetime import datetime, timedelta

import pytest

from .conftest import SUPPORT_ROUTES

# ── the route inventory ──────────────────────────────────────────────────────
#
# routes that take no parameters and return rows (bare list / single object)
BARE_LIST_ROUTES = (
    "/support/queues",
    "/support/categories",
    "/support/training/courses",
)
SINGLE_OBJECT_ROUTES = (
    "/support/voice/summary",
    "/support/surveys/scorecard",
)
ROWS_LIST_ROUTES = ("/support/agents/performance",)

# every route that returns the {data, total, limit, offset} envelope
PAGINATED_ROUTES = (
    "/support/customers",
    "/support/tickets",
    "/support/ticket-comments",
    "/support/ticket-actions",
    "/support/voice/calls",
    "/support/chat/sessions",
    "/support/chat/messages",
    "/support/surveys",
    "/support/training/assignments",
)

# the shared stats/status/HR routes the support schema backs. These are declared
# `/{industry}/...`, so `SUPPORT_ROUTES` lists the template.
SHARED_ROUTES = (
    "/support/hr/locations",
    "/support/hr/employees",
    "/support/stats/generation",
    "/support/stats/today",
    "/support/stats/backfill-progress",
    "/support/stats/recent",
    "/support/stats/distributions",
)

# the support-specific data routes, minus the ones that need a real id
SUPPORT_DATA_ROUTES = (
    "/support/queues",
    "/support/categories",
    "/support/customers",
    "/support/tickets",
    "/support/ticket-comments",
    "/support/ticket-actions",
    "/support/voice/calls",
    "/support/voice/summary",
    "/support/chat/sessions",
    "/support/chat/messages",
    "/support/surveys",
    "/support/surveys/scorecard",
    "/support/training/courses",
    "/support/training/assignments",
    "/support/agents/performance",
    "/support/generator/scenarios",
    "/support/generator/scenario-schedules",
)

WINDOW = {"start_dt": "2000-01-01T00:00:00", "end_dt": "2100-01-01T00:00:00"}


def _get(client, path, **params):
    resp = client.get(path, params=params)
    assert resp.status_code == 200, (
        f"{path} returned {resp.status_code}: {resp.text[:400]}"
    )
    return resp.json()


def _state(client):
    """The generator state row, from the shared /{industry}/status route."""
    body = client.get("/support/status")
    assert body.status_code == 200, (
        f"/support/status returned {body.status_code}: {body.text[:300]}"
    )
    return body.json().get("state", {})


# ── platform ─────────────────────────────────────────────────────────────────

def test_health(client):
    resp = client.get("/health")
    assert resp.status_code == 200, resp.text[:300]
    assert resp.json(), "/health returned an empty body"


def test_docs_is_customer_support_only(client):
    """/docs must describe a support API, not a multi-industry one.

    The static half is `tools/check_strip_scripts.py`, which runs the strip script
    for real and compares the kept route set. This half sees the image: a strip
    script whose banner regex stopped matching still exits 0 and still builds.
    """
    spec = client.get("/openapi.json").json()
    assert "Customer Support" in spec["info"]["title"], (
        f"expected a customer-support title, got {spec['info']['title']!r} — the "
        f"strip script did not run, or its title rewrite stopped matching"
    )

    paths = set(spec["paths"])
    missing = [p for p in SUPPORT_ROUTES if p not in paths]
    assert not missing, f"support routes missing from /docs: {missing}"

    foreign = sorted(
        p for p in paths if p.startswith(("/grocery/", "/gas-station/"))
    )
    assert not foreign, (
        f"another industry's routes survived the strip: {foreign[:5]} — the strip "
        f"script deletes sections by BUNDLE, so check its banner regex and "
        f"tools/check_strip_scripts.py"
    )


def test_the_templated_status_route_answers_for_support(client):
    """`/{industry}/status` must resolve for support, not just be documented.

    The OpenAPI spec proves the route is registered; this proves the industry name
    in the path reaches the right database. A shared route that resolves for
    grocery and 404s or 500s for support passes every static check in the repo.
    """
    state = _state(client)
    assert state, "/support/status returned no state row"
    for key in ("mode", "is_running", "active_scenario", "volume_multiplier"):
        assert key in state, f"/support/status state has no {key!r}: {sorted(state)}"


# ── every route answers ──────────────────────────────────────────────────────

@pytest.mark.parametrize("path", SUPPORT_DATA_ROUTES)
def test_support_route_answers(client, path):
    """A support route must answer 200, not 500.

    A 500 here means the route's table or column is not in support's schema.sql —
    the failure that passes the static strip check because the API source and the
    schema are each individually valid.
    """
    params = dict(WINDOW) if path in (
        "/support/tickets", "/support/ticket-comments", "/support/ticket-actions",
        "/support/voice/calls", "/support/chat/sessions", "/support/surveys",
    ) else {}
    _get(client, path, **params)


@pytest.mark.parametrize("path", SHARED_ROUTES)
def test_shared_route_answers_on_a_support_data_dir(client, path):
    """The `/{industry}/...` routes support's schema backs must all answer 200.

    These are the routes that once 500'd a whole industry (t_04e1e8be): one SQL
    string per path, several schemas. `/{industry}/stats/*` and the status route
    branch per industry; the HR routes are shared. Anything else in the shared set
    (`pos/*`, `inventory/*`) has no table here at all and is out of scope — see
    `support/generator/docs/api_capability_contract.md`.
    """
    _get(client, path)


def test_generator_control_routes_read_supports_own_ledger(client):
    """The ledger projection must name SUPPORT's columns, not grocery's.

    `control.generation_stats` differs per product: support's has
    `tickets_generated`, `calls_generated`, `chat_sessions_generated`,
    `surveys_generated`. The route's per-industry SELECT is the only thing keeping
    `/{industry}/stats/generation` from being a parse-time 42703 on the industry
    whose columns it assumed. Asserting the KEY SET is the honest check: a 200 says
    the SQL parsed, the keys say it parsed against the right schema.
    """
    body = _get(client, "/support/stats/generation", limit=5)
    for key in ("data", "total", "limit", "offset"):
        assert key in body, f"stats/generation is missing {key!r}: {sorted(body)}"
    assert body["data"], (
        "no generation ledger rows after the backfill — the ledger route cannot be "
        "checked against an empty relation"
    )
    row = body["data"][0]
    support_columns = {
        "tickets_generated", "calls_generated", "chat_sessions_generated",
        "surveys_generated",
    }
    assert support_columns <= set(row), (
        f"/support/stats/generation is not projecting support's own columns; "
        f"missing {sorted(support_columns - set(row))}. Keys were {sorted(row)}"
    )
    grocery_columns = {
        "pos_transactions_generated", "timeclock_events_generated", "orders_generated",
    }
    assert not (grocery_columns & set(row)), (
        f"/support/stats/generation is serving grocery's ledger columns "
        f"({sorted(grocery_columns & set(row))}) on a support data dir"
    )

    today = _get(client, "/support/stats/today")
    for key in ("tickets", "calls", "chats", "surveys", "ticks"):
        assert key in today, (
            f"/support/stats/today is missing support's {key!r}: {sorted(today)}"
        )


def test_contract_route_reports_not_published_by_design(client):
    """`GET /support/generator/contract` must not promise a write that never comes.

    The route is shared with grocery, the one industry whose generator publishes
    `control.generator_contract`. Support has no bounded backfill window
    (`support/generator/config.py` refuses the knob), so the honest answer is a
    permanent `published: false` with `publishes_contract: false` — not the
    "has not published the contract yet" note, which reads as a container still
    seeding (t_2a7996b5). This is the live half: the DB-free half, including the
    set's derivation from the engines, is
    `support/generator/tests/test_contract_route_scoping.py`.
    """
    body = _get(client, "/support/generator/contract")

    assert body["industry"] == "support"
    assert body["published"] is False
    assert body["publishes_contract"] is False, (
        "/support/generator/contract claims support publishes a retention "
        f"contract: {body['note']!r} — support's generator has no bounded "
        "backfill window, so no contract write is coming"
    )
    assert body["contract"] == {}

    window = body["backfill_window_days"]
    assert isinstance(window, int) and window >= 1
    assert body["min_source_retention_days"] == window + 1
    assert body["backfill_floor_date"]

    assert "by design" in body["note"]
    assert "has not published the contract yet" not in body["note"], (
        "the note calls support's missing contract PENDING — that write never "
        "comes, so a reader cannot tell 'still seeding' from 'never'"
    )


# ── shape ────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("path", BARE_LIST_ROUTES)
def test_bare_list_routes_return_lists(client, path):
    body = _get(client, path)
    assert isinstance(body, list), f"{path} returned {type(body).__name__}, expected a list"
    assert body, f"{path} returned no rows after the backfill"


@pytest.mark.parametrize("path", ROWS_LIST_ROUTES)
def test_rows_list_routes_return_rows(client, path):
    body = _get(client, path)
    assert isinstance(body, list), f"{path} returned {type(body).__name__}, expected a list"
    assert body, f"{path} returned no rows after the backfill"


@pytest.mark.parametrize("path", SINGLE_OBJECT_ROUTES)
def test_summary_routes_return_an_object(client, path):
    body = _get(client, path)
    assert isinstance(body, dict), f"{path} returned {type(body).__name__}, expected an object"


def test_voice_summary_reports_the_shapes_an_agent_report_needs(client):
    """`/support/voice/summary` is the ACD rollup — its keys are a contract."""
    body = _get(client, "/support/voice/summary", **WINDOW)
    for key in ("offered", "answered", "abandoned", "abandonment_pct"):
        assert key in body, f"voice/summary is missing {key!r}: {sorted(body)}"
    assert body["offered"] == body["answered"] + body["abandoned"], (
        f"voice/summary disagrees with itself: offered={body['offered']} but "
        f"answered={body['answered']} + abandoned={body['abandoned']}"
    )
    assert body["offered"] > 0, (
        "no calls after the backfill — the ACD routes cannot be checked against an "
        "empty table"
    )


@pytest.mark.parametrize("path", PAGINATED_ROUTES)
def test_paginated_routes_return_the_envelope(client, path):
    """Every paginated support route returns `{data, total, limit, offset}`."""
    params = dict(WINDOW) if path in (
        "/support/tickets", "/support/ticket-comments", "/support/ticket-actions",
        "/support/voice/calls", "/support/chat/sessions", "/support/surveys",
    ) else {}
    body = _get(client, path, limit=5, **params)
    assert isinstance(body, dict), f"{path} returned {type(body).__name__}"
    for key in ("data", "total", "limit", "offset"):
        assert key in body, f"{path} response is missing {key!r}: {sorted(body)}"
    assert isinstance(body["data"], list)
    assert len(body["data"]) <= 5, f"limit=5 returned {len(body['data'])} rows"
    assert body["limit"] == 5, f"{path} echoed limit={body['limit']!r}, not 5"
    assert body["total"] >= len(body["data"]), (
        f"{path}: total {body['total']} < page size {len(body['data'])}"
    )


# ── the pagination contract ──────────────────────────────────────────────────

def _walk(conn, path, page_size, params=None):
    """Walk every page of a paginated route and return (ids, total)."""
    seen = []
    offset = 0
    total = None
    while True:
        body = _get(conn, path, limit=page_size, offset=offset, **(params or {}))
        total = body["total"]
        rows = body["data"]
        if not rows:
            break
        seen.extend(rows)
        offset += page_size
        if offset >= total:
            break
    return seen, total


def test_tickets_pagination_loses_no_rows(quiesced):
    """Walking every page returns each ticket exactly once.

    The t_7c88f2f9 failure in its general form: a route whose ORDER BY ends on
    something other than the primary key can hand one row to two pages while
    `total` still matches, so the client cannot see the loss. `/support/tickets`
    orders by `created_dt DESC, ticket_id DESC`; if the id tiebreaker is dropped,
    the ties are everywhere — measured on this card's image, a fresh 30-day backfill
    writes 10,031 tickets over only 696 distinct `created_dt` values (mean ~14 rows
    per instant, largest cluster 66), so nearly every one of the 50 page boundaries
    at limit=200 falls inside a tie cluster.
    """
    rows, total = _walk(quiesced, "/support/tickets", 200, WINDOW)
    assert total, "the backfill wrote no tickets — there is nothing to page"
    ids = [r["ticket_id"] for r in rows]
    assert len(ids) == total, (
        f"walked {len(ids)} rows but the route reports total={total} — a row is "
        f"duplicated across pages or lost"
    )
    assert len(set(ids)) == len(ids), "duplicate ticket_id across pages"
    stamps = [r["created_dt"] for r in rows]
    assert stamps == sorted(stamps, reverse=True), (
        "tickets are not newest-first — the ORDER BY lost its leading column"
    )


def test_voice_calls_pagination_loses_no_rows(quiesced):
    """The second paginated family, on the biggest table support writes.

    `/support/voice/calls` orders by `offered_dt DESC, call_id DESC` and joins
    `support.queues`. The join is an inner one, so a call whose queue did not
    resolve would disappear from the page while `total` counted it — the same
    pagination loss wearing a different hat. Walking with the ids is what makes
    both halves visible.
    """
    rows, total = _walk(quiesced, "/support/voice/calls", 500, WINDOW)
    assert total, "the backfill wrote no calls — there is nothing to page"
    ids = [r["call_id"] for r in rows]
    assert len(ids) == total, (
        f"walked {len(ids)} calls but the route reports total={total} — a row is "
        f"duplicated across pages or lost (check the queue join too)"
    )
    assert len(set(ids)) == len(ids), "duplicate call_id across pages"
    unresolved = [r for r in rows if not r.get("queue_code")]
    assert not unresolved, (
        f"{len(unresolved)} call rows have no queue_code — they were dropped by the "
        f"inner join but still counted in total={total}"
    )


def test_voice_summary_agrees_with_the_calls_it_summarises(quiesced):
    """The summary must cover the same rows the list route serves.

    Two separate SQL statements against `voice.calls`; a disagreement means one of
    them has a different filter, which is exactly the drift a consumer cannot see.
    """
    summary = _get(quiesced, "/support/voice/summary", **WINDOW)
    listed = _get(quiesced, "/support/voice/calls", limit=1, **WINDOW)
    assert listed["total"] > 0, "no calls to compare"
    assert summary["offered"] == listed["total"], (
        f"voice/summary covers {summary['offered']} offers but the list route "
        f"reports {listed['total']} for the same window — the two disagree about "
        f"which rows they describe"
    )


def test_ticket_detail_agrees_with_the_list(quiesced):
    """`/support/tickets/{id}` must serve the row the list served, plus children."""
    listed = _get(quiesced, "/support/tickets", limit=1, **WINDOW)
    assert listed["data"], "no tickets to look up"
    wanted = listed["data"][0]["ticket_id"]

    detail = _get(quiesced, f"/support/tickets/{wanted}")
    assert detail["ticket_id"] == wanted, (
        f"/support/tickets/{wanted} returned ticket {detail.get('ticket_id')!r}"
    )
    for key in ("queue_code", "customer_name", "comments", "actions"):
        assert key in detail, f"ticket detail is missing {key!r}: {sorted(detail)}"
    assert isinstance(detail["comments"], list)
    assert isinstance(detail["actions"], list)

    missing = quiesced.get(f"/support/tickets/{uuid.uuid4()}")
    assert missing.status_code == 404, (
        f"an unknown ticket id returned {missing.status_code}, expected 404"
    )


# ── the scenario lever contract (t_5f448f49) ─────────────────────────────────

def test_patch_active_scenario_is_refused_and_names_the_scenario_route(client):
    """support reports the scenario; it does not read it, so the PATCH must refuse.

    `run_tick` derives the tag from `control.active_scenarios` +
    `control.scenario_schedules` and then UPDATEs
    `control.generator_state.active_scenario` with the merged tag. A PATCH that
    wrote that column answered 200, showed the new name for up to one tick, and was
    overwritten — while no regime ever ran (measured on grocery, t_5f448f49). For
    support the route must answer 400 and name the lever that works, because a
    caller following it is the only way a regime actually runs.
    """
    resp = client.patch("/support/generator/config", json={"active_scenario": "weekend"})
    assert resp.status_code == 400, (
        f"PATCH active_scenario answered {resp.status_code} on support. support's "
        f"engine derives the tag from control.active_scenarios every tick, so this "
        f"write would be overwritten by the next tick with no regime running "
        f"(t_5f448f49). Body: {resp.text[:300]}"
    )
    detail = resp.json().get("detail", "")
    assert "POST /support/generator/scenarios" in detail, (
        f"the 400 does not name the route that works — a caller cannot recover from "
        f"it. Detail was: {detail!r}"
    )


def test_arming_a_scenario_through_the_scenario_route_works(client):
    """The lever the refusal points at must actually be live, and dis-armable."""
    wanted = "weather_outage"
    before = {row["scenario_name"]
              for row in _get(client, "/support/generator/scenarios")}
    try:
        armed = client.post("/support/generator/scenarios",
                            json={"scenario_name": wanted})
        assert armed.status_code == 200, (
            f"POST /support/generator/scenarios returned {armed.status_code}: "
            f"{armed.text[:300]}"
        )
        names = {row["scenario_name"] for row in armed.json()}
        assert wanted in names, (
            f"POST {wanted!r} returned 200 but the armed set is {sorted(names)}"
        )
        assert wanted in {row["scenario_name"]
                          for row in _get(client, "/support/generator/scenarios")}
    finally:
        if wanted not in before:
            client.delete(f"/support/generator/scenarios/{wanted}")
    after = {row["scenario_name"]
             for row in _get(client, "/support/generator/scenarios")}
    assert wanted not in after, f"DELETE did not disarm {wanted!r}: {sorted(after)}"


def test_scenario_routes_still_validate_against_supports_whitelist(client):
    """A name support's engine does not honour is still a 400, not a silent row."""
    resp = client.post("/support/generator/scenarios",
                       json={"scenario_name": "moon_phase"})
    assert resp.status_code == 400, resp.text[:300]
    assert "scenario_name must be one of" in resp.json().get("detail", "")


def test_patch_volume_multiplier_is_still_a_live_lever(client):
    """The refusal is scoped to `active_scenario` — the volume lever must stay 200.

    A route that refused the whole PATCH (or dropped the other fields while adding
    the guard) would still satisfy the refusal test while breaking the two levers
    the Streamlit generator-control tab actually uses.
    """
    original = _state(client).get("volume_multiplier")
    assert original is not None, "/support/status reports no volume_multiplier"
    try:
        resp = client.patch("/support/generator/config", json={"volume_multiplier": 1.25})
        assert resp.status_code == 200, (
            f"PATCH volume_multiplier answered {resp.status_code}: {resp.text[:300]}"
        )
        assert float(resp.json()["volume_multiplier"]) == pytest.approx(1.25)
        assert float(_state(client)["volume_multiplier"]) == pytest.approx(1.25)
    finally:
        client.patch("/support/generator/config",
                     json={"volume_multiplier": float(original)})
    assert float(_state(client)["volume_multiplier"]) == pytest.approx(float(original))


def test_patch_tick_interval_is_still_a_live_lever(client):
    """The tick lever, same argument as the volume one — and it must persist."""
    original = _state(client).get("tick_interval_seconds")
    assert original, "/support/status reports no tick_interval_seconds"
    # Re-assert the configured value rather than a new one: changing the cadence of
    # a shared container would perturb every other test in this session.
    resp = client.patch("/support/generator/config",
                        json={"tick_interval_seconds": int(original)})
    assert resp.status_code == 200, (
        f"PATCH tick_interval_seconds answered {resp.status_code}: {resp.text[:300]}"
    )
    assert int(resp.json()["tick_interval_seconds"]) == int(original)


# ── the data the image actually produces ─────────────────────────────────────

def test_the_first_boot_backfill_wrote_every_channel(quiesced):
    """A support container that answers 200 on empty tables is still broken.

    CI waits for the first-boot 30-day backfill before this suite runs; the
    contract is that all three contact channels and the survey stream have rows.
    """
    counts = {}
    for path in ("/support/tickets", "/support/voice/calls",
                 "/support/chat/sessions", "/support/surveys"):
        counts[path] = _get(quiesced, path, limit=1, **WINDOW)["total"]
    empty = [path for path, total in counts.items() if not total]
    assert not empty, (
        f"these routes hold no rows after the first-boot backfill: {empty} — "
        f"counts were {counts}"
    )


def test_tickets_carry_a_real_unanswered_population(quiesced):
    """first_response_dt is a FACT, not a default (t_529c17bb).

    The lifecycle used to backfill ``first_response_dt`` on every ticket it
    touched (``COALESCE(t.first_response_dt, created_dt + random()*2h)``), so no
    ticket the 30-day backfill had resolved stayed unanswered: measured on
    test/107 2026-12-29 that is 0 of 19,603 tickets, and it made
    ``mart_support_ticket_sla.tickets_unanswered`` structurally 0 (and
    ``stg_support_tickets.has_first_response`` constant true).

    This is the form only the built image can assert: a settled 30-day backfill
    must hold BOTH answered tickets and tickets that never got a reply, and
    the unanswered ones cannot be only the freshly-created still-open rows —
    days that are already resolved/closed keep theirs.
    """
    rows, total = _walk(quiesced, "/support/tickets", 2000, WINDOW)
    assert total, "the backfill wrote no tickets — there is nothing to sample"
    assert len(rows) == total, f"walked {len(rows)} rows but total={total}"

    answered = [r for r in rows if r.get("first_response_dt") is not None]
    unanswered = [r for r in rows if r.get("first_response_dt") is None]
    assert answered, "no ticket carries a first_response_dt at all"
    assert unanswered, (
        "every one of the %d tickets carries a first_response_dt — the "
        "generator is answering tickets that never received a reply again "
        "(t_529c17bb); mart_support_ticket_sla.tickets_unanswered collapses "
        "to a structural 0" % total
    )
    settled = [r for r in unanswered if r.get("status") in ("resolved", "closed")]
    assert settled, (
        "unanswered tickets exist only as still-open rows: the lifecycle "
        "answers them as soon as it touches them, so tickets_unanswered is a "
        "transient artefact of the newest hour rather than a population "
        "(%d unanswered, all %s)" % (len(unanswered),
                                     sorted({r.get("status") for r in unanswered}))
    )
    pending_without_response = [
        r for r in rows
        if r.get("status") == "pending" and r.get("first_response_dt") is None
    ]
    assert not pending_without_response, (
        "%d pending tickets have no first_response_dt — a pending ticket "
        "carries a customer-visible agent note, which IS a response"
        % len(pending_without_response)
    )
    early = [
        r for r in answered
        if datetime.fromisoformat(r["first_response_dt"])
        < datetime.fromisoformat(r["created_dt"])
    ]
    assert not early, (
        f"{len(early)} tickets carry a first_response_dt BEFORE created_dt"
    )


# ── t_d2f7dae5: the declared subsets, the clocks, and the columns ────────────
#
# Each of these pins a contract data-lab consumes. They are HTTP-level because the
# static form (`support/generator/tests/test_support_contract_clocks.py`, which
# parses the source with `ast` because CI has no fastapi) cannot see whether the
# SQL a route emits is valid against THIS schema — the 42703 class t_04e1e8be is
# exactly that.

CLOCK_ROUTES = (
    "/support/tickets",
    "/support/voice/calls",
    "/support/chat/sessions",
    "/support/chat/messages",
    "/support/surveys",
    "/support/training/assignments",
)

# Every one of these is a clock no row can be newer than at read time, and every
# row must be newer than 2000-01-01: an "everything" and a "nothing" window prove
# the parameter is wired to the column rather than parsed and dropped.
FUTURE = "2099-01-01T00:00:00"
EPOCH = "2000-01-01T00:00:00"


def test_surveys_default_is_still_the_respondents(client):
    """`is_complete` defaults to true, and asking for it explicitly is a no-op."""
    default = _get(client, "/support/surveys", limit=1)
    explicit = _get(client, "/support/surveys", is_complete="true", limit=1)
    assert explicit["total"] == default["total"], (
        "is_complete=true returned a different population from the default — an "
        "existing caller's sNPS would change without it asking"
    )
    rows = _get(client, "/support/surveys", limit=50)["data"]
    assert all(r["is_complete"] for r in rows), (
        "the default route returned an unanswered survey: every row the sNPS "
        "population is computed from must carry a score"
    )
    assert all(r["nps_score"] is not None for r in rows)


def test_surveys_can_lift_the_is_complete_filter(client):
    """`is_complete=false` reaches the surveys sent and never answered.

    They are the denominator of a response rate, and they carry no score — an
    sNPS over respondents alone is biased up exactly when service is worst. On a
    container built from the fixed generator roughly 70% of surveys are
    non-respondents, so this is not a vacuous assertion there; on an older image
    the route must still answer (empty is a valid answer for that data dir).
    """
    body = _get(client, "/support/surveys", is_complete="false", limit=50)
    assert "data" in body and "total" in body, f"unexpected envelope: {sorted(body)}"
    rows = body["data"]
    assert all(r["is_complete"] is False for r in rows), (
        "is_complete=false returned a responded survey"
    )
    assert all(r["nps_score"] is None for r in rows), (
        "an unanswered survey carries an NPS score"
    )
    assert all(r["responded_dt"] is None for r in rows)
    # and the flag is visible in the payload, so a consumer can tell the halves apart
    assert "is_complete" in _get(client, "/support/surveys", limit=1)["data"][0]


@pytest.mark.parametrize("path", CLOCK_ROUTES)
def test_every_interaction_route_takes_an_insert_clock(client, path):
    """`created_after`/`created_before` bound `created_at` on all six tables."""
    everything = _get(client, path, limit=1, created_after=EPOCH)
    nothing = _get(client, path, limit=1, created_after=FUTURE)
    assert nothing["total"] == 0, (
        f"{path}?created_after=2099 returned {nothing['total']} rows — the "
        f"parameter is accepted and ignored"
    )
    assert everything["total"] >= 1, f"{path} holds no rows to window"
    bounded = _get(client, path, limit=1, created_before=FUTURE)
    assert bounded["total"] == everything["total"]
    rows = _get(client, path, limit=5)["data"]
    assert rows and all(r.get("created_at") for r in rows), (
        f"{path} does not project the insert clock it filters on — an incremental "
        f"consumer cannot hold a watermark it never sees"
    )


@pytest.mark.parametrize("path", ("/support/tickets", "/support/surveys",
                                  "/support/training/assignments"))
def test_the_mutated_in_place_routes_take_a_state_clock(client, path):
    """`updated_after`/`updated_before` — the only way a state change is visible.

    A ticket is resolved, a survey is answered and an assignment is completed IN
    PLACE. An insert-clock window returns the current state of every row and
    reports nothing about the change, so these routes must also window the state
    clock.
    """
    nothing = _get(client, path, limit=1, updated_after=FUTURE)
    assert nothing["total"] == 0, (
        f"{path}?updated_after=2099 returned {nothing['total']} rows — the state "
        f"clock is accepted and ignored"
    )
    rows = _get(client, path, limit=5)["data"]
    assert rows and all(r.get("updated_at") for r in rows), (
        f"{path} does not project updated_at"
    )


def test_tickets_project_the_category_and_the_description(client):
    """Both columns exist on every ticket and only the detail route projected them."""
    row = _get(client, "/support/tickets", limit=1)["data"][0]
    for column in ("category_id", "description", "created_at", "updated_at"):
        assert column in row, f"/support/tickets has no {column}: {sorted(row)}"
        assert row[column] is not None, f"/support/tickets returned a NULL {column}"


def test_hr_employees_projects_the_two_support_only_columns(client):
    """`skill_groups` and `aht_factor` are support-only, and both are measured.

    The projection is guarded by `_has_column`, so on grocery and gas-station the
    keys are OMITTED rather than published as NULLs (t_04e1e8be). This asserts the
    support side of that split on a real support data dir.
    """
    rows = _get(client, "/support/hr/employees", limit=20)["data"]
    assert rows, "/support/hr/employees returned no employees"
    assert "skill_groups" in rows[0], f"skill_groups missing: {sorted(rows[0])}"
    assert "aht_factor" in rows[0], f"aht_factor missing: {sorted(rows[0])}"
    assert any(r["skill_groups"] for r in rows), (
        "skill_groups is a column of NULLs on this data dir"
    )
    assert len({float(r["aht_factor"]) for r in rows}) > 1, (
        "aht_factor is a constant on this data dir"
    )


def test_a_retired_course_is_selectable(client):
    """`is_active` is projected, and `is_active=false` is a real query.

    The route filtered on the column without returning it, so a retired course was
    indistinguishable from a course that had never existed. No generator path
    writes `is_active = FALSE` today, so the false side is expected to be empty —
    what must hold is that it is a 200 with that flag selectable, not a 422.
    """
    live = _get(client, "/support/training/courses")
    assert live and "is_active" in live[0], f"is_active missing: {sorted(live[0])}"
    assert all(c["is_active"] for c in live)
    retired = _get(client, "/support/training/courses", is_active="false")
    assert isinstance(retired, list)
    assert all(c["is_active"] is False for c in retired)


def test_the_scorecard_states_its_own_denominator(client):
    """A score with no denominator is the statistic the card exists to prevent."""
    card = _get(client, "/support/surveys/scorecard", days=30)
    for key in ("surveys_sent", "responses", "response_rate_pct", "snps"):
        assert key in card, f"scorecard has no {key}: {sorted(card)}"
    assert card["surveys_sent"] >= card["responses"], (
        f"surveys_sent ({card['surveys_sent']}) is below responses "
        f"({card['responses']}) — the denominator excludes the respondents"
    )
    if card["surveys_sent"]:
        expected = round(100.0 * card["responses"] / card["surveys_sent"], 1)
        assert card["response_rate_pct"] == pytest.approx(expected, abs=0.15)



# ── t_194a7be7: keyset cursor paging on the two ticket-table routes ─────────
#
# /support/ticket-comments and /support/ticket-actions paged by OFFSET over
# ~3M-row tables, so a deep page walked every skipped entry (950 ms in-DB at
# offset 2.8M vs 3.4 ms at offset 0, t_cbf61112) and the nightly walk grew
# quadratically. The cursor pair `created_before` + `created_before_id` runs the
# literal two-column row comparison at OFFSET 0 against idx_tcom_created /
# idx_tact_created. The offset path is unchanged. These are the live checks;
# the SQL shape and the mid-walk-prepend semantics are pinned DB-free in
# support/generator/tests/test_support_ticket_keyset_paging.py.

TICKET_PAGE_ROUTES = (
    ("/support/ticket-comments", "comment_id"),
    ("/support/ticket-actions", "action_id"),
)


def _as_pair(row, id_key):
    return (datetime.fromisoformat(row["created_dt"]), uuid.UUID(row[id_key]))


def _cursor_walk(client, path, id_key, limit, **params):
    """First page by OFFSET, then every page by the envelope's next cursor.

    Returns (rows, first_page_total, cursor_pages_served).
    """
    first = _get(client, path, limit=limit, offset=0, **params)
    rows = list(first["data"])
    total = first["total"]
    cursor_pages = 0
    if not rows:
        return rows, total, cursor_pages
    cursor = (rows[-1]["created_dt"], rows[-1][id_key])
    more = len(rows) == limit
    while more:
        body = _get(client, path, limit=limit, count="false",
                    created_before=cursor[0], created_before_id=cursor[1], **params)
        cursor_pages += 1
        assert body["offset"] == 0, f"{path} cursor page echoed offset={body['offset']}"
        assert "total" not in body, f"{path} count=false cursor page still carried total"
        assert "next_created_before" in body and "next_created_before_id" in body, (
            f"{path} cursor page is missing the next cursor: {sorted(body)}")
        batch = body["data"]
        if not batch:
            break
        rows.extend(batch)
        assert body["next_created_before"] is not None
        cursor = (body["next_created_before"], body["next_created_before_id"])
        more = len(batch) == limit
    return rows, total, cursor_pages


@pytest.mark.parametrize("path,id_key", TICKET_PAGE_ROUTES)
def test_ticket_offset_path_envelope_is_still_the_old_four_keys(client, path, id_key):
    """No cursor: the byte-for-byte pre-t_194a7be7 envelope, key order included."""
    body = _get(client, path, limit=5, offset=0)
    assert list(body) == ["data", "total", "limit", "offset"], (
        f"{path} offset envelope changed: {list(body)}")
    assert body["limit"] == 5 and body["offset"] == 0
    assert isinstance(body["total"], int)


@pytest.mark.parametrize("path,id_key", TICKET_PAGE_ROUTES)
def test_ticket_cursor_page_is_strictly_older_and_echoes_the_next_cursor(
        quiesced, path, id_key):
    first = _get(quiesced, path, limit=5)
    assert len(first["data"]) == 5, f"{path} returned fewer than 5 rows to cut on"
    last = first["data"][-1]
    body = _get(quiesced, path, limit=5, count="false",
                created_before=last["created_dt"], created_before_id=last[id_key])
    assert list(body) == ["data", "limit", "offset",
                          "next_created_before", "next_created_before_id"], (
        f"{path} cursor envelope shape: {list(body)}")
    assert body["offset"] == 0 and body["limit"] == 5
    cut = _as_pair(last, id_key)
    for row in body["data"]:
        assert _as_pair(row, id_key) < cut, (
            f"{path} cursor page returned a row at/after the cursor: "
            f"{row['created_dt']} {row[id_key]} vs {last['created_dt']} {last[id_key]}")
    if body["data"]:
        tail = body["data"][-1]
        assert body["next_created_before"] == tail["created_dt"]
        assert body["next_created_before_id"] == tail[id_key]


@pytest.mark.parametrize("path,id_key", TICKET_PAGE_ROUTES)
def test_ticket_cursor_walk_lands_every_row_in_a_window_once(quiesced, path, id_key):
    """A cursor walk over a 24-hour window reaches `total` distinct ids, once each.

    A 24-hour window (not the whole table) keeps the live suite quick on a
    2.5M-row backfill while still crossing several page boundaries; the page
    size is derived from the window's total so the walk always has > 1 page,
    and the cursor-page count is asserted so the test cannot pass vacuously
    on an image that ignores the cursor params.
    """
    newest = _get(quiesced, path, limit=1)["data"]
    assert newest, f"{path} holds no rows after the backfill"
    end = datetime.fromisoformat(newest[0]["created_dt"])
    start = (end - timedelta(hours=24)).isoformat()
    params = {"start_dt": start, "end_dt": newest[0]["created_dt"]}

    window_total = _get(quiesced, path, limit=1, **params)["total"]
    assert window_total >= 10, (
        f"{path}: the 24-hour window holds only {window_total} rows — nothing to page")
    limit = max(1, min(2000, window_total // 4))

    rows, total, cursor_pages = _cursor_walk(quiesced, path, id_key, limit, **params)
    assert total == window_total
    assert cursor_pages >= 1, (
        f"{path}: the walk never requested a cursor page ({len(rows)} rows at "
        f"limit={limit}) — the cursor path was not exercised")
    ids = [r[id_key] for r in rows]
    assert len(ids) == total, (
        f"{path}: cursor walk landed {len(ids)} rows but the route reports "
        f"total={total} for the window — a row is duplicated or lost across a "
        "cursor page boundary")
    assert len(set(ids)) == len(ids), f"{path}: duplicate {id_key} across pages"
    pairs = [_as_pair(r, id_key) for r in rows]
    assert pairs == sorted(pairs, reverse=True), (
        f"{path}: cursor walk is not strictly descending on (created_dt, {id_key})")


@pytest.mark.parametrize("path,id_key", TICKET_PAGE_ROUTES)
def test_ticket_cursor_validation_refuses_mixed_and_half_cursors(client, path, id_key):
    """Half a cursor or cursor+offset is a 422, never a silent preference."""
    row = _get(client, path, limit=1)["data"][0]
    good = {"created_before": row["created_dt"], "created_before_id": row[id_key]}
    for label, params in (
        ("created_before alone", {"created_before": row["created_dt"]}),
        ("created_before_id alone", {"created_before_id": row[id_key]}),
        ("cursor + non-zero offset", {**good, "offset": 100}),
        ("cursor + a non-UUID id", {**good, "created_before_id": "not-a-uuid"}),
    ):
        resp = client.get(path, params=params)
        assert resp.status_code == 422, (
            f"{path}: {label} answered {resp.status_code}, expected 422: "
            f"{resp.text[:200]}")

    ok = client.get(path, params={**good, "offset": 0, "count": "false"})
    assert ok.status_code == 200, ok.text


@pytest.mark.parametrize("path,id_key", TICKET_PAGE_ROUTES)
def test_ticket_count_false_omits_total_and_skips_the_count(client, path, id_key):
    body = _get(client, path, limit=5, count="false")
    assert list(body) == ["data", "limit", "offset"], (
        f"{path} count=false envelope: {list(body)}")
    assert body["limit"] == 5 and body["offset"] == 0
    with_total = _get(client, path, limit=5)
    assert isinstance(with_total["total"], int)
