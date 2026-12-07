"""Fixtures for the support API contract tests (t_72ed75f4).

The suite runs against a live support standalone container. It exists because
nothing else in the repo sees this product's API at all: the generator unit tests
(`support/generator/tests/`) never start postgres, never apply `schema.sql`, never
run supervisord and never mount the **stripped** API, so every failure that only
appears in the built image — a route whose table is missing, a strip script that
deleted the wrong section, a shared `/{industry}/...` projection that names a
column support's schema does not declare — reached `main` green until this file
existed. Grocery and gas-station have had that live half since t_a6ecb731; this is
support's.

The suite auto-skips when no API is up, so it is safe to run locally; in CI the
workflow's smoke step resolves the container's address into
`VERISIM_SUPPORT_API_BASE_URL` and the container is verified reachable, so a skip
there is a silent hole rather than a convenience.

Where the routes are NOT uniform, the tests follow the real contract instead of
assuming one shape (the gas-station suite learned this the hard way, t_a6ecb731):
`/support/queues`, `/support/categories`, `/support/training/courses`,
`/support/agents/performance`, `/support/voice/summary` and
`/support/surveys/scorecard` are NOT paginated; everything else under
`/support/` that returns rows is `{data, total, limit, offset}`.
"""
import os
import time

import httpx
import pytest

# The support standalone image publishes its API on 8012 (`-p 8012:8000`, see
# support/standalone/Dockerfile). The workflow's smoke step exports the address it
# actually resolved into VERISIM_SUPPORT_API_BASE_URL; the default only exists so
# a container started by hand on the documented port works without extra env.
API_BASE_URL = os.environ.get("VERISIM_SUPPORT_API_BASE_URL", "http://localhost:8012")

# An EXPLICIT address is a contract: the caller has already proven the container is
# up (the CI smoke step does exactly that), so losing it between the smoke test and
# this suite must be a FAILURE, not a silent skip. Only the defaulted local address
# degrades to a skip. Without this, a container that died after the smoke step would
# turn the blocking `API contract tests` job green with zero assertions — the
# "green publish, nothing published" shape (t_44f5663e) applied to a test gate.
API_BASE_URL_EXPLICIT = "VERISIM_SUPPORT_API_BASE_URL" in os.environ

# A paginated route every tick can write. A canary count that stops moving means
# the tick (or backfill day) in flight has finished, which is what makes two
# page walks comparable.
SETTLE_CANARY = "/support/tickets"
SETTLE_TIMEOUT_SECONDS = 300.0
SETTLE_SAMPLE_SECONDS = 1.5

# The routes the support image is supposed to serve, in the form FastAPI's
# OpenAPI document carries them: the shared routes are declared as
# `/{industry}/...` templates and `/docs` lists the TEMPLATE, not the expanded
# path. `/support/status` is served by the route declared `/{industry}/status`,
# so asserting the expanded form against the spec fails on a correct image (the
# first CI run of the gas-station suite did exactly that, t_a6ecb731).
#
# Deliberately missing: the shared `/{industry}/pos/...` and
# `/{industry}/inventory/...` routes. They survive the strip (they are templates,
# not support-specific sections) but support's `schema.sql` creates neither a
# `pos` nor an `inv` schema, so they answer 500 on a support data dir — a
# pre-existing shape of this product, recorded in
# `support/generator/docs/api_capability_contract.md`, not something this suite
# should pin as correct.
SUPPORT_ROUTES = (
    "/{industry}/status",
    "/{industry}/generator/start",
    "/{industry}/generator/stop",
    "/{industry}/generator/pause",
    "/{industry}/generator/resume",
    "/{industry}/generator/config",
    # Served by support and honest about it: support publishes no retention
    # contract, so the route answers `published: false, publishes_contract: false`
    # by design (t_2a7996b5). Listed here so a strip that deleted it fails.
    "/{industry}/generator/contract",
    "/{industry}/hr/locations",
    "/{industry}/hr/employees",
    "/{industry}/stats/generation",
    "/{industry}/stats/today",
    "/{industry}/stats/backfill-progress",
    "/{industry}/stats/recent",
    "/{industry}/stats/distributions",
    "/support/queues",
    "/support/categories",
    "/support/customers",
    "/support/tickets",
    "/support/tickets/{ticket_id}",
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
    "/support/generator/scenarios/{scenario_name}",
    "/support/generator/scenario-schedules",
    "/support/generator/scenario-schedules/{schedule_id}",
)

# The callable form of the same set — what a consumer actually requests. The
# path-parameter routes are excluded here and exercised by their own tests, which
# have to supply a real ticket id / scenario name first.
SUPPORT_CALLABLE = tuple(
    r.replace("{industry}", "support")
    for r in SUPPORT_ROUTES
    if "{" not in r.replace("{industry}", "")
)


@pytest.fixture(scope="session")
def client():
    """An HTTP client for the live support API.

    Skips when the defaulted local address is not answering (so the suite is safe to
    run on a dev box with no container); FAILS when an EXPLICIT
    VERISIM_SUPPORT_API_BASE_URL was exported and does not answer, because a CI job
    that proves the container reachable and then skips every assertion is a green
    gate with no coverage.
    """
    def _unreachable(reason):
        if API_BASE_URL_EXPLICIT:
            pytest.fail(
                f"VERISIM_SUPPORT_API_BASE_URL is set to {API_BASE_URL} but the API "
                f"is not answering: {reason}. In CI the smoke step already proved "
                f"this container up, so this is a dead container or a wrong address — "
                f"not a reason to skip the contract suite."
            )
        pytest.skip(f"support API at {API_BASE_URL} not reachable: {reason}")

    try:
        resp = httpx.get(f"{API_BASE_URL}/health", timeout=5.0)
        if resp.status_code != 200:
            _unreachable(f"/health returned {resp.status_code}")
    except Exception as exc:  # noqa: BLE001
        _unreachable(str(exc))

    with httpx.Client(base_url=API_BASE_URL, timeout=60.0) as c:
        yield c


def row_total(c, path=SETTLE_CANARY):
    """The canary row count. Fails loudly if the route stops answering."""
    resp = c.get(path, params={"limit": 1})
    if resp.status_code != 200:
        pytest.fail(
            f"the settle canary {path} returned {resp.status_code}: {resp.text[:300]} "
            f"— the generator is not answering, so nothing can be settled"
        )
    body = resp.json()
    if "total" not in body:
        pytest.fail(
            f"{path} answered 200 but returned no 'total': {sorted(body)}. The route "
            f"is supposed to be paginated — if its shape changed, the settle logic "
            f"and the pagination tests both need updating."
        )
    return body["total"]


@pytest.fixture(scope="session")
def quiesced(client):
    """Pause the generator for the session and wait until it really has stopped.

    Paging is only comparable while nothing is inserting: a tick that lands
    mid-walk shifts every later page, which looks exactly like pagination loss.
    `/generator/pause` is cooperative — the generator finishes the tick (or the
    rest of the backfill) before honouring it — so a paused generator can still be
    writing. Wait for the canary count to hold still across two samples.

    Session-scoped on purpose: pausing and resuming around every walk would itself
    perturb the counts it is trying to hold still.
    """
    state = client.get("/support/status").json().get("state", {})
    was_running = bool(state.get("is_running")) and not state.get("is_paused")
    if not was_running:
        yield client
        return

    client.post("/support/generator/pause")

    deadline = time.monotonic() + SETTLE_TIMEOUT_SECONDS
    previous = row_total(client)
    settled = False
    while time.monotonic() < deadline:
        time.sleep(SETTLE_SAMPLE_SECONDS)
        current = row_total(client)
        if current == previous:
            settled = True
            break
        previous = current

    if not settled:
        client.post("/support/generator/resume")
        pytest.fail(
            f"{SETTLE_CANARY} was still growing {SETTLE_TIMEOUT_SECONDS:.0f}s after the "
            f"generator was paused (last count {previous}) — row counts are not "
            f"comparable while something is inserting"
        )

    try:
        yield client
    finally:
        client.post("/support/generator/resume")
