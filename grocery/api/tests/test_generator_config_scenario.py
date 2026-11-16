"""`PATCH /{industry}/generator/config {"active_scenario": …}` must not lie.

THE DEFECT (t_5f448f49)
=======================
Measured on the brain host's grocery container, 2026-11-16::

    control.generator_state.active_scenario = "rush_hour"   (last tick 14:07:47)
    PATCH /grocery/generator/config {"active_scenario":"weekend"} -> HTTP 200
    immediately after: "weekend"
    30 s later, next tick 14:08:17: "rush_hour"
    control.active_scenarios: 0 rows throughout — no weekend regime ever ran

`PATCH` is the documented way to switch a scenario, and the Streamlit Scenarios tab
uses it for gas-station. On grocery/support it was a lever that answered 200, showed
the new name in `/status` for up to one tick, and changed nothing — the third
instance of the class t_ec2f1107 closed.

THE FIX, AND WHY THIS SHAPE
===========================
Grocery's `run_tick` does not read the column; it derives the tag from
`control.active_scenarios` + `control.scenario_schedules`
(`scenario_engine.get_active_scenario_names`) and then overwrites
`active_scenario` with the merged tag "for API display". So on those industries the
column is a REPORT of the last tick, not a lever, and the honest change is to stop
accepting writes to it: the route now answers 400 and names the routes that do work
(`POST .../generator/scenarios` to arm, DELETE to disarm, `POST
.../scenario-schedules` for a dated window) — exactly what `base/ui/app.py`'s
`_scenarios` fragment already calls for grocery and support.

The alternative — make the PATCH clear `control.active_scenarios` and insert the one
name — was rejected: a `scenario_schedules` row covering today would still
contribute its names to the merge, so the requested regime would not be the only
active one and the lever would remain a half-truth; it would also give that table a
second writer beside the scenario routes.

gas-station is deliberately untouched: its engine passes
`state['active_scenario']` straight into `get_scenario_context`, so there the PATCH
IS live. `gas-station/api/tests/test_endpoints.py` pins that it stays live.

WHY A LIVE TEST
===============
The defect is only visible against a running container: the write succeeds and the
*next tick* undoes it, which no fake-cursor unit test can see. These tests therefore
talk to a served API (`VERISIM_API_BASE_URL`, default http://localhost:8010) and,
where a real tick is the evidence, read `control.generation_stats` — the ledger row
that says which regime a tick actually ran under.
"""
import time

import httpx
import pytest

# Long enough for a tick (the shipped tick_interval_seconds is 30) plus the write.
TICK_TIMEOUT_SECONDS = 180.0
TICK_SAMPLE_SECONDS = 3.0


def _client(api_base_url):
    return httpx.Client(base_url=api_base_url, timeout=30.0)


def _armed(client, industry="grocery"):
    resp = client.get(f"/{industry}/generator/scenarios")
    assert resp.status_code == 200, f"GET scenarios returned {resp.status_code}: {resp.text[:200]}"
    return {row["scenario_name"] for row in resp.json()}


def _state(client, industry="grocery"):
    resp = client.get(f"/{industry}/status")
    assert resp.status_code == 200, f"GET status returned {resp.status_code}: {resp.text[:200]}"
    return resp.json()["state"]


@pytest.mark.usefixtures("ensure_api_reachable")
def test_patch_active_scenario_is_refused_and_names_the_route_that_works(api_base_url):
    """The refusal, the route it names, and the proof that nothing was written.

    The table is compared too: a PATCH that "worked" by writing the table would be a
    different design than the one documented, so this pins that the route writes
    neither the column nor the table.
    """
    with _client(api_base_url) as client:
        armed_before = _armed(client)
        tag_before = _state(client)["active_scenario"]

        resp = client.patch("/grocery/generator/config", json={"active_scenario": "weekend"})

        assert resp.status_code == 400, (
            f"PATCH active_scenario answered {resp.status_code} on grocery; it must be "
            f"refused, not accepted and overwritten by the next tick (t_5f448f49). "
            f"Body: {resp.text[:300]}"
        )
        detail = resp.json().get("detail", "")
        assert "POST /grocery/generator/scenarios" in detail, (
            f"the refusal must name the route that works; got: {detail!r}"
        )
        assert "DELETE /grocery/generator/scenarios" in detail, (
            f"the refusal must name how to disarm a scenario; got: {detail!r}"
        )

        assert _armed(client) == armed_before, (
            "the refused PATCH changed control.active_scenarios — the route is "
            "supposed to write nothing for grocery/support"
        )
        if "weekend" not in armed_before and "weekend" not in tag_before.split("+"):
            assert _state(client)["active_scenario"] != "weekend", (
                "the refused PATCH still wrote control.generator_state.active_scenario"
            )


@pytest.mark.usefixtures("ensure_api_reachable")
def test_patch_still_updates_the_levers_that_are_real(api_base_url):
    """Only `active_scenario` is refused — the other two fields stay live.

    A guard that rejected the whole request body would silently break the Streamlit
    generator-control tab, which PATCHes `volume_multiplier` and
    `tick_interval_seconds` on grocery.
    """
    with _client(api_base_url) as client:
        before = _state(client)
        original = float(before["volume_multiplier"])
        wanted = 1.0 if original != 1.0 else 1.5
        try:
            resp = client.patch("/grocery/generator/config",
                                json={"volume_multiplier": wanted})
            assert resp.status_code == 200, resp.text[:300]
            assert float(resp.json()["volume_multiplier"]) == pytest.approx(wanted)
        finally:
            client.patch("/grocery/generator/config",
                         json={"volume_multiplier": original})


@pytest.mark.usefixtures("ensure_api_reachable")
def test_the_named_route_arms_and_disarms_a_scenario(api_base_url):
    """`POST .../scenarios` really is the lever the 400 points at.

    A refusal that named a route which did not work would be no better than the
    defect it replaces, so the round trip is pinned here as well.
    """
    with _client(api_base_url) as client:
        armed_before = _armed(client)
        try:
            resp = client.post("/grocery/generator/scenarios",
                               json={"scenario_name": "weekend"})
            assert resp.status_code == 200, resp.text[:300]
            assert "weekend" in {row["scenario_name"] for row in resp.json()}
        finally:
            client.delete("/grocery/generator/scenarios/weekend")
        assert _armed(client) == armed_before


@pytest.mark.usefixtures("ensure_api_reachable")
def test_an_armed_scenario_is_the_regime_the_next_tick_runs(api_base_url):
    """The end-to-end property the PATCH could never deliver: a tick actually runs it.

    Arms `weekend` through the documented route, waits for the generator's ledger to
    record a tick under it, and disarms. `control.generation_stats.scenario_tag` is
    written by `run_tick` itself from the context its rows were generated under
    (t_ac80c514), so a tag carrying `weekend` is a tick that ran the regime — not a
    column that was merely written.

    Skipped (not failed) when the generator is paused: the session-scoped
    `quiesced_generator` fixture pauses it for the paging walks, and a paused
    generator does not tick, so there is nothing to observe.
    """
    with _client(api_base_url) as client:
        state = _state(client)
        if not state.get("is_running") or state.get("mode") != "realtime":
            pytest.skip(
                f"generator is not ticking in realtime (state: {state.get('mode')}, "
                f"running={state.get('is_running')}) — no tick can run the regime"
            )

        # The session-scoped `quiesced_generator` fixture pauses the generator for the
        # paging walks and keeps it paused until the session ends, so by the time this
        # file runs it is normally paused. Resume it for the duration and restore the
        # pause afterwards, rather than depending on the file order to be live.
        was_paused = bool(state.get("is_paused"))
        if was_paused:
            client.post("/grocery/generator/resume")

        armed_before = _armed(client)
        tick_before = state.get("last_tick_at")
        try:
            assert client.post("/grocery/generator/scenarios",
                               json={"scenario_name": "weekend"}).status_code == 200

            # `last_tick_at` is the tick's completion clock, written by
            # `record_stats` in the same transaction as the ledger row — so once it
            # moves, there is a fresh `control.generation_stats` row to read.
            deadline = time.monotonic() + TICK_TIMEOUT_SECONDS
            while time.monotonic() < deadline:
                time.sleep(TICK_SAMPLE_SECONDS)
                if _state(client).get("last_tick_at") != tick_before:
                    break
            tag = (client.get("/grocery/stats/generation", params={"limit": 1})
                   .json()["data"][0]["scenario_tag"])
            assert tag and "weekend" in tag.split("+"), (
                f"no tick ran under the armed weekend regime within "
                f"{TICK_TIMEOUT_SECONDS:.0f}s (newest ledger tag: {tag!r}); "
                f"POST /grocery/generator/scenarios is the route the PATCH refusal "
                f"names, so it has to be the one that works"
            )
        finally:
            if "weekend" not in armed_before:
                client.delete("/grocery/generator/scenarios/weekend")
            if was_paused:
                client.post("/grocery/generator/pause")


@pytest.mark.usefixtures("ensure_api_reachable")
@pytest.mark.parametrize("industry", ["grocery", "support"])
def test_every_table_driven_industry_refuses_the_patch(api_base_url, industry):
    """Both industries whose engine reads the tables — not just grocery.

    The grocery image strips the support and gas-station route sections, so support
    answers 404 there and the request is skipped: that image genuinely cannot serve
    the route, and pretending otherwise would be a lie about coverage. Against an
    unstripped API backed by a support database (the image built from
    `support/standalone/Dockerfile`) the same assertion runs.
    """
    with _client(api_base_url) as client:
        status = client.get(f"/{industry}/status")
        if status.status_code == 404:
            pytest.skip(f"this image does not serve the {industry} industry")

        resp = client.patch(f"/{industry}/generator/config",
                            json={"active_scenario": "weekend"})
        assert resp.status_code == 400, (
            f"PATCH active_scenario answered {resp.status_code} on {industry}: {resp.text[:300]}"
        )
        detail = resp.json().get("detail", "")
        assert f"POST /{industry}/generator/scenarios" in detail, detail
