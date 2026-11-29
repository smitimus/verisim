"""The backfill-window contract, over HTTP (t_6bd8199e).

Two things a caller can depend on:

* `GET /{industry}/generator/contract` answers "what is the oldest day this
  generator will write" and "what is the smallest source-DB retention window that
  cannot touch one of those days" — the same numbers the DB table carries, so a
  consumer that already speaks HTTP needs no second credential.
* `POST /{industry}/generator/start` cannot be used to reach below the floor. The
  clamp happens BEFORE `force` clears anything: clearing a range the generator is
  contractually not allowed to re-create would delete history and then leave it
  deleted, and reaching below the floor is exactly how a retention delete on the
  source DB gets undone.

The mutation test restores the generator's previous mode, so it is safe to run
against a slot that is generating realtime.
"""
import httpx
import pytest


def _state(client):
    return client.get("/grocery/status").json()["state"]


@pytest.mark.parametrize("path", ["/grocery/generator/contract"])
def test_contract_route_publishes_the_window(api_base_url, ensure_api_reachable, path):
    with httpx.Client(base_url=api_base_url, timeout=30.0) as client:
        resp = client.get(path)
    assert resp.status_code == 200, resp.text
    body = resp.json()

    if not body.get("published"):
        pytest.skip("generator has not published control.generator_contract yet")

    window = body["backfill_window_days"]
    assert isinstance(window, int) and window >= 1
    # The ordering rule, asserted on the served numbers rather than on prose.
    assert body["min_source_retention_days"] == window + 1
    assert body["min_source_retention_days"] > window
    assert body["contract"]["backfill_window_days"] == str(window)
    assert body["backfill_floor_date"]


def test_generator_start_cannot_reach_below_the_floor(api_base_url, ensure_api_reachable):
    """A backfill_start far below the floor comes back clamped, not honoured.

    This is the API half of the fix: `run_backfill` clamps too, but a `force`ed
    request would already have DELETED the range by then.
    """
    with httpx.Client(base_url=api_base_url, timeout=60.0) as client:
        contract = client.get("/grocery/generator/contract").json()
        if not contract.get("published"):
            pytest.skip("generator has not published control.generator_contract yet")
        floor = contract["backfill_floor_date"]

        before = _state(client)
        try:
            resp = client.post("/grocery/generator/start", json={
                "mode": "backfill",
                "backfill_start": "2020-01-01",
                "backfill_end": "2020-01-02",
            })
            assert resp.status_code == 200, resp.text
            applied = resp.json()
            assert applied["backfill_start_date"] == floor, (
                "the API honoured a backfill_start 6 years below the floor: "
                f"{applied['backfill_start_date']!r} (floor {floor!r})")
            # The whole requested range is below the floor, so there is nothing
            # this generator may write — it must not invent a range above it.
            assert applied["backfill_end_date"] == "2020-01-02"
        finally:
            _restore(client, before)


def _restore(client, before):
    """Put the generator back the way the test found it."""
    mode = before.get("mode")
    if mode == "backfill" and before.get("backfill_start_date"):
        client.post("/grocery/generator/start", json={
            "mode": "backfill",
            "backfill_start": before["backfill_start_date"],
            "backfill_end": before["backfill_end_date"],
        })
    else:
        client.post("/grocery/generator/start", json={"mode": "realtime"})
    if before.get("is_paused"):
        client.post("/grocery/generator/pause")
    if not before.get("is_running"):
        client.post("/grocery/generator/stop")
