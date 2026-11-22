"""
Live contract tests for CSV export, the reset guard, and the tick-stats range endpoint.

These run against the container CI has already started and already waited out of backfill
(same fixtures as `test_pagination.py`: `ensure_api_reachable` for reachability,
`quiesced_generator` for a settled row count).

What is NOT here, and why: no test calls `POST /{industry}/generator/reset` with the
confirmation token. That endpoint deletes every generated row, and CI's container is the
data source for the rest of this suite — a test that wipes it would be asserting a
destructive operation on shared state. What is asserted instead is the whole guard surface
(a bare POST, `?confirm=true`, a wrong token, an unknown industry), plus the reset module's
own logic in `test_export_and_reset.py`, which needs no database at all.
"""
import csv
import io

import pytest

CSV_ROUTES = [
    "/grocery/pos/transactions",
    "/grocery/pos/transaction-items",
    "/grocery/pos/price-history",
    "/grocery/pos/return-items",
    "/grocery/online/orders",
    "/grocery/timeclock/events",
    "/grocery/hr/schedules",
]


@pytest.mark.usefixtures("ensure_api_reachable")
@pytest.mark.parametrize("path", CSV_ROUTES)
def test_data_routes_export_csv(api_base_url, path):
    """
    `?format=csv` on any data route returns CSV whose header matches the route's own JSON.

    Comparing against the JSON response rather than a hardcoded column list is the point: the
    export must not lose or rename a column relative to what a client already reads.
    """
    import httpx

    page = httpx.get(f"{api_base_url}{path}",
                     params={"limit": 5}, timeout=15.0).json()
    resp = httpx.get(f"{api_base_url}{path}",
                     params={"limit": 5, "format": "csv"}, timeout=15.0)

    assert resp.status_code == 200, f"{path} returned {resp.status_code}"
    assert "text/csv" in resp.headers.get("content-type", ""), \
        f"{path} returned {resp.headers.get('content-type')} for format=csv"

    rows = list(csv.reader(io.StringIO(resp.text)))
    body = page["data"]

    if not body:
        # Zero rows is an EMPTY BODY by contract, not a header-only file (the column names
        # would otherwise depend on a previous page). A short seed legitimately has an empty
        # route — `/pos/return-items` on a 3-day data dir, since a return is written 2-21
        # days after its sale — so this is a case to assert, not to fail on.
        assert rows == [], f"{path} returned {rows[:1]} for a zero-row page"
        assert resp.headers.get("X-Total") == "0"
        assert resp.headers.get("X-Rows-Exported") == "0"
        return

    assert rows, f"{path} returned an empty CSV body"
    header = rows[0]

    # Every column the JSON payload carried must be in the CSV header.
    for column in body[0]:
        assert column in header, \
            f"{path}: JSON payload has '{column}' but the CSV header does not"
    # And the CSV must have exactly as many data rows as the JSON page.
    assert len(rows) - 1 == len(body), \
        f"{path}: CSV has {len(rows) - 1} data rows, JSON page has {len(body)}"

    # The pagination envelope moves into headers, and must agree with the JSON route.
    assert resp.headers.get("X-Total") == str(page["total"]), \
        f"{path}: X-Total={resp.headers.get('X-Total')} but total={page['total']}"
    assert resp.headers.get("X-Limit") == str(page["limit"])
    assert resp.headers.get("X-Offset") == str(page["offset"])


@pytest.mark.usefixtures("ensure_api_reachable")
def test_csv_export_paginates_like_json(api_base_url):
    """A CSV client pages with `?offset=` and reads X-Total, so the export stays resumable."""
    import httpx

    first = httpx.get(f"{api_base_url}/grocery/pos/transactions",
                      params={"limit": 3, "offset": 0, "format": "csv"}, timeout=15.0)
    second = httpx.get(f"{api_base_url}/grocery/pos/transactions",
                       params={"limit": 3, "offset": 3, "format": "csv"}, timeout=15.0)

    assert first.headers.get("X-Offset") == "0"
    assert second.headers.get("X-Offset") == "3"
    assert first.headers.get("X-Total") == second.headers.get("X-Total")

    # `csv.reader` is an iterator, not a sequence — materialise it before slicing.
    a = list(csv.reader(io.StringIO(first.text)))[1:]
    b = list(csv.reader(io.StringIO(second.text)))[1:]
    if a and b:
        assert not set(tuple(r) for r in a) & set(tuple(r) for r in b), \
            "offset=0 and offset=3 returned the same rows"


@pytest.mark.usefixtures("ensure_api_reachable")
def test_csv_export_does_not_disturb_window_filters(api_base_url):
    """
    `format=csv` must be invisible to the route's own filtering: a window that matches no
    rows in JSON must also produce no rows in CSV, or the parameter would look like a filter.

    A zero-row result is an EMPTY body, not a bare header. The column list is derived from
    the rows themselves, so with no rows there are no column names to emit — and inventing a
    header here would mean the export's schema would depend on a *previous* page, which is
    exactly the coupling that makes a resumable export unreliable. `X-Total: 0` is how the
    client learns the result is empty.
    """
    import httpx

    far_future = "2999-01-01T00:00:00+00:00"
    as_json = httpx.get(f"{api_base_url}/grocery/pos/price-history",
                        params={"start_dt": far_future, "limit": 10}, timeout=15.0).json()
    as_csv = httpx.get(f"{api_base_url}/grocery/pos/price-history",
                       params={"start_dt": far_future, "limit": 10,
                               "format": "csv"}, timeout=15.0)

    assert as_json["total"] == 0
    assert as_csv.status_code == 200
    assert as_csv.headers.get("X-Total") == "0"
    assert as_csv.headers.get("X-Rows-Exported") == "0"
    assert as_csv.text.strip() == ""
    assert list(csv.reader(io.StringIO(as_csv.text))) == []

    # ... and a window that DOES match rows exports them, so the empty body above is the
    # filter's doing and not a broken serialiser.
    populated = httpx.get(f"{api_base_url}/grocery/pos/price-history",
                          params={"limit": 5, "format": "csv"}, timeout=15.0)
    assert populated.headers.get("X-Total") != "0"
    assert len(list(csv.reader(io.StringIO(populated.text)))) >= 2


@pytest.mark.usefixtures("ensure_api_reachable")
def test_json_is_unchanged_without_the_parameter(api_base_url):
    """The documented contract is JSON by default — existing clients must not notice."""
    import httpx

    resp = httpx.get(f"{api_base_url}/grocery/pos/transactions",
                     params={"limit": 2}, timeout=15.0)
    assert resp.status_code == 200
    assert "application/json" in resp.headers.get("content-type", "")
    assert set(resp.json()) >= {"data", "total", "limit", "offset"}


@pytest.mark.usefixtures("ensure_api_reachable")
def test_non_tabular_route_refuses_csv_loudly(api_base_url):
    """
    `/status` is one object, so it has no row shape. Asking for CSV must not quietly hand
    back JSON under a CSV request.
    """
    import httpx

    resp = httpx.get(f"{api_base_url}/grocery/status",
                     params={"format": "csv"}, timeout=15.0)
    assert resp.status_code == 422, \
        f"expected 422 for a non-tabular route, got {resp.status_code}"
    detail = resp.json().get("detail", "")
    assert "status" in detail and "CSV" in detail


# ---------------------------------------------------------------------------
# Reset — guard surface only. The destructive path is never called from CI; see the
# module docstring.
# ---------------------------------------------------------------------------

@pytest.mark.usefixtures("ensure_api_reachable")
@pytest.mark.parametrize("params", [
    {},                          # a bare POST
    {"confirm": "true"},         # a guessable confirmation must not work
    {"confirm": "1"},
    {"confirm": "yes"},
    {"confirm": ""},
    {"confirm": "wrong_token"},
])
def test_reset_refuses_without_the_exact_token(api_base_url, params):
    import httpx

    resp = httpx.post(f"{api_base_url}/grocery/generator/reset",
                      params=params, timeout=15.0)
    assert resp.status_code == 400, \
        f"reset accepted {params} — the guard is not holding (got {resp.status_code})"
    assert "WIPE_AND_RESEED" in resp.json().get("detail", "")


@pytest.mark.usefixtures("ensure_api_reachable")
def test_reset_on_an_unknown_industry_is_404_not_a_wipe(api_base_url):
    import httpx

    resp = httpx.post(f"{api_base_url}/no-such-industry/generator/reset",
                      params={"confirm": "WIPE_AND_RESEED"}, timeout=15.0)
    assert resp.status_code == 404, f"got {resp.status_code}"


# ---------------------------------------------------------------------------
# Stats range
# ---------------------------------------------------------------------------

@pytest.mark.usefixtures("ensure_api_reachable")
@pytest.mark.parametrize("interval", ["minute", "hour", "day"])
def test_stats_range_accepts_each_interval(api_base_url, interval):
    import httpx

    resp = httpx.get(f"{api_base_url}/grocery/stats/range",
                     params={"interval": interval}, timeout=20.0)
    assert resp.status_code == 200, f"got {resp.status_code}: {resp.text[:200]}"
    body = resp.json()
    assert "buckets" in body and "totals" in body


@pytest.mark.usefixtures("ensure_api_reachable")
def test_stats_range_rejects_an_unknown_interval(api_base_url):
    import httpx

    resp = httpx.get(f"{api_base_url}/grocery/stats/range",
                     params={"interval": "fortnight"}, timeout=15.0)
    assert resp.status_code == 422


@pytest.mark.usefixtures("ensure_api_reachable")
def test_stats_range_window_bounds_the_result(api_base_url):
    """
    The whole point of the endpoint: `/stats/generation` is a recency window capped at 1000
    ticks and always ending now, so it cannot answer a question about a past period. A
    window that cannot contain anything must return nothing.
    """
    import httpx

    wide = httpx.get(f"{api_base_url}/grocery/stats/range",
                     params={"recorded_after": "2000-01-01T00:00:00",
                             "recorded_before": "2999-01-01T00:00:00"}, timeout=30.0).json()
    empty = httpx.get(f"{api_base_url}/grocery/stats/range",
                      params={"recorded_after": "2999-01-01T00:00:00",
                              "recorded_before": "2999-01-02T00:00:00"}, timeout=15.0).json()

    assert wide["totals"]["ticks"] > 0, "an all-time window should see ticks"
    assert empty["totals"]["ticks"] == 0
    assert empty["buckets"] == []


@pytest.mark.usefixtures("ensure_api_reachable")
def test_stats_range_buckets_are_ordered_and_total_the_ticks(api_base_url):
    """A gap or an out-of-order bucket would make a timeline chart silently wrong."""
    import httpx

    body = httpx.get(f"{api_base_url}/grocery/stats/range",
                     params={"recorded_after": "2000-01-01T00:00:00",
                             "recorded_before": "2999-01-01T00:00:00",
                             "interval": "day"}, timeout=30.0).json()
    buckets = body["buckets"]
    assert buckets, "expected at least one bucket over an all-time window"

    keys = [b["bucket"] for b in buckets]
    assert keys == sorted(keys), "buckets are not in ascending time order"
    assert sum(b["ticks"] for b in buckets) == body["totals"]["ticks"], \
        "the per-bucket tick counts do not sum to the reported total"


@pytest.mark.usefixtures("ensure_api_reachable")
def test_stats_range_rejects_a_backwards_window(api_base_url):
    import httpx

    resp = httpx.get(f"{api_base_url}/grocery/stats/range",
                     params={"recorded_after": "2026-10-05T00:00:00",
                             "recorded_before": "2026-10-01T00:00:00"}, timeout=15.0)
    assert resp.status_code == 400


@pytest.mark.usefixtures("ensure_api_reachable")
def test_include_ticks_returns_raw_rows(api_base_url):
    import httpx

    body = httpx.get(f"{api_base_url}/grocery/stats/range",
                     params={"include_ticks": "true",
                             "recorded_after": "2000-01-01T00:00:00",
                             "recorded_before": "2999-01-01T00:00:00"}, timeout=30.0).json()
    ticks = body["ticks"]
    assert len(ticks) <= 5000, "include_ticks must stay capped"
    if ticks:
        # A raw tick row carries the per-tick counters the aggregates sum.
        assert "pos_transactions_generated" in ticks[0]
        assert "recorded_at" in ticks[0]