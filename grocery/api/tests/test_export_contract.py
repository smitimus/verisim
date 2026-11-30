"""
Live contract tests for CSV export, the reset guard, and the tick-stats range endpoint.

These run against the container CI has already started and already waited out of backfill
(same fixtures as `test_pagination.py`: `ensure_api_reachable` for reachability,
`quiesced_generator` for a settled row count).

Paging envelopes are only comparable while nothing is inserting, and the container's
generator keeps writing after the backfill has finished. Two GETs a few milliseconds apart
can therefore legitimately see different row counts: main-push run 654 read `total=59` from
the JSON page, a batch of online orders landed, and the CSV read answered `X-Total=87`, which
reddened the whole job. So the envelope assertion is built in two layers (`_check_csv_route`):

* `quiesced_generator` pauses the generator and waits for the canary to hold still, which is
  the state in which the contract's *exact* equality is meaningful; and
* the CSV read is bracketed by a JSON read on either side, so a tick that is still finishing
  when the pause lands — `/pos/transactions` is written earlier in a tick than
  `/online/orders`, so the canary can settle before the online batch does — cannot redden it
  either. The bracket collapses to exact equality at rest and still rejects a CSV total that
  disagrees with the route it wraps.

What is NOT here, and why: no test calls `POST /{industry}/generator/reset` with the
confirmation token. That endpoint deletes every generated row, and CI's container is the
data source for the rest of this suite — a test that wipes it would be asserting a
destructive operation on shared state. What is asserted instead is the whole guard surface
(a bare POST, `?confirm=true`, a wrong token, an unknown industry), plus the reset module's
own logic in `test_export_and_reset.py`, which needs no database at all.
"""
import csv
import io

import httpx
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


def _assert_csv_total_bracketed(path, csv_total, before_total, after_total):
    """
    The CSV read happened between the two JSON reads, so its total must lie between them.

    Every route in `CSV_ROUTES` filters on optional windows only, so under a running
    generator its `total` is non-decreasing — nothing deletes rows except an explicit reset,
    which no test in this suite calls. At rest the two JSON reads are equal and this
    collapses to the exact equality the contract promises; while a batch is landing in the
    middle, the CSV total is still pinned to the interval the JSON reads actually measured.

    A CSV total outside the bracket is a real defect: the export counted a different
    filter, a different table, or a snapshot the route itself never served.
    """
    assert before_total <= csv_total <= after_total, (
        f"{path}: CSV X-Total={csv_total} is outside the JSON totals that bracket it "
        f"[{before_total}, {after_total}] — the export disagrees with the route it wraps"
    )


def _check_csv_route(path, fetch):
    """
    Assert the `?format=csv` contract for one route through a `fetch` callable.

    `fetch(params)` returns the `httpx.Response` for a GET of `path` with those query
    parameters, so the same assertions run against the live container (the test below) and
    against a scripted table that plants a batch between the reads (the teeth tests). The
    two sides are the contract: every column the JSON page carries is in the CSV header, each
    CSV data row is one JSON row, and the paging envelope moves into the `X-` headers — exactly
    at rest, and inside the interval the bracketing JSON reads measure while rows are landing.
    """
    page = fetch({"limit": 5}).json()
    resp = fetch({"limit": 5, "format": "csv"})
    after = fetch({"limit": 5}).json()

    assert resp.status_code == 200, f"{path} returned {resp.status_code}"
    assert "text/csv" in resp.headers.get("content-type", ""), \
        f"{path} returned {resp.headers.get('content-type')} for format=csv"

    rows = list(csv.reader(io.StringIO(resp.text)))
    body = page["data"]

    # The totals first: this is the assertion a growing table used to flake (run 654).
    csv_total = int(resp.headers["X-Total"])
    _assert_csv_total_bracketed(path, csv_total, page["total"], after["total"])

    if not body:
        # The JSON page was empty. At rest the export must be empty too; with a batch
        # landing between the reads it can legitimately carry a row, and then there is no
        # JSON column reference to compare it against — the bracket above is what holds.
        if not rows:
            # Zero rows is an EMPTY BODY by contract, not a header-only file (the column
            # names would otherwise depend on a previous page). A short seed legitimately
            # has an empty route — `/pos/return-items` on a 3-day data dir, since a return
            # is written 2-21 days after its sale — so this is a case to assert, not to
            # fail on.
            assert resp.headers.get("X-Total") == "0"
            assert resp.headers.get("X-Rows-Exported") == "0"
        return

    assert rows, f"{path} returned an empty CSV body"
    header = rows[0]

    # Every column the JSON payload carried must be in the CSV header.
    for column in body[0]:
        assert column in header, \
            f"{path}: JSON payload has '{column}' but the CSV header does not"
    # Row-for-row parity. Both sides request the same page (`limit=5, offset=0`), so when
    # the table holds at least one full page — which the CSV's own X-Total, read after the
    # fact, tells us — a full page of exactly `limit` rows is the only correct answer. A
    # table with fewer rows bounds the page itself, and a batch landing between the reads can
    # lengthen it — but it can never SHORTEN it, because nothing in this suite deletes rows
    # and these totals are non-decreasing (see `_assert_csv_total_bracketed`). So the JSON
    # page we already hold is a valid lower bound even in the short-table branch; relaxing it
    # to zero would turn row parity into a no-op for every route with fewer than `limit` rows.
    if csv_total >= page["limit"]:
        assert len(rows) - 1 == page["limit"], \
            f"{path}: CSV has {len(rows) - 1} data rows, expected a full page " \
            f"of {page['limit']} (X-Total={csv_total})"
    else:
        assert len(body) <= len(rows) - 1 <= page["limit"], \
            f"{path}: CSV has {len(rows) - 1} data rows for a {page['limit']}-row page, " \
            f"but the JSON page carried {len(body)}"

    # `X-Rows-Exported` is the middleware's own count of the page it just serialised, so it
    # is race-proof: it must agree with the body it describes, whatever the table does.
    assert resp.headers.get("X-Rows-Exported") == str(len(rows) - 1), \
        f"{path}: X-Rows-Exported={resp.headers.get('X-Rows-Exported')} " \
        f"but the body has {len(rows) - 1} rows"

    # The pagination envelope moves into headers, and must agree with the JSON route.
    assert resp.headers.get("X-Limit") == str(page["limit"])
    assert resp.headers.get("X-Offset") == str(page["offset"])


@pytest.mark.usefixtures("ensure_api_reachable", "quiesced_generator")
@pytest.mark.parametrize("path", CSV_ROUTES)
def test_data_routes_export_csv(api_base_url, path):
    """
    `?format=csv` on any data route returns CSV whose header matches the route's own JSON.

    Comparing against the JSON response rather than a hardcoded column list is the point: the
    export must not lose or rename a column relative to what a client already reads.
    """
    def fetch(params):
        return httpx.get(f"{api_base_url}{path}", params=params, timeout=15.0)

    _check_csv_route(path, fetch)


# ---------------------------------------------------------------------------
# Teeth for the envelope check: a planted batch between the two reads must not redden the
# contract, and a CSV total that genuinely disagrees with its route still must. These need
# no API and no database — they drive `_check_csv_route` with a scripted `fetch`.
# ---------------------------------------------------------------------------

def _json_page(total, ids):
    return {"data": [{"order_id": i} for i in ids], "total": total,
            "limit": 5, "offset": 0}


def _csv_page(total, ids):
    header = "order_id\n" if ids else ""
    body = "".join(f"{i}\n" for i in ids)
    return {
        "content-type": "text/csv; charset=utf-8",
        "X-Total": str(total),
        "X-Limit": "5",
        "X-Offset": "0",
        "X-Rows-Exported": str(len(ids)),
    }, header + body


class _ScriptedFetch:
    """A `fetch` that answers calls in order from `responses`, then fails loudly."""

    def __init__(self, responses):
        self.remaining = list(responses)
        self.calls = []

    def __call__(self, params):
        self.calls.append(params)
        assert self.remaining, \
            f"the route was fetched {len(self.calls)} times, more than scripted"
        return self.remaining.pop(0)


def _json_response(payload):
    return httpx.Response(200, json=payload)


def _csv_response(total, ids):
    headers, body = _csv_page(total, ids)
    return httpx.Response(200, text=body, headers=headers)


def test_a_batch_landing_between_the_two_reads_does_not_redden_the_contract():
    """
    The run-654 shape: JSON `total=59`, a batch of online orders lands, CSV `X-Total=87`.

    The export is correct — it read the table later — and the bracketing JSON read after it
    proves that, so the contract holds without loosening the assertion to `>=`.
    """
    fetch = _ScriptedFetch([
        _json_response(_json_page(59, ["a", "b", "c", "d", "e"])),
        _csv_response(87, ["a", "b", "c", "d", "e"]),
        _json_response(_json_page(87, ["a", "b", "c", "d", "e"])),
    ])

    _check_csv_route("/grocery/online/orders", fetch)

    # ... and the reads really are ordered JSON -> CSV -> JSON, or the bracket is meaningless.
    assert [p.get("format") for p in fetch.calls] == [None, "csv", None]


def test_a_settled_table_still_gets_the_exact_equality():
    """At rest the bracket has both ends equal — the strong form of the contract."""
    fetch = _ScriptedFetch([
        _json_response(_json_page(59, ["a", "b", "c", "d", "e"])),
        _csv_response(59, ["a", "b", "c", "d", "e"]),
        _json_response(_json_page(59, ["a", "b", "c", "d", "e"])),
    ])

    _check_csv_route("/grocery/online/orders", fetch)


@pytest.mark.parametrize("csv_total, before, after", [
    (42, 59, 87),   # below what the earlier JSON read already saw — a lost filter
    (90, 59, 87),   # above what the later JSON read sees — an invented count
])
def test_a_csv_total_outside_the_bracket_still_fails(csv_total, before, after):
    """Teeth: the bracket must reject a total the route never served at either read."""
    fetch = _ScriptedFetch([
        _json_response(_json_page(before, ["a"])),
        _csv_response(csv_total, ["a"]),
        _json_response(_json_page(after, ["a"])),
    ])

    with pytest.raises(AssertionError, match="outside the JSON totals that bracket it"):
        _check_csv_route("/grocery/online/orders", fetch)


def test_a_row_count_that_contradicts_the_body_still_fails():
    """Teeth: `X-Rows-Exported` is measured against the body it describes, not the table."""
    headers, body = _csv_page(87, ["a", "b", "c", "d", "e"])
    headers["X-Rows-Exported"] = "4"
    fetch = _ScriptedFetch([
        _json_response(_json_page(87, ["a", "b", "c", "d", "e"])),
        httpx.Response(200, text=body, headers=headers),
        _json_response(_json_page(87, ["a", "b", "c", "d", "e"])),
    ])

    with pytest.raises(AssertionError, match="X-Rows-Exported"):
        _check_csv_route("/grocery/online/orders", fetch)


def test_a_short_page_from_a_full_table_still_fails():
    """Teeth: a page that lost rows must redden even though the total is plausible."""
    fetch = _ScriptedFetch([
        _json_response(_json_page(87, ["a", "b", "c", "d", "e"])),
        _csv_response(87, ["a"]),
        _json_response(_json_page(87, ["a", "b", "c", "d", "e"])),
    ])

    with pytest.raises(AssertionError, match="expected a full page"):
        _check_csv_route("/grocery/online/orders", fetch)


def test_a_short_table_is_not_a_false_red():
    """A table with fewer rows than the page bounds the page itself — that is not a defect."""
    fetch = _ScriptedFetch([
        _json_response(_json_page(3, ["a", "b", "c"])),
        _csv_response(3, ["a", "b", "c"]),
        _json_response(_json_page(3, ["a", "b", "c"])),
    ])

    _check_csv_route("/grocery/online/orders", fetch)


def test_a_short_page_from_a_short_table_still_fails():
    """Teeth: a short table does not license a CSV page shorter than the JSON page.

    `csv_total < page["limit"]` is the branch where the table bounds the page itself, so
    the page size is not pinned to `limit` — but the read is still of a table that only
    grows, so it can never hold FEWER rows than the JSON page the CSV wraps. The pre-fix
    else-branch (`0 <= rows <= limit`) passed this silently; the JSON page is the lower
    bound.
    """
    fetch = _ScriptedFetch([
        _json_response(_json_page(3, ["a", "b", "c"])),
        _csv_response(3, ["a"]),
        _json_response(_json_page(3, ["a", "b", "c"])),
    ])

    with pytest.raises(AssertionError, match="the JSON page carried 3"):
        _check_csv_route("/grocery/online/orders", fetch)


@pytest.mark.usefixtures("ensure_api_reachable", "quiesced_generator")
def test_csv_export_paginates_like_json(api_base_url):
    """A CSV client pages with `?offset=` and reads X-Total, so the export stays resumable."""
    before = httpx.get(f"{api_base_url}/grocery/pos/transactions",
                       params={"limit": 3}, timeout=15.0).json()
    first = httpx.get(f"{api_base_url}/grocery/pos/transactions",
                      params={"limit": 3, "offset": 0, "format": "csv"}, timeout=15.0)
    second = httpx.get(f"{api_base_url}/grocery/pos/transactions",
                       params={"limit": 3, "offset": 3, "format": "csv"}, timeout=15.0)
    after = httpx.get(f"{api_base_url}/grocery/pos/transactions",
                      params={"limit": 3}, timeout=15.0).json()

    assert first.headers.get("X-Offset") == "0"
    assert second.headers.get("X-Offset") == "3"

    # Two CSV reads of a live table do not have to agree exactly; each must still be a
    # total the route itself served between the JSON reads that bracket them.
    for resp in (first, second):
        _assert_csv_total_bracketed("/grocery/pos/transactions",
                                    int(resp.headers.get("X-Total")),
                                    before["total"], after["total"])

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