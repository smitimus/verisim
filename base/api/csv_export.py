"""
CSV export for the data routes — `?format=csv` as a middleware, not 40 route edits.

Every data route in `base/api/main.py` returns the same envelope::

    {"data": [ {...}, {...} ], "total": 8123, "limit": 1000, "offset": 0}

Adding a `format` parameter to each route body would mean editing ~40 functions and
would collide with any concurrent work that touches the route signatures (t_b63e7b21 is
normalising every route to `/{industry}/`). A middleware sees the *response* instead,
so it is orthogonal to route paths and covers every current and future data route for
free — including ones added by other work.

Contract:

* ``?format=csv`` (or ``=text/csv``) on any route returning the envelope → ``text/csv``
  with a header row and one line per ``data`` row.
* The pagination envelope (``total``/``limit``/``offset``) does not fit in a CSV body, so
  it moves to **response headers** — ``X-Total``, ``X-Limit``, ``X-Offset`` — which is what
  keeps the export losslessly resumable: a client pages with ``?offset=`` exactly as it
  does in JSON, and reads ``X-Total`` to know when to stop.
* Routes returning a bare list (``/grocery/pos/departments``, ``/grocery/stats/generation``,
  the summary routes) are exported too, with the same headers, since a list of dicts has
  the same shape.
* A result with **zero rows** is an empty body, not a bare header row. The column list is
  derived from the rows, so there are no column names to emit when there are no rows — and
  synthesising a header would make the export's schema depend on some *previous* page, which
  is precisely the coupling that makes a resumable export unreliable. ``X-Total: 0`` and
  ``X-Rows-Exported: 0`` are how a client tells "empty result" from "broken serialiser".
* A route that returns a single object (``/grocery/status``) or a nested mapping
  (``/grocery/stats/distributions``) has no single row shape, so guessing a CSV layout for
  it would invent a contract. Asking for CSV from one is a ``422`` naming the route and
  explaining that JSON is available without the parameter — loud and specific, rather than
  JSON returned under a CSV request.
* ``format`` is stripped from the query before the route sees it, so a route can never
  observe it as an unexpected query parameter.

Deliberately NOT implemented: Parquet. It needs pyarrow/pandas in the API image (a real
dependency change to three Dockerfiles and three requirements files), and the acceptance
criterion on this card is CSV. Adding a heavy native dep for an unused format is worse than
leaving it out and naming it here.
"""
from __future__ import annotations

import csv
import io
import json
from typing import Any, Dict, Iterable, List, Optional

# `fastapi` is imported INSIDE the two functions that need it, not here. This module is
# also imported by the offline unit tests, and the CI job that runs the API contract suite
# installs `httpx`/`pytest` only (it talks to a live container over HTTP) — a module-level
# `from fastapi import Request` made collection fail there with
# `ModuleNotFoundError: No module named 'fastapi'` (main-push run 399, job 1063). The pure
# half — `rows_to_csv`, `_is_data_envelope`, `wants_csv`, `strip_format_param` — must be
# importable anywhere, so the annotations below are strings and every fastapi name is
# resolved at call time.

# The envelope every paginated data route returns.
ENVELOPE_KEYS = ("total", "limit", "offset")

CSV_CONTENT_TYPE = "text/csv; charset=utf-8"


def _is_data_envelope(payload: Any) -> bool:
    """True for ``{"data": [...], ...}`` and for a bare list of row dicts."""
    if isinstance(payload, list):
        return all(isinstance(row, dict) for row in payload)
    if not isinstance(payload, dict):
        return False
    rows = payload.get("data")
    if not isinstance(rows, list):
        return False
    return all(isinstance(row, dict) for row in rows)


def _column_order(rows: List[Dict[str, Any]]) -> List[str]:
    """
    Column order for the header.

    Keys are unioned in first-seen order across all rows rather than taken from row 0
    alone: the routes build their rows with a fixed SELECT list, but a row can still carry
    a key another row lacks (``FILTER`` aggregates produce NULL, not a missing key, but a
    joined column is exactly the case where two rows of one result set disagree). Emitting
    the union keeps every value addressable by name; taking row 0's keys would silently
    drop a column that only some rows populated.
    """
    columns: List[str] = []
    seen = set()
    for row in rows:
        for key in row:
            if key not in seen:
                seen.add(key)
                columns.append(key)
    return columns


def _cell(value: Any) -> str:
    """Render one value. csv.QUOTE_MINIMAL handles quoting, commas and newlines."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    # datetime/date/Decimal are rendered by str(); a UUID is rendered by str() too. ISO
    # timestamps must not be re-formatted here — the client parses what the route
    # returned, and re-formatting would make the CSV disagree with the JSON.
    return str(value)


def rows_to_csv(rows: Iterable[Dict[str, Any]]) -> str:
    """Render row dicts as CSV text, header first. An empty set yields an empty body."""
    rows = list(rows)
    buffer = io.StringIO()
    if not rows:
        return ""
    writer = csv.writer(buffer, lineterminator="\n")
    columns = _column_order(rows)
    writer.writerow(columns)
    for row in rows:
        writer.writerow([_cell(row.get(column)) for column in columns])
    return buffer.getvalue()


def _filename(request: Request) -> str:
    """
    A Content-Disposition filename derived from the path, so a browser download is
    self-describing instead of `download.csv`.
    """
    slug = request.url.path.strip("/").replace("/", "_")
    slug = "".join(ch if ch.isalnum() or ch in "-_" else "-" for ch in slug)
    return f"{slug or 'verisim'}.csv"


def _envelope_headers(payload: Any) -> Dict[str, str]:
    """Lift the pagination envelope into `X-` headers (see the module docstring)."""
    if not isinstance(payload, dict):
        return {}
    return {
        f"X-{key.capitalize()}": str(payload[key])
        for key in ENVELOPE_KEYS
        if key in payload
    }


def build_csv_response(payload: Any, request: Request) -> Response:
    """Convert a data envelope into a `text/csv` response."""
    from fastapi.responses import Response

    rows = payload if isinstance(payload, list) else payload["data"]
    body = rows_to_csv(rows)
    return Response(
        content=body,
        media_type=CSV_CONTENT_TYPE,
        headers={
            **_envelope_headers(payload),
            "Content-Disposition": f'attachment; filename="{_filename(request)}"',
            # Rows exported, so a client can assert it got a whole page without
            # parsing the body.
            "X-Rows-Exported": str(len(rows)),
        },
    )


def wants_csv(request: Request) -> bool:
    """
    Whether the client asked for CSV.

    Only the query parameter is honoured, not `Accept`. `Accept: text/csv` is ambiguous in
    practice (browsers and httpx send their own Accept, and the routes are documented as
    JSON), and silently switching representation on a header would break the documented
    contract for every existing client. `format=csv` is explicit or it does not happen.
    """
    value = request.query_params.get("format")
    return value is not None and value.strip().lower() in ("csv", "text/csv")


def strip_format_param(request: Request) -> None:
    """
    Remove `format` from the query so a route never sees an unexpected parameter.

    A `GET` route signature has no `format` parameter, so FastAPI would ignore an unknown
    query key anyway — but a route that inspects `request.query_params` (the windowing
    contract tests walk route signatures, and `format` is not one of them) must not see a
    key the client invented. Mutating the underlying scope keeps the visible query in
    sync with what the route will actually receive.
    """
    if "format" not in request.query_params:
        return
    query = request.scope.get("query_string", b"")
    parts = [
        part for part in query.split(b"&")
        if part and part.split(b"=", 1)[0] != b"format"
    ]
    request.scope["query_string"] = b"&".join(parts)


async def _json_body(response) -> Any:
    """
    Decode a JSON response body, or None if it is not JSON.

    `BaseHTTPMiddleware` hands the inner middleware a `_StreamingResponse`, NOT the
    `JSONResponse` the route returned — it carries only `status_code` and `headers`, with
    the body still an unread stream. So `response.json()` (a `JSONResponse` method) does not
    exist here and raises `AttributeError`, which is the reason an earlier version of this
    middleware silently did nothing: the `except Exception: return response` below swallowed
    it and every `?format=csv` request quietly got JSON back.

    So the body has to be collected off the stream explicitly. `b""` means an empty body,
    which is not JSON — return None rather than raising.
    """
    body = b""
    async for chunk in response.body_iterator:
        body += chunk if isinstance(chunk, bytes) else chunk.encode("utf-8")
    if not body:
        return None
    try:
        return json.loads(body)
    except ValueError:
        return None


def register_csv_export(app, on_unsupported=None) -> None:
    """
    Install the `?format=csv` middleware on `app`.

    `on_unsupported(path)` is called when a route answered 200 but its payload has no
    tabular form; the default returns a 422 naming the route so a client asking for CSV
    from `/grocery/status` learns why instead of receiving JSON it cannot parse.
    """
    from fastapi import Request  # noqa: F401  (the closure's annotation, as a string)
    from fastapi.responses import JSONResponse, Response

    @app.middleware("http")
    async def csv_export(request: Request, call_next):
        wants = wants_csv(request)
        if wants:
            strip_format_param(request)
        response = await call_next(request)
        if not wants or response.status_code != 200:
            return response

        media_type = response.headers.get("content-type", "")
        if "application/json" not in media_type:
            return response

        payload = await _json_body(response)
        if payload is None:
            # Not JSON, or an empty body. The stream has been consumed, so the original
            # response object can no longer be replayed — rebuild it from what we read.
            return Response(content=b"", status_code=response.status_code,
                            media_type=media_type, headers=dict(response.headers))

        if _is_data_envelope(payload):
            return build_csv_response(payload, request)

        if on_unsupported is not None and on_unsupported(request.url.path):
            return on_unsupported(request.url.path)
        return JSONResponse(
            status_code=422,
            content={
                "detail": (
                    f"{request.url.path} has no tabular form, so it cannot be exported as "
                    f"CSV. Drop ?format=csv to get its JSON representation."
                ),
                "path": request.url.path,
                "format": "csv",
            },
        )