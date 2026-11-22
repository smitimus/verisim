"""
Unit tests for the CSV export middleware and the generator-reset planner.

These run offline: no database, no container. `base/api/main.py` is only reachable when a
live API is up (the `grocery/api/tests/` contract suite auto-skips without one), so the
logic that decides *what* to export and *which tables* to clear is pinned here where it
always runs.

Two things are guarded that a live test cannot see:

* **the FK closure and order.** `inv.stockout_events` has foreign keys to both
  `pos.transactions` and `online.orders`; the vendor layer's `inv.short_ship_events`
  references `fulfillment.items`/`fulfillment.orders` and `inv.supplier_credit_memos`
  references those events. A reset empties the parents, so every such child has to be
  emptied first — and nothing fails until a data dir actually holds those rows.
  `_clear_date_range` learned this the hard way (t_959cd040, t_ddd474f6); the reset list is
  checked against the schema's own FK graph here so it cannot regress the same way.
* **reference data.** Deleting a seeded table would leave the running generator writing
  foreign keys into empty tables, because it holds those UUIDs in memory from `seed_all()`.
"""
import pathlib
import re
import sys

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]
API_DIR = REPO_ROOT / "base" / "api"
sys.path.insert(0, str(API_DIR))

import csv_export  # noqa: E402
import generator_reset  # noqa: E402


# ---------------------------------------------------------------------------
# CSV export — rendering
# ---------------------------------------------------------------------------

def test_rows_render_with_a_header_row():
    body = csv_export.rows_to_csv([
        {"a": 1, "b": "x"},
        {"a": 2, "b": "y"},
    ])
    assert body == "a,b\n1,x\n2,y\n"


def test_empty_result_renders_no_body():
    assert csv_export.rows_to_csv([]) == ""


def test_columns_are_the_union_across_rows():
    """
    Two rows of one result set may not carry the same keys. Taking row 0's keys would
    silently drop a column that only some rows populated.
    """
    body = csv_export.rows_to_csv([
        {"a": 1},
        {"b": 2},
    ])
    header = body.splitlines()[0].split(",")
    assert header == ["a", "b"]


def test_column_order_is_first_seen_not_alphabetical():
    body = csv_export.rows_to_csv([{"zebra": 1, "apple": 2}])
    assert body.splitlines()[0] == "zebra,apple"


def test_none_renders_empty_and_bool_is_lowercase():
    body = csv_export.rows_to_csv([{"a": None, "b": True, "c": False}])
    assert body.splitlines()[1] == ",true,false"


def test_values_with_commas_quotes_and_newlines_are_quoted():
    """
    The regression a hand-rolled `",".join(...)` would ship: a product name with a comma
    shifts every later column, so a client reading column 3 gets column 2's value.

    Parsed with `io.StringIO` rather than `str.splitlines()`: an embedded newline inside a
    quoted field is data, and `splitlines()` treats it as a row break (so the round trip
    below would "pass" with `line1line2` — the newline silently lost). StringIO is what a
    real csv consumer does.
    """
    import csv as _csv
    import io
    rows = [{"name": 'He said "hi", loudly', "note": "line1\nline2", "plain": "ok"}]
    parsed = list(_csv.reader(io.StringIO(csv_export.rows_to_csv(rows))))
    assert parsed[0] == ["name", "note", "plain"]
    assert parsed[1] == ['He said "hi", loudly', "line1\nline2", "ok"]


def test_timestamps_are_not_reformatted():
    """
    The client must be able to parse the CSV the same way it parses the JSON, so values go
    through `str()` unchanged rather than being normalised on the way out.
    """
    stamp = "2026-10-03T22:46:26.744398-04:00"
    body = csv_export.rows_to_csv([{"recorded_at": stamp}])
    assert stamp in body


def test_numeric_values_are_not_scientifically_notated():
    """A Decimal or float must render as its plain string, never as 1e-05."""
    from decimal import Decimal
    body = csv_export.rows_to_csv([{"amount": Decimal("0.00001")}])
    assert body.splitlines()[1] == "0.00001"


# ---------------------------------------------------------------------------
# CSV export — payload classification
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("payload", [
    {"data": [{"a": 1}], "total": 1, "limit": 1, "offset": 0},
    [{"a": 1}],
    {"data": [], "total": 0, "limit": 1, "offset": 0},
    [],
])
def test_tabular_payloads_are_recognised(payload):
    assert csv_export._is_data_envelope(payload)


@pytest.mark.parametrize("payload", [
    {"state": {}, "today": {}},              # /status — one object
    {"transactions_by_day": [], "by_store": []},  # /stats/distributions — nested
    {"detail": "not found"},                 # an error body
    "a string",
    42,
    None,
])
def test_non_tabular_payloads_are_rejected(payload):
    """A payload with no row shape must not be guessed into a CSV contract."""
    assert not csv_export._is_data_envelope(payload)


def test_envelope_keys_become_headers():
    headers = csv_export._envelope_headers(
        {"data": [], "total": 99, "limit": 10, "offset": 20, "extra": "x"}
    )
    assert headers == {"X-Total": "99", "X-Limit": "10", "X-Offset": "20"}


def test_headers_carry_no_pagination_for_a_bare_list():
    assert csv_export._envelope_headers([{"a": 1}]) == {}


# ---------------------------------------------------------------------------
# CSV export — the query parameter
# ---------------------------------------------------------------------------

class _FakeRequest:
    """Just enough of a Starlette Request for the middleware's helpers."""

    def __init__(self, query=b"", path="/grocery/pos/transactions"):
        self.scope = {"query_string": query}
        self.url = type("U", (), {"path": path})()

    @property
    def query_params(self):
        from urllib.parse import parse_qs
        return {k: v[0] for k, v in parse_qs(self.scope["query_string"].decode()).items()}


@pytest.mark.parametrize("value", ["csv", "CSV", " text/csv ", "text/csv"])
def test_csv_is_requested_only_by_an_explicit_format_parameter(value):
    assert csv_export.wants_csv(_FakeRequest(f"format={value}".encode()))


@pytest.mark.parametrize("query", [
    b"", b"limit=5", b"format=json", b"format=parquet", b"format=",
])
def test_anything_else_is_not_csv(query):
    assert not csv_export.wants_csv(_FakeRequest(query))


def test_format_is_stripped_before_the_route_sees_the_query():
    """A route that inspects query_params must never see a key the client invented."""
    request = _FakeRequest(b"limit=5&format=csv&offset=10")
    csv_export.strip_format_param(request)
    from urllib.parse import parse_qs
    remaining = parse_qs(request.scope["query_string"].decode())
    assert "format" not in remaining
    assert remaining == {"limit": ["5"], "offset": ["10"]}


def test_stripping_a_query_without_format_leaves_it_untouched():
    request = _FakeRequest(b"limit=5")
    csv_export.strip_format_param(request)
    assert request.scope["query_string"] == b"limit=5"


# ---------------------------------------------------------------------------
# Generator reset — the guard and the planner
# ---------------------------------------------------------------------------

def test_confirm_token_is_not_a_truthy_value():
    """
    `?confirm=true` is the kind of thing a retry loop or a health check sends by accident.
    The token must not be guessable by a client that has not read the error message.
    """
    token = generator_reset.CONFIRM_TOKEN
    assert token.lower() not in ("true", "yes", "1", "y")
    assert len(token) >= 8


def test_generated_and_reference_tables_do_not_overlap():
    """Overlap means a reset would delete seed data the running generator holds in memory."""
    for industry, generated in generator_reset.GENERATED_TABLES.items():
        reference = set(generator_reset.REFERENCE_TABLES.get(industry, []))
        overlap = set(generated) & reference
        assert not overlap, f"{industry}: {overlap} is both seeded and generated"


def test_no_generated_table_is_listed_twice():
    for industry, tables in generator_reset.GENERATED_TABLES.items():
        assert len(tables) == len(set(tables)), f"{industry}: duplicate table in reset list"


def test_plan_skips_tables_the_data_dir_does_not_have():
    """A pre-t_959cd040 data dir has no stockout tables; the reset must not fail on them."""
    present = {"pos.transactions", "pos.transaction_items", "control.generation_stats"}
    targets, missing = generator_reset.plan_reset("grocery", present)
    assert set(targets) == present
    assert "inv.stockout_events" in missing
    assert "weather.daily" in missing


def test_plan_for_an_unknown_industry_is_empty():
    targets, missing = generator_reset.plan_reset("bogus", {"pos.transactions"})
    assert targets == [] and missing == []


def test_default_backfill_range_is_inclusive_of_both_ends():
    from datetime import date
    start, end = generator_reset.default_backfill_range(30, today=date(2026, 10, 3))
    assert end == date(2026, 10, 3)
    assert start == date(2026, 9, 3)
    assert (end - start).days + 1 == 31      # 30 days back + today, as the generator does it


def test_backwards_range_is_rejected():
    from datetime import date
    with pytest.raises(ValueError, match="before"):
        generator_reset.validate_range(date(2026, 10, 3), date(2026, 9, 3))


def test_absurdly_wide_range_is_rejected():
    from datetime import date
    with pytest.raises(ValueError, match="3650"):
        generator_reset.validate_range(date(2000, 1, 1), date(2026, 1, 1))


# ---------------------------------------------------------------------------
# The FK order, checked against the schemas themselves
# ---------------------------------------------------------------------------

SCHEMA_FILES = [
    REPO_ROOT / "grocery" / "generator" / "schema.sql",
    REPO_ROOT / "gas-station" / "generator" / "schema.sql",
    REPO_ROOT / "support" / "generator" / "schema.sql",
]

INDUSTRY_SCHEMA = {
    "grocery": REPO_ROOT / "grocery" / "generator" / "schema.sql",
    "gas-station": REPO_ROOT / "gas-station" / "generator" / "schema.sql",
    "support": REPO_ROOT / "support" / "generator" / "schema.sql",
}


def _fk_parents(schema_path):
    """-> {child_table: {parent_table, ...}} parsed from the DDL."""
    parents = {}
    table = None
    for line in schema_path.read_text().splitlines():
        match = re.match(r"\s*CREATE TABLE (?:IF NOT EXISTS )?([\w]+\.[\w]+)", line)
        if match:
            table = match.group(1)
            parents.setdefault(table, set())
            continue
        if table:
            for parent in re.findall(r"REFERENCES ([\w]+\.[\w]+)\s*\(", line):
                parents[table].add(parent)
    return parents


@pytest.mark.parametrize("industry", sorted(INDUSTRY_SCHEMA))
def test_reset_order_is_child_before_parent(industry):
    """
    Every FK among the tables a reset empties must point from an EARLIER table to a LATER
    one in the list, i.e. the list is already in child-first order.

    Note the blind spot this test has by construction: it only sees FKs *between two listed
    tables* (`if child not in position: continue`). A table missing from the list entirely
    is invisible to it — which is exactly how the vendor layer's `inv.short_ship_events`
    slipped past it. `test_no_table_referencing_a_cleared_table_is_left_behind` below closes
    that hole; the two tests are the pair that keeps the list honest as `schema.sql` grows.
    """
    schema_path = INDUSTRY_SCHEMA[industry]
    assert schema_path.exists(), f"schema missing for {industry}"
    parents = _fk_parents(schema_path)

    order = generator_reset.GENERATED_TABLES[industry]
    position = {table: index for index, table in enumerate(order)}

    for child, child_parents in parents.items():
        if child not in position:
            continue
        for parent in child_parents:
            if parent not in position:
                continue
            assert position[child] < position[parent], (
                f"{industry}: {child} (position {position[child]}) is emptied AFTER its "
                f"parent {parent} (position {position[parent]}) — the DELETE will trip the "
                f"foreign key and roll the whole reset back"
            )


def test_every_generated_table_exists_in_its_schema():
    """
    A typo'd table name would 500 at runtime; catch it here instead.

    No exemptions: `weather.daily` used to be listed as "ahead of this branch", but
    `grocery/generator/schema.sql` creates it now (its only FK is `hr.locations`, reference
    data), so the exemption was weakening the assertion it existed to make.
    """
    for industry, tables in generator_reset.GENERATED_TABLES.items():
        ddl = INDUSTRY_SCHEMA[industry].read_text()
        for table in tables:
            assert re.search(rf"CREATE TABLE (?:IF NOT EXISTS )?{re.escape(table)}\b", ddl), (
                f"{industry}: reset list names {table}, which {INDUSTRY_SCHEMA[industry].name} "
                f"never creates"
            )


def test_stockout_table_is_in_the_reset_list():
    """
    The specific defect, pinned by name: `inv.stockout_events` references `pos.transactions`
    and `online.orders`, both of which a reset empties. If it is ever dropped from the list
    again, the reset breaks the moment a stockout row exists.
    """
    assert "inv.stockout_events" in generator_reset.GENERATED_TABLES["grocery"]


@pytest.mark.parametrize("industry", sorted(INDUSTRY_SCHEMA))
def test_no_table_referencing_a_cleared_table_is_left_behind(industry):
    """
    Rule 2 of the reset list, checked against the DDL: a table that references a table the
    reset empties must itself be emptied (or be declared reference data). Otherwise the
    parent's DELETE trips that FK and the whole reset rolls back.

    This is the test the merge onto `origin/main` needed. The 2026-10-03 list predates the
    vendor layer, so `inv.short_ship_events` — which references `fulfillment.items` and
    `fulfillment.orders` — was absent, and `inv.supplier_credit_memos` and the two
    `inv.dsd_*` tables with it. Nothing failed until a reset met a data dir that has those
    rows, which is every data dir seeded since t_d59b551f.
    """
    parents = _fk_parents(INDUSTRY_SCHEMA[industry])
    cleared = set(generator_reset.GENERATED_TABLES[industry])
    reference = set(generator_reset.REFERENCE_TABLES[industry])

    offenders = {}
    for child, child_parents in parents.items():
        if child in cleared or child in reference:
            continue
        hit = sorted(parent for parent in child_parents if parent in cleared)
        if hit:
            offenders[child] = hit

    assert not offenders, (
        f"{industry}: these tables reference a table the reset empties but are neither in "
        f"GENERATED_TABLES nor in REFERENCE_TABLES — the DELETE of the parent will trip the "
        f"FK and roll the reset back: {offenders}"
    )


def test_seed_only_state_is_not_emptied():
    """
    The shelf is created once, by `seed_inventory()` inside `seed_all()` at boot, and
    nothing re-creates the rows afterwards. A reset that empties it does not get fresh
    shelves — it gets NO shelves: measured on a disposable container (2026-11-21), the
    next backfill wrote 62,628 `inv.stockout_events` and zero `pos.transactions` (every
    line capped at on-hand 0), and realtime then stayed at POS: 0 forever.

    So these tables belong on the reference side of the line, and this test exists so a
    future "clear everything" tidy-up has to argue with the measurement.
    """
    for industry in ("grocery", "gas-station"):
        generated = generator_reset.GENERATED_TABLES[industry]
        reference = generator_reset.REFERENCE_TABLES[industry]
        assert "inv.stock_levels" not in generated, (
            f"{industry}: inv.stock_levels is seed-only state — emptying it leaves the "
            f"generator with no shelf and no way to recreate one")
        assert "inv.stock_levels" in reference, (
            f"{industry}: inv.stock_levels must be declared reference data so the "
            f"generated/reference split stays exhaustive")


def test_the_vendor_layer_is_emptied_before_the_fulfillment_it_hangs_off():
    """
    The drift above, pinned by name so a future pruning of the list has to argue with it:
    the credit memo is the short-ship event's child, and the event is a child of the
    fulfillment rows.
    """
    order = generator_reset.GENERATED_TABLES["grocery"]
    position = {table: index for index, table in enumerate(order)}
    for table in ("inv.supplier_credit_memos", "inv.short_ship_events",
                  "inv.dsd_delivery_items", "inv.dsd_deliveries"):
        assert table in position, f"{table} missing from the grocery reset list"
    assert position["inv.supplier_credit_memos"] < position["inv.short_ship_events"]
    assert position["inv.short_ship_events"] < position["fulfillment.items"]
    assert position["inv.dsd_delivery_items"] < position["inv.dsd_deliveries"]