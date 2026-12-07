"""
Pytest runner for the cross-schema integrity harness (Verisim #11).

Two kinds of tests:

1. DB-free contract tests — always run, no live database required:
     * every assertion spec is well-formed (id / dimension / title / sql)
     * the committed SQL spec file is byte-for-byte what the generator emits
   These guarantee the harness itself stays correct and in sync even in a
   CI environment with no Postgres.

2. Live assertions — parametrized over every AssertionSpec, run against a
   real grocery DB. The whole class is SKIPPED when no reachable database is
   found (probe reads GROCERY_TEST_DB / VERISIM_* env or tries the local
   dev port 5499). Run it after a fresh backfill:

       pytest grocery/generator/tests/test_cross_schema_integrity.py

   or, to point at a specific database:

       GROCERY_TEST_DB=postgresql://verisim:verisim@127.0.0.1:5499/grocery \
           pytest grocery/generator/tests/test_cross_schema_integrity.py
"""
from __future__ import annotations

import importlib.util
import os
import pytest

from .cross_schema_integrity import (
    ASSERTIONS,
    AssertionSpec,
    run_assertion,
    by_dimension,
)

SQL_SPEC_PATH = os.path.join(
    os.path.dirname(__file__), "..", "sql", "check_cross_schema_integrity.sql"
)
REGEN_SCRIPT_PATH = os.path.join(
    os.path.dirname(__file__), "..", "scripts", "regen_integrity_sql.py"
)

VALID_DIMENSIONS = {"hard_fk", "semantic_type", "temporal"}

# Columns that carry a generation/event timestamp. Assertions that reference one
# of these MUST also scope to completed days (< CURRENT_DATE), because the
# supply-chain block only runs at the hour-0 midnight boundary — a partial
# backfill day (today) legitimately lacks downstream rows. Snapshot/seed tables
# (stock_levels, pricing.ad_items) have no such column and are exempt.
TIME_BOUNDED_COLS = {
    "transaction_dt",
    "event_dt",
    "received_dt",
    "recorded_at",
    "created_at",
    "scheduled_date",
}


# ---------------------------------------------------------------------------
# DB-free contract tests
# ---------------------------------------------------------------------------
def test_all_assertions_well_formed():
    seen_ids = set()
    for spec in ASSERTIONS:
        assert isinstance(spec, AssertionSpec)
        assert spec.id and spec.id not in seen_ids, f"duplicate or empty id: {spec.id!r}"
        seen_ids.add(spec.id)
        assert spec.dimension in VALID_DIMENSIONS, (
            f"{spec.id}: dimension {spec.dimension!r} not in {VALID_DIMENSIONS}"
        )
        assert spec.title.strip(), f"{spec.id}: empty title"
        sql = spec.sql.strip()
        assert sql.upper().startswith("SELECT"), f"{spec.id}: sql must be a SELECT"
        # Orphan-style assertions return child rows. They are either a NOT EXISTS
        # anti-join (hard FK checks) or a positive join + type filter (semantic
        # type checks, which are NOT FK-enforced). Both return offending rows.
        is_orphan_query = "NOT EXISTS" in sql.upper() or "WHERE" in sql.upper()
        assert is_orphan_query, (
            f"{spec.id}: sql must isolate orphan/type-mismatch rows "
            f"(NOT EXISTS anti-join or a WHERE-filtered join)"
        )
        # Completed-day tolerance must be present on time-bounded tables.
        # Snapshot/seed tables (stock_levels, pricing.ad_items) have no
        # generation timestamp and are exempt from this rule.
        references_time_col = any(col in sql.lower() for col in TIME_BOUNDED_COLS)
        if references_time_col:
            assert "CURRENT_DATE" in sql.upper(), (
                f"{spec.id}: missing completed-day (< CURRENT_DATE) tolerance filter"
            )


def test_dimension_counts_nonzero():
    assert len(by_dimension("hard_fk")) >= 1
    assert len(by_dimension("semantic_type")) >= 1
    assert len(by_dimension("temporal")) >= 1


def test_retention_floors_are_dated_and_carry_their_reason():
    """SEMA-33 and SEMA-35 must keep their dated floor and say why it exists.

    Both floors quarantine a *closed* band: residue left by source-retention
    deletes made before the family rule (t_713d0342) and the day-grain cutoff
    (t_b3ab4bc4) landed. The date and the two card ids are part of the check,
    not commentary — the whole point of scoping rather than deleting the rows is
    that the next reader can see exactly which band is exempt and that no new
    row can join it. A later edit that widens or drops a floor has to come
    through this test, and through the note a human reads beside the query.
    """
    import datetime

    from .cross_schema_integrity import SEMA33_FLOOR, SEMA35_FLOOR

    specs = {spec.id: spec for spec in ASSERTIONS}
    expectations = {
        "SEMA-33": SEMA33_FLOOR,
        "SEMA-35": SEMA35_FLOOR,
    }
    for spec_id, floor in expectations.items():
        datetime.date.fromisoformat(floor)  # a real ISO date, not a bare string
        spec = specs[spec_id]
        assert f"DATE '{floor}'" in spec.sql, (
            f"{spec_id}: the query lost its retention floor {floor!r}. Without it "
            f"the check reads the closed residue band again (60 headers / 13 days "
            f"on dev/106, 2026-12-07) and reds the harness forever."
        )
        assert f"THIS CHECK STARTS AT {floor}" in spec.note, (
            f"{spec_id}: the note does not open with the floor it applies, so the "
            f"scope of the check cannot be read beside the query."
        )
        for rule in ("t_713d0342", "t_b3ab4bc4"):
            assert rule in spec.note, (
                f"{spec_id}: the note does not name {rule}; the floor is only "
                f"justifiable as residue of those two retention guards."
            )


def _regen_module():
    """Import the generator script by path — `scripts/` is not a package."""
    spec = importlib.util.spec_from_file_location(
        "_regen_integrity_sql", REGEN_SCRIPT_PATH
    )
    assert spec is not None and spec.loader is not None, (
        f"cannot load the SQL generator at {REGEN_SCRIPT_PATH}"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _first_difference(committed: str, expected: str):
    """(1-based line number, committed line, rendered line) of the first drift."""
    committed_lines = committed.split("\n")
    expected_lines = expected.split("\n")
    for n in range(max(len(committed_lines), len(expected_lines))):
        left = committed_lines[n] if n < len(committed_lines) else "<end of file>"
        right = expected_lines[n] if n < len(expected_lines) else "<end of file>"
        if left != right:
            return n + 1, left, right
    return None


def test_committed_sql_spec_is_exactly_what_the_generator_emits():
    """Regenerating must be a no-op — comments and blank lines included.

    The previous check only asserted that every assertion *id* appeared in the
    file, so a regeneration deleted ~200 hand-written comment lines — the prose
    a human reads during an incident — and stayed green (t_2c90619c). Drift was
    invisible in both directions, which is why the file was hand-maintained while
    its header claimed it was not. Comparing the whole text is what makes that
    header true.
    """
    if not os.path.exists(SQL_SPEC_PATH):
        pytest.skip(f"SQL spec not present at {SQL_SPEC_PATH}")
    expected = _regen_module().render()
    with open(SQL_SPEC_PATH, "r", encoding="utf-8") as fh:
        committed = fh.read()

    difference = _first_difference(committed, expected)
    if difference is not None:
        line_no, committed_line, expected_line = difference
        pytest.fail(
            f"the committed SQL spec is not what ASSERTIONS renders "
            f"(first difference at line {line_no}):\n"
            f"  committed: {committed_line!r}\n"
            f"  generated: {expected_line!r}\n"
            "Regenerate it: python3 grocery/generator/scripts/regen_integrity_sql.py"
        )


def test_the_byte_for_byte_guard_notices_a_deleted_comment_line():
    """Watch the guard fail on the drift the id-only check could not see.

    Every hand-written prose line in the file was invisible to the old sync test,
    so deleting one cost nothing. Delete one from the rendered text here and the
    comparison must report it — otherwise the test above cannot notice a
    regeneration that drops a block's reasoning.
    """
    expected = _regen_module().render()
    spec = next(s for s in ASSERTIONS if s.note.strip())
    prose_line = "-- " + spec.note.strip().split("\n")[0]
    assert prose_line in expected, (
        f"{spec.id}'s note never reaches the .sql — the reason a human runs this "
        "block would not be printed beside it"
    )
    tampered = expected.replace(prose_line + "\n", "", 1)

    difference = _first_difference(tampered, expected)
    assert difference is not None, (
        "deleting a comment line from the rendered text produced no difference — "
        "the byte-for-byte guard is blind to exactly the drift t_2c90619c is about"
    )
    assert difference[1] == tampered.split("\n")[difference[0] - 1]


# ---------------------------------------------------------------------------
# Live assertions (skipped unless a grocery DB is reachable)
# ---------------------------------------------------------------------------
def _probe_connection():
    """Return a live psycopg2 connection or None (no DB available)."""
    import psycopg2

    dsn = os.environ.get("GROCERY_TEST_DB")
    if dsn:
        try:
            return psycopg2.connect(dsn, connect_timeout=5)
        except Exception:
            return None

    # Fall back to the local dev stack / common docker ports.
    candidates = [
        ("127.0.0.1", 5499, "verisim", "verisim", "grocery"),
        ("127.0.0.1", 5432, "verisim", "verisim", "grocery"),
    ]
    for host, port, user, pw, db in candidates:
        try:
            return psycopg2.connect(
                host=host, port=port, user=user, password=pw,
                dbname=db, connect_timeout=3,
            )
        except Exception:
            continue
    return None


@pytest.fixture(scope="module")
def grocery_conn():
    conn = _probe_connection()
    if conn is None:
        pytest.skip("No reachable grocery database (set GROCERY_TEST_DB to enable)")
    yield conn
    conn.close()


# Assertions that reference a table or column a given data dir may predate.
# The inventory is declared per assertion id, so adding a check to a table that
# ships in a later image does not silently turn into a hard failure on every
# slot still running the older one — which is the state a rolling deploy is in
# by definition. A MISSING table is not an integrity failure; an assertion that
# cannot run has nothing to report, and reporting it as a failure would train
# everyone to ignore this file.
#
# An assertion whose table exists but returns orphans still fails, as it must.
TABLE_OR_COLUMN_OPTIONAL = {
    # t_2ffb43a0: the customer dimension. `models/customers.py::ensure_tables`
    # creates it on boot, but on a data dir whose schema predates the card the
    # ALTER that adds `loyalty_members.customer_id` is refused (the generator's
    # role does not own the table), so neither is present. See
    # docs/cross_schema_relationship_map.md §3a.
    "HARD-29": ("pos", "customers", None),
    # SEMA-14 was registered against `pos.customers` when the id was shared with
    # a household assertion. It is the short-ship vendor check and reads
    # `inv.short_ship_events` / `inv.products`, so the stale entry meant a data
    # dir without the customer dimension SKIPPED the one assertion that was red
    # (t_e57e4397). Register the relation the query actually reads.
    "SEMA-14": ("inv", "short_ship_events", None),
    "SEMA-15": ("pos", "loyalty_members", "customer_id"),

    # t_57b1a1ab: the vendor layer (suppliers, delivery schedules, short-ships,
    # credit memos, DSD deliveries and their items). Six new `inv` relations
    # that a data dir predating the card simply does not have, and 22 new
    # assertions that read them — so without this entry every slot running an
    # older image fails 22 integrity checks on every run, which is the same
    # mistake the customer dimension above already documents.
    #
    # `inv.suppliers` is the anchor: every other vendor table has a supplier_id
    # FK into it (HARD-30/31/33/36/39 all read it directly), so a data dir that
    # has the vendors at all has `inv.suppliers`. Registering each assertion
    # against the table it reads keeps the skip message naming the relation
    # actually absent.
    "HARD-30": ("inv", "suppliers", None),
    "HARD-31": ("inv", "supplier_delivery_schedules", None),
    "HARD-32": ("inv", "short_ship_events", None),
    "HARD-33": ("inv", "short_ship_events", None),
    "HARD-34": ("inv", "short_ship_events", None),
    "HARD-35": ("inv", "short_ship_events", None),
    "HARD-36": ("inv", "supplier_credit_memos", None),
    "HARD-37": ("inv", "dsd_deliveries", None),
    "HARD-38": ("inv", "dsd_delivery_items", None),
    "HARD-39": ("inv", "dsd_deliveries", None),
    "SEMA-16": ("inv", "short_ship_events", None),
    "SEMA-17": ("inv", "supplier_credit_memos", None),
    "SEMA-18": ("inv", "supplier_credit_memos", None),
    "SEMA-19": ("inv", "supplier_credit_memos", None),
    "SEMA-20": ("inv", "supplier_credit_memos", None),
    "SEMA-21": ("inv", "supplier_credit_memos", None),
    "SEMA-22": ("inv", "short_ship_events", None),
    "SEMA-23": ("inv", "short_ship_events", None),
    "SEMA-24": ("inv", "dsd_deliveries", None),
    "SEMA-25": ("inv", "dsd_deliveries", None),
    "SEMA-26": ("inv", "dsd_deliveries", None),
    # SEMA-27 reads inv.suppliers for the denormalised supplier_name on
    # inv.products — the vendor is what it compares against.
    "SEMA-27": ("inv", "suppliers", None),
    # SEMA-28 reads inv.short_ship_events (parents vs detected_source).
    "SEMA-28": ("inv", "short_ship_events", None),
    # SEMA-29 reads inv.dsd_deliveries for the window it records against
    # inv.supplier_delivery_schedules' promised window.
    "SEMA-29": ("inv", "dsd_deliveries", None),
    # SEMA-30 reads inv.suppliers to decide which channel owns a SKU — a data
    # dir predating the vendor layer has no vendor rows to check against.
    "SEMA-30": ("inv", "suppliers", None),

    # t_09e8b318: the two LINE-grain parent columns. The relation always exists
    # on grocery, but a data dir bootstrapped before the card and never booted on
    # an image carrying `007_stockout_line_grain.sql` has no such column — and
    # these assertions read it in the projection, so without this entry an old
    # volume fails two checks with a hard `UndefinedColumn` on every run instead
    # of skipping. The column, not the table, is the probe: the table is there,
    # which is exactly why the plain test would error rather than pass.
    "HARD-25b": ("inv", "stockout_events", "pos_transaction_item_id"),
    "HARD-26b": ("inv", "stockout_events", "online_order_item_id"),
    # The line-grain contract itself; same column probe, same reason.
    "SEMA-12b": ("inv", "stockout_events", "pos_transaction_item_id"),
}

_OPTIONAL_ASSERTION_IDS = frozenset(TABLE_OR_COLUMN_OPTIONAL)


@pytest.mark.parametrize(
    "spec",
    # Assertions whose table this data dir may predate are run by
    # `test_optional_table_assertion` below, which skips when the table is
    # genuinely absent instead of erroring. Running them here as well would
    # defeat that.
    [a for a in ASSERTIONS if a.id not in _OPTIONAL_ASSERTION_IDS],
    ids=[a.id for a in ASSERTIONS if a.id not in _OPTIONAL_ASSERTION_IDS],
)
def test_cross_schema_assertion(grocery_conn, spec):
    orphans = run_assertion(grocery_conn, spec)
    assert not orphans, (
        f"{spec.id} [{spec.dimension}] {spec.title}: "
        f"{len(orphans)} orphan row(s) found — first: {orphans[0]}"
    )


@pytest.mark.parametrize(
    "spec",
    [a for a in ASSERTIONS if a.id in _OPTIONAL_ASSERTION_IDS],
    ids=[a.id for a in ASSERTIONS if a.id in _OPTIONAL_ASSERTION_IDS],
)
def test_optional_table_assertion(grocery_conn, spec):
    """An assertion on a table this data dir may not have yet.

    Skips when the table or column is genuinely absent, and otherwise asserts
    exactly as `test_cross_schema_assertion` does — so a data dir that *does*
    have the dimension is held to it.
    """
    import psycopg2

    schema, table, column = TABLE_OR_COLUMN_OPTIONAL[spec.id]
    try:
        with grocery_conn.cursor() as cur:
            cur.execute("""
                SELECT COUNT(*) FROM information_schema.tables
                WHERE table_schema = %s AND table_name = %s
            """, (schema, table))
            if not cur.fetchone()[0]:
                pytest.skip(f"{schema}.{table} is absent on this data dir "
                            f"({spec.id} cannot run yet)")
            if column:
                cur.execute("""
                    SELECT COUNT(*) FROM information_schema.columns
                    WHERE table_schema = %s AND table_name = %s
                      AND column_name = %s
                """, (schema, table, column))
                if not cur.fetchone()[0]:
                    pytest.skip(f"{schema}.{table}.{column} is absent on this "
                                f"data dir ({spec.id} cannot run yet)")
    except psycopg2.Error:
        grocery_conn.rollback()
        pytest.skip(f"catalog probe failed for {spec.id}")

    orphans = run_assertion(grocery_conn, spec)
    assert not orphans, (
        f"{spec.id} [{spec.dimension}] {spec.title}: "
        f"{len(orphans)} orphan row(s) found — first: {orphans[0]}"
    )


def test_optional_assertion_inventory_is_consistent():
    """Every id in TABLE_OR_COLUMN_OPTIONAL must be a real assertion.

    Otherwise a typo would silently create a permanently-skipped test that
    looks like coverage and is not.
    """
    ids = {a.id for a in ASSERTIONS}
    unknown = set(TABLE_OR_COLUMN_OPTIONAL) - ids
    assert not unknown, (
        f"TABLE_OR_COLUMN_OPTIONAL names ids that do not exist: {unknown}. "
        "A stale id here means a check that silently never runs."
    )
