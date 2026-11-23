"""
The line-grain stockout contract — schema, boot migration, and the writer
(t_09e8b318).

`inv.stockout_events` carried ONE parent column per channel, set at BASKET
grain, while `fulfilled_quantity` — the quantity that decides whether a line
survives — is at LINE grain. One row therefore answered two different
questions, and the combination data-lab's `assert_stockout_events_parent_
matches_sale_line` asserted could not occur in the source at all. Measured on
CT107: 83,280 of 84,665 parented POS stockouts were `fulfilled_quantity = 0`
on a basket holding 1-14 other lines, and 22,233 of 22,844 online rows had the
same shape. The data was consistent; the table could not SAY so.

Three shapes are true at once, and the table has to carry all three:

    basket + line parent -> the LINE was rung up short   (partial line)
    basket only          -> the shopper bought the rest   (partial basket)
    neither              -> nothing was rung up at all    (walk-away)

`test_stockout_lost_sales.py` §9 pins the writer (which row shape
`flush_sales` produces, for both channels, with no database). This module pins
the two halves a pure test cannot reach:

1. the DDL — `schema.sql` declares the columns, the three CHECKs and the two
   partial indexes, and `models/inventory.py`'s INSERT names exactly the
   insertable columns of the table it targets (a widened row that no longer
   matches its template is the t_959cd040 defect class);
2. the BOOT MIGRATION — `standalone/migrations/007_stockout_line_grain.sql`
   converges a table in the shape every pre-card data dir has, is a no-op on a
   volume the image just bootstrapped, and is idempotent, because
   `entrypoint.sh` runs it on every boot of every volume.

Why a migration and not only a `schema.sql` change: `schema.sql` is applied
only when `$PG_DATA/PG_VERSION` is absent, and `schema_reconcile` is refused for
most relations on the standalone image (they are owned by `postgres`, the
generator connects as `$POSTGRES_USER`). A slot re-pinned onto a fixed image
would otherwise keep its old columns until a wipe and a reseed.
"""
import os
import re
import uuid

import pytest

from grocery.generator.models import inventory

from .test_supplier_schema import (
    GENERATOR_SCHEMAS,
    _prefixed,
    _probe_connection,
    inv,
    sandbox_conn,
    scoped,
)

HERE = os.path.dirname(os.path.abspath(__file__))
SCHEMA_PATH = os.path.join(HERE, "..", "schema.sql")
MIGRATION_PATH = os.path.join(
    HERE, "..", "..", "standalone", "migrations", "007_stockout_line_grain.sql")
API_PATH = os.path.join(HERE, "..", "..", "..", "base", "api", "main.py")

#: The two LINE-grain parents. Both nullable, both with an FK into the channel's
#: own line table — see `schema.sql`.
LINE_COLUMNS = ("pos_transaction_item_id", "online_order_item_id")

#: The three CHECKs the card's contract depends on. `stockout_single_line_parent`
#: is the one data-lab names in ITS models, so the name is part of the contract
#: and must not be "tidied" away.
LINE_CONSTRAINTS = (
    "stockout_single_line_parent",
    "stockout_line_parent_matches_basket",
    "stockout_online_line_parent_matches_basket",
)

#: The partial indexes the line join uses.
LINE_INDEXES = ("idx_stockout_pos_item", "idx_stockout_online_item")


def _read(path):
    with open(path, encoding="utf-8") as fh:
        return fh.read()


def _table_body(source):
    """The declaration body of `CREATE TABLE inv.stockout_events (...)`."""
    match = re.search(r"CREATE TABLE inv\.stockout_events \((.*?)\n\);",
                      source, re.S)
    assert match, "inv.stockout_events not found in schema.sql"
    return match.group(1)


# ---------------------------------------------------------------------------
# 1. The DDL declares the contract (no database)
# ---------------------------------------------------------------------------

def test_schema_declares_both_line_parent_columns():
    """Nullable, with an FK into the line table of their own channel.

    Nullable is the whole point: a dropped line has no transaction_items row to
    name, so NOT NULL here would make the partial-basket shape unwritable — the
    same defect the column exists to represent.
    """
    body = _table_body(_read(SCHEMA_PATH))
    declared = dict(re.findall(r"^\s{4}([a-z_]+)\s+UUID\s+(.*)$", body, re.M))
    for column in LINE_COLUMNS:
        assert column in declared, f"schema.sql does not declare {column}"
        assert "NOT NULL" not in declared[column], (
            f"{column} must be nullable — a dropped line has no row to name")
    assert "REFERENCES pos.transaction_items(item_id)" in declared[
        "pos_transaction_item_id"]
    assert "REFERENCES online.order_items(item_id)" in declared[
        "online_order_item_id"]


def test_schema_declares_the_line_grain_constraints():
    body = _table_body(_read(SCHEMA_PATH))
    for name in LINE_CONSTRAINTS:
        assert re.search(rf"CONSTRAINT {name} CHECK", body), (
            f"schema.sql does not declare {name}")


def test_schema_declares_the_line_grain_indexes():
    """Both partial: a partial basket's line parent is NULL, and that is the
    majority of rows, so a full index would be mostly dead weight."""
    source = _read(SCHEMA_PATH)
    for name, column in zip(LINE_INDEXES, LINE_COLUMNS):
        pattern = (rf"CREATE INDEX {name}\s+ON inv\.stockout_events \({column}\)"
                   rf"\s+WHERE {column}\s+IS\s+NOT\s+NULL;")
        assert re.search(pattern, source), (
            f"schema.sql does not declare {name} as a partial index on {column}")


# ---------------------------------------------------------------------------
# 2. The migration is the same change in a second place (no database)
# ---------------------------------------------------------------------------
# `schema.sql` and the migration are ONE change written twice: the first reaches
# a fresh data dir, the second reaches every existing one. A constraint added to
# only one of them is a slot that boots green and then behaves differently from a
# freshly seeded one — the failure shape t_66647bbd was filed for. This is the
# half of the pair a text comparison CAN pin (the SQL behaviour is pinned live
# below, the way `test_supplier_schema.py` §9/§10 pins 001).

def test_the_migration_declares_every_object_schema_sql_does():
    migration = _read(MIGRATION_PATH)
    for column in LINE_COLUMNS:
        assert f"ADD COLUMN IF NOT EXISTS {column} UUID" in migration, (
            f"the migration does not add {column}")
    for name in LINE_CONSTRAINTS:
        assert f"conname = '{name}'" in migration, (
            f"the migration does not guard/add {name}")
    for name in LINE_INDEXES:
        assert f"CREATE INDEX IF NOT EXISTS {name}" in migration, (
            f"the migration does not create {name}")


def test_the_migration_is_guarded_so_a_fresh_bootstrap_can_rerun_it():
    """`entrypoint.sh` applies every migration on EVERY boot, including the one
    right after `schema.sql` created all of this. `ADD COLUMN IF NOT EXISTS` plus
    a `pg_constraint` guard is what makes that a no-op instead of a crash-loop.
    """
    migration = _read(MIGRATION_PATH)
    for column in LINE_COLUMNS:
        assert f"ADD COLUMN IF NOT EXISTS {column} UUID" in migration
    assert len(re.findall(r"IF NOT EXISTS \(SELECT 1 FROM pg_constraint",
                          migration)) == len(LINE_CONSTRAINTS), (
        "every ADD CONSTRAINT must be guarded on pg_constraint — an unguarded "
        "one fails the boot on every volume that already has it")
    # A bare ADD CONSTRAINT would fail the boot on a volume that already has the
    # constraint; that is the crash-loop this guard exists to prevent. The
    # guarded ones are indented inside a `DO $$ … $$;` block, so an `ADD
    # CONSTRAINT` at column 0 is exactly the unguarded shape.
    assert not re.search(
        r"^ALTER TABLE inv\.stockout_events[^\n]*\nADD CONSTRAINT", migration,
        re.M), (
        "an unguarded ADD CONSTRAINT fails the boot on a volume that already "
        "has it")
    assert len(re.findall(r"^\s+ADD CONSTRAINT\s+\w+ CHECK", migration,
                          re.M)) == len(LINE_CONSTRAINTS)


# ---------------------------------------------------------------------------
# 3. The generator's INSERT matches the table it targets (no database)
# ---------------------------------------------------------------------------

def test_the_stockout_insert_names_exactly_the_table_s_columns():
    """The t_959cd040 class, one level up: a row whose width and whose column
    list disagree stays dark until the first stockout of a seed.

    Compares the INSERT's column list against the real `schema.sql` body, and
    against the template's slot count, because the two literals are edited
    together or not at all.
    """
    body = _table_body(_read(SCHEMA_PATH))
    declared = set(re.findall(r"^\s{4}([a-z_]+)\s", body, re.M))
    declared -= {"CONSTRAINT"}

    insert = re.search(
        r"INSERT INTO inv\.stockout_events\s*\((.*?)\)\s*VALUES", _read(
            inventory.__file__), re.S)
    assert insert, "the generator's stockout INSERT not found"
    written = [c.strip() for c in insert.group(1).replace("\n", " ").split(",")]

    unknown = [c for c in written if c not in declared]
    assert not unknown, (
        f"the generator writes {unknown}, which inv.stockout_events does not "
        f"declare")
    assert LINE_COLUMNS[0] in written and LINE_COLUMNS[1] in written, (
        "the stockout INSERT does not write the two line-grain parents")
    assert len(written) == inventory.STOCKOUT_COLUMN_COUNT, (
        f"the INSERT names {len(written)} columns but STOCKOUT_COLUMN_COUNT is "
        f"{inventory.STOCKOUT_COLUMN_COUNT}")
    assert inventory.STOCKOUT_ROW_TEMPLATE.count("%s") == len(written), (
        "the row template and the column list disagree")


def _insert_columns(module, table):
    insert = re.search(
        rf"INSERT INTO {table}\s*\((.*?)\)\s*VALUES", _read(module.__file__), re.S)
    assert insert, f"the generator's INSERT into {table} not found"
    return [c.strip() for c in insert.group(1).replace("\n", " ").split(",")]


def test_the_channel_line_inserts_mint_and_write_the_primary_key():
    """Both channels must WRITE the line id they minted before the resolve step.

    Without this the id is generated, carried through the journal and never
    stored — so `inv.stockout_events` would name a transaction_items row that
    does not exist, and the FK would reject every fulfilled stockout at the
    first seed instead of at review time.
    """
    from grocery.generator.models import online, pos

    for module, table, slots in (
        (pos, "pos.transaction_items", 9),
        (online, "online.order_items", 6),
    ):
        columns = _insert_columns(module, table)
        assert "item_id" in columns, (
            f"{module.__name__} does not write {table}.item_id")
        template = re.search(
            rf"INSERT INTO {table}.*?template=\"([^\"]+)\"",
            _read(module.__file__), re.S)
        assert template, f"no row template found for {table}"
        assert template.group(1).count("%s") == slots == len(columns), (
            f"{table}: template slots / column list disagree with {slots}")


# ---------------------------------------------------------------------------
# 4. The API names the line columns only where the data dir has them
# ---------------------------------------------------------------------------
# `/{industry}/inventory/stockout-events` runs ONE SQL string for every
# industry, and the two line columns arrive on an existing volume through the
# boot migration — so a data dir that has never booted an image carrying 007
# holds no such column, and an unconditional projection is a parse-time `42703`
# (HTTP 500) for every page of the lost-sales feed (the t_04e1e8be class).
#
# This is a SOURCE check, not an import: the blocking CI test job installs
# pytest/psycopg2/faker/pyyaml and has no fastapi, so `import main` would fail
# there while passing on a dev box (exactly what test_scenario_api_parity.py
# documents). What it can prove is the rule that keeps the runtime honest — the
# route probes `_has_column` for the column and builds the projection from the
# probe, rather than naming the column in the SQL string.
def test_the_stockout_route_names_the_line_columns_only_behind_a_probe():
    source = _read(API_PATH)
    route = re.search(
        r"def inventory_stockout_events\(.*?(?=\n@app\.|\n# -{10,}|\Z)",
        source, re.S)
    assert route, "the stockout route was not found in base/api/main.py"
    body = route.group(0)

    assert '_has_column(industry, "inv", "stockout_events", ' \
           '"pos_transaction_item_id")' in body, (
        "the route does not probe for the line-grain columns, so a data dir "
        "that has not run migration 007 answers 500 on every page")

    # The projection must come from the probe, not from the literal column names:
    # a literal `se.pos_transaction_item_id` in the SQL string is the 500 this
    # guard exists to prevent, guarded or not.
    projection = re.search(r"SELECT se\.stockout_id.*?FROM inv\.stockout_events",
                           body, re.S)
    assert projection, "the stockout projection was not found"
    sql = projection.group(0)
    assert "{line_parents}" in sql, (
        "the projection does not interpolate the probed column list")
    for column in LINE_COLUMNS:
        assert f"se.{column}" not in sql, (
            f"{column} is named in the projection instead of coming from the "
            f"probe")


# ---------------------------------------------------------------------------
# 5. The migration converges a legacy data dir (live database)
# ---------------------------------------------------------------------------
# The sandbox applies `schema.sql` under renamed schemas — the pattern
# `test_supplier_schema.py` established, and the reason a test never touches a
# real slot. The LEGACY table is built as a clone of the new one in its own
# schema and then has the two columns dropped, which is exactly the shape every
# data dir bootstrapped before this card has (the CHECKs and partial indexes go
# with the columns; LIKE never copies a foreign key).
LEGACY_SCHEMA = "stkold"
FUNCTIONAL_SCHEMA = "stkfn"


def _probe():
    conn = _probe_connection()
    if conn is None:
        pytest.skip("No reachable grocery database (set GROCERY_TEST_DB)")
    return conn


@pytest.fixture(scope="module")
def sandbox():
    """`schema.sql` under renamed schemas; yields the prefix; always drops it."""
    conn = _probe()
    prefix = "stkcheck%s_" % uuid.uuid4().hex[:8]
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(_prefixed(_read(SCHEMA_PATH), prefix))
            for extra in (LEGACY_SCHEMA, FUNCTIONAL_SCHEMA):
                # Two side schemas: the legacy clone lives in its own, because an
                # index name is unique per SCHEMA — cloning into `<prefix>inv`
                # would collide with `idx_stockout_pos_item` on the real table.
                cur.execute(f'CREATE SCHEMA "{prefix}{extra}"')
    except Exception as exc:
        conn.close()
        pytest.fail(f"schema.sql did not apply under {prefix}: {exc}")
    conn.autocommit = False
    try:
        yield prefix
    finally:
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                for schema in GENERATOR_SCHEMAS + (LEGACY_SCHEMA, FUNCTIONAL_SCHEMA):
                    cur.execute(f'DROP SCHEMA IF EXISTS "{prefix}{schema}" CASCADE')
        except Exception:
            pass
        conn.close()


def _migration_sql(sandbox, schema):
    """The real migration file, pointed at `<sandbox><schema>.stockout_events`.

    Everything else it references — `pos.transaction_items`,
    `online.order_items` — is rewritten to the sandbox the same uniform way
    `schema.sql` was, so the FKs land on the sandboxed line tables.
    """
    return scoped(_read(MIGRATION_PATH), sandbox).replace(
        f"{sandbox}inv.stockout_events", f"{sandbox}{schema}.stockout_events")


def _legacy_clone(sandbox):
    """The pre-card shape: the new table, minus the two line columns."""
    conn = sandbox_conn(sandbox)
    table = f"{sandbox}{LEGACY_SCHEMA}.stockout_events"
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
            cur.execute(f"CREATE TABLE {table} (LIKE {sandbox}inv.stockout_events "
                        f"INCLUDING ALL)")
            for column in LINE_COLUMNS:
                cur.execute(f"ALTER TABLE {table} DROP COLUMN {column}")
        conn.commit()
        return table
    finally:
        conn.close()


def _line_columns(conn, schema):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = 'stockout_events' "
            "  AND column_name = ANY(%s)",
            (f"{schema}", list(LINE_COLUMNS)))
        return {row[0] for row in cur.fetchall()}


def _constraints(conn, schema):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT conname, convalidated FROM pg_constraint "
            "WHERE conrelid = %s::regclass", (f"{schema}.stockout_events",))
        return dict(cur.fetchall())


def _indexes(conn, schema):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT indexname FROM pg_indexes "
            "WHERE schemaname = %s AND tablename = 'stockout_events'", (schema,))
        return {row[0] for row in cur.fetchall()}


def test_the_migration_converges_a_legacy_stockout_table(sandbox):
    """The measured path: an existing data dir, one boot, the new shape.

    Asserts what the migration OWNS — both columns, three VALIDATED constraints
    (not `NOT VALID`: the new columns are NULL on every pre-card row, so every
    CHECK here is satisfied by the existing data and nothing is left
    retroactively unchecked), the two partial indexes, and the two FKs the line
    parents need. Without the FKs a stockout could name a line that never
    existed, which is the dangling parent the whole contract is about.
    """
    conn = sandbox_conn(sandbox)
    schema = f"{sandbox}{LEGACY_SCHEMA}"
    try:
        _legacy_clone(sandbox)
        assert _line_columns(conn, schema) == set(), (
            "the fixture is meant to be the OLD shape — no line columns — "
            "otherwise this test proves nothing")
        assert not (set(LINE_CONSTRAINTS) & set(_constraints(conn, schema)))

        ok, detail = _execute_ok(conn, _migration_sql(sandbox, LEGACY_SCHEMA))
        assert ok, f"the migration failed on a legacy data dir: {detail}"

        assert _line_columns(conn, schema) == set(LINE_COLUMNS)
        constraints = _constraints(conn, schema)
        for name in LINE_CONSTRAINTS:
            assert constraints.get(name) is True, (
                f"{name} must exist and be VALIDATED after the migration; "
                f"got {constraints.get(name)!r}")

        indexes = _indexes(conn, schema)
        assert set(LINE_INDEXES) <= indexes, (
            f"the migration did not create {set(LINE_INDEXES) - indexes}")

        # The FKs, by the name Postgres gives an inline REFERENCES column.
        assert {"stockout_events_pos_transaction_item_id_fkey",
                "stockout_events_online_order_item_id_fkey"} <= set(constraints), (
            "the line parents were added without their foreign keys — the row "
            "could name a line that does not exist")
    finally:
        conn.close()


def _execute_ok(conn, sql):
    """Run a multi-statement file the way psycopg2 would; report the error."""
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
        return True, ""
    except Exception as exc:
        conn.rollback()
        return False, str(exc).strip().splitlines()[0][:160]


def test_the_migration_is_idempotent(sandbox):
    """Every boot re-applies it. A second run over the converged table must be a
    no-op — a duplicate constraint error here is a container crash-loop."""
    conn = sandbox_conn(sandbox)
    schema = f"{sandbox}{LEGACY_SCHEMA}"
    try:
        _legacy_clone(sandbox)
        ok, detail = _execute_ok(conn, _migration_sql(sandbox, LEGACY_SCHEMA))
        assert ok, detail
        first = _constraints(conn, schema)

        ok, detail = _execute_ok(conn, _migration_sql(sandbox, LEGACY_SCHEMA))
        assert ok, f"a second run failed: {detail}"
        assert _constraints(conn, schema) == first, (
            "a second run changed the constraint set")
    finally:
        conn.close()


def test_the_migration_is_a_noop_on_a_fresh_bootstrap(sandbox):
    """The FIRST-run path: `entrypoint.sh` applies `schema.sql` and then every
    migration, on the same volume, in that order. Every statement must therefore
    be a no-op against the table `schema.sql` just created.
    """
    conn = sandbox_conn(sandbox)
    schema = f"{sandbox}inv"
    try:
        before = _constraints(conn, schema)
        ok, detail = _execute_ok(conn, _migration_sql(sandbox, "inv"))
        assert ok, f"the migration failed on a fresh bootstrap: {detail}"
        assert _constraints(conn, schema) == before, (
            "the migration added or replaced a constraint on a fresh bootstrap")
        assert set(LINE_INDEXES) <= _indexes(conn, schema)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 5. The constraints refuse the shapes the contract calls impossible
# ---------------------------------------------------------------------------
# The three CHECKs are what makes the contract enforceable at write time rather
# than only at test time. They are exercised on a converged legacy clone whose
# two line FKs are dropped first: a CHECK cannot join, so the cross-table half is
# HARD-25b/HARD-26b's job (`test_cross_schema_integrity.py`), and faking parent
# rows here would only test the FK. The FKs' existence is asserted above.
ROW_SQL = """
    INSERT INTO inv.stockout_events
        (product_id, location_id, channel, pos_transaction_id,
         online_order_id, pos_transaction_item_id, online_order_item_id,
         requested_quantity, fulfilled_quantity, lost_quantity, unit_price,
         lost_value, event_dt)
    VALUES (%(product)s::uuid, %(store)s::uuid, %(channel)s,
            %(pos_txn)s, %(online_order)s, %(pos_item)s, %(online_item)s,
            %(requested)s, %(fulfilled)s, %(lost)s, 4.00, %(lost_value)s,
            NOW())
"""

BASE = {
    "product": "aaaaaaaa-0000-0000-0000-000000000001",
    "store": "cccccccc-0000-0000-0000-000000000003",
    "channel": "pos",
    "pos_txn": None,
    "online_order": None,
    "pos_item": None,
    "online_item": None,
    "requested": 5,
    "fulfilled": 2,
    "lost": 3,
    "lost_value": 12.00,
}

POS_TXN = "11111111-0000-0000-0000-000000000001"
POS_ITEM = "22222222-0000-0000-0000-000000000002"
ONLINE_ORDER = "33333333-0000-0000-0000-000000000003"
ONLINE_ITEM = "44444444-0000-0000-0000-000000000004"


@pytest.fixture()
def func_table(sandbox):
    """A converged legacy clone, with its two line FKs dropped.

    A private schema of its own, so the rows a test leaves behind (accepted
    inserts are committed) cannot be seen by another test.
    """
    conn = sandbox_conn(sandbox)
    schema = f"{sandbox}{FUNCTIONAL_SCHEMA}"
    table = f"{schema}.stockout_events"
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
            cur.execute(f"CREATE TABLE {table} (LIKE {sandbox}inv.stockout_events "
                        f"INCLUDING ALL)")
            for column in LINE_COLUMNS:
                cur.execute(f"ALTER TABLE {table} DROP COLUMN {column}")
        conn.commit()
        ok, detail = _execute_ok(conn, _migration_sql(sandbox, FUNCTIONAL_SCHEMA))
        assert ok, f"the migration failed on the functional clone: {detail}"
        with conn.cursor() as cur:
            for column in LINE_COLUMNS:
                cur.execute(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS "
                            f"stockout_events_{column}_fkey")
        conn.commit()
        yield conn, table
    finally:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
        conn.commit()
        conn.close()


def _insert(conn, table, statement=ROW_SQL, **overrides):
    params = dict(BASE, **overrides)
    sql = statement.replace("inv.stockout_events", table)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
        conn.commit()
        return True, ""
    except Exception as exc:
        conn.rollback()
        return False, str(exc).strip().splitlines()[0][:120]


@pytest.mark.parametrize("label,overrides", [
    # A partial LINE: rung up at 2 of the 5 asked for, so the line exists.
    ("partial line", {"pos_txn": POS_TXN, "pos_item": POS_ITEM}),
    # A partial BASKET: the shopper bought the rest, this product was short.
    ("partial basket", {"pos_txn": POS_TXN}),
    # A true walk-away: nothing was rung up at all.
    ("walk-away", {}),
    # The online channel's partial LINE, on its own pair of columns.
    ("online partial line", {"channel": "online", "online_order": ONLINE_ORDER,
                             "online_item": ONLINE_ITEM}),
    ("online partial basket", {"channel": "online",
                               "online_order": ONLINE_ORDER}),
])
def test_the_three_true_shapes_are_accepted(func_table, label, overrides):
    conn, table = func_table
    ok, detail = _insert(conn, table, **overrides)
    assert ok, f"the {label} shape was rejected: {detail}"


@pytest.mark.parametrize("label,overrides,constraint", [
    # Both line parents name two different sales' lines on one loss.
    ("both line parents",
     {"pos_txn": POS_TXN, "pos_item": POS_ITEM,
      "online_order": ONLINE_ORDER, "online_item": ONLINE_ITEM},
     "stockout_single_line_parent"),
    # A POS line parent with no basket: it names a rung-up line whose sale the
    # row does not identify.
    ("pos line without its basket",
     {"pos_item": POS_ITEM}, "stockout_line_parent_matches_basket"),
    # The online mirror — the larger population of the two on CT107, so a
    # POS-only guard would leave it unconstrained.
    ("online line without its order",
     {"channel": "online", "online_item": ONLINE_ITEM},
     "stockout_online_line_parent_matches_basket"),
])
def test_an_impossible_shape_is_rejected_by_name(func_table, label, overrides,
                                                constraint):
    """By NAME: an unnamed CHECK failing would be a different bug wearing this
    test's clothes."""
    conn, table = func_table
    ok, detail = _insert(conn, table, **overrides)
    assert not ok, f"the {label} shape was accepted"
    assert constraint in detail, (
        f"{label} was rejected by something other than {constraint}: {detail}")
