"""`_clear_date_range` must clear the whole FK closure, children first.

Why this file exists (t_ddd474f6): the forced-regeneration path
(`POST /{industry}/generator/start {"force": true}`) deletes a window's
generated rows, and it was written before the vendor layer existed. When
`inv.short_ship_events` arrived with a foreign key into `fulfillment.items`
(and `inv.supplier_credit_memos` into it, and `inv.stockout_events` into
`pos.transactions`/`online.orders`), nobody added the new children to the
clear. The result was not a quiet dangle: on any current data dir the delete
of the parent raises `ForeignKeyViolation`, the whole clear rolls back, and the
endpoint answers HTTP 500 — a forced backfill could not run at all.

t_b59a6a6a is the second way in: the load window named an INGEST clock.
`transport.loads.created_at` is the DDL's `DEFAULT NOW()` — the wall clock of
whatever backfill inserted the row — so a backfilled load was never inside its
own business window, its `transport.load_items` survived, and deleting
`fulfillment.orders` (whose `created_at` its writer DOES set) raised
`load_items_fulfillment_id_fkey`. The FK audit below cannot see that class: the
order is right and the closure is right; the WINDOW is wrong. So the audit now
reads the window columns too.

This test reads the two artefacts and checks them against each other:
  * `grocery/generator/schema.sql` — the FK graph and the `DEFAULT NOW()` clocks;
  * `base/api/main.py::_clear_date_range` — the order of its deletes and the
    column each window names.

It needs no database and no container: it is an audit of the statement list.
The live behaviour (which rows go, which survive across the window boundary) is
covered by the probe recorded on the card.

If you add a relation to the clear, add it AFTER its children. If you add an FK
into a relation the clear deletes, add that child to the clear too. If you add
a window, name the instant the row is ABOUT, never the instant it was inserted.
"""
import ast
import re
import tempfile
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[3]
SCHEMA = REPO / "grocery" / "generator" / "schema.sql"
MAIN = REPO / "base" / "api" / "main.py"

# Edges whose dependent rows can carry a timestamp OUTSIDE the window while
# naming a parent INSIDE it (a load created 23:00 delivers next morning; a
# return can refund a sale weeks later). For these, a date-only delete is not
# enough — the statement has to join the parent's own window. Each value is a
# fragment that must appear in that relation's DELETE.
CROSS_WINDOW_JOINS = {
    "inv.supplier_credit_memos": "short_ship_id IN (",
    "inv.short_ship_events": "fulfillment_item_id IN (",
    "inv.receipt_items": "load_id IN (",
    "inv.receipts": "load_id IN (",
    "pos.return_items": "transaction_id IN (",
    "pos.returns": "transaction_id IN (",
    "inv.stockout_events": "pos_transaction_id IN (",
    # t_b59a6a6a: a load can sit outside the window while carrying an in-window
    # fulfillment (a truck that left at 00:05 with an order approved at 23:50
    # the day before). Its lines have to go with that fulfillment, not only
    # with their own load.
    "transport.load_items": "fulfillment_id IN (",
}

# The clock each cleared relation's window must name (rule 3, t_b59a6a6a): the
# instant the row is ABOUT. `transport.loads` and `ordering.store_orders` were
# both keyed on `created_at`, which their writers never set — so a backfilled
# row was never inside its own window and the clear left it behind.
WINDOW_CLOCKS = {
    "inv.stockout_events": "event_dt",
    "inv.sku_demand_daily": "demand_date",
    "online.orders": "placed_dt",
    "pos.returns": "return_dt",
    "pos.transactions": "transaction_dt",
    "timeclock.events": "event_dt",
    "inv.receipts": "received_dt",
    "inv.shrinkage_events": "recorded_at",
    "inv.dsd_deliveries": "delivery_date",
    "transport.loads": "departed_at",
    "fulfillment.orders": "created_at",
    "ordering.store_orders": "order_dt",
    "hr.schedules": "scheduled_date",
    "control.generation_stats": "simulation_dt",
}

# Relations the clear deletes purely by REFERENCE to a parent's window — they
# carry no clock of their own, so there is no window column to decide. Rule 2
# of the docstring is what puts them here.
REFERENCE_ONLY = {
    "online.order_events",
    "online.order_items",
    "pos.return_items",
    "pos.transaction_items",
    "pos.loyalty_point_transactions",
    "inv.receipt_items",
    "inv.short_ship_events",
    "inv.supplier_credit_memos",
    "inv.dsd_delivery_items",
    "fulfillment.items",
    "ordering.store_order_items",
    "transport.load_items",
}

# Columns whose DDL default is NOW() but whose WRITER sets them, so the column
# is a business instant anyway. Every entry is a decision: the window may name
# it, and the writer check below proves the generator really passes it (rather
# than the row taking the insert clock). Keep this list short — a `created_at`
# that no writer sets is the t_b59a6a6a defect.
WRITER_SET_NOW_DEFAULTS = {
    ("fulfillment.orders", "created_at"):
        "the writer passes `approved_dt`, the instant the DC approved the order",
    ("ordering.store_orders", "order_dt"):
        "the writer passes the instant the store raised the order",
    ("inv.shrinkage_events", "recorded_at"):
        "the writer passes the sim instant of the pass that wrote the write-off",
}

TABLE_RE = re.compile(r"CREATE TABLE (\w+\.\w+)\s*\((.*?)\n\);", re.S)
REF_RE = re.compile(r"REFERENCES\s+(\w+\.\w+)\s*\(")
# `... departed_at BETWEEN %(s)s AND %(e)s` / `demand_date BETWEEN %(sd)s ...`
WINDOW_RE = re.compile(r"(\w+)\s+BETWEEN\s+%\(")
NOW_DEFAULT_RE = re.compile(r"\bDEFAULT\s+NOW\(\)", re.I)


def _fk_graph() -> dict:
    """{parent relation: {child relations}} from schema.sql's REFERENCES."""
    sql = SCHEMA.read_text(encoding="utf-8")
    graph: dict = {}
    for table, body in TABLE_RE.findall(sql):
        for parent in REF_RE.findall(body):
            graph.setdefault(parent, set()).add(table)
    return graph


def _now_default_columns() -> set:
    """{(relation, column)} for every column whose DDL default is NOW().

    That clock is the INSERT clock. A column defaulted this way is only usable
    as a window when its writer overrides it, which the allowlist asserts.
    """
    sql = SCHEMA.read_text(encoding="utf-8")
    out = set()
    for table, body in TABLE_RE.findall(sql):
        for line in body.splitlines():
            if not NOW_DEFAULT_RE.search(line):
                continue
            match = re.match(r"\s*(\w+)\s", line)
            if match:
                out.add((table, match.group(1)))
    return out


def _insert_columns(relation: str) -> set:
    """Columns some generator INSERT names for `relation`."""
    sources = list((REPO / "grocery" / "generator" / "models").glob("*.py"))
    sources.append(REPO / "grocery" / "generator" / "main.py")
    pattern = re.compile(r"INSERT INTO\s+" + re.escape(relation) + r"\s*\(([^)]*)\)", re.S)
    columns = set()
    for path in sources:
        for block in pattern.findall(path.read_text(encoding="utf-8")):
            columns.update(part.strip() for part in block.split(",") if part.strip())
    return columns


def _clear_statements(main_path: Path = MAIN) -> list:
    """[(relation, [relations the SQL also names], full SQL text)] in order."""
    tree = ast.parse(main_path.read_text(encoding="utf-8"))
    func = next(node for node in tree.body
                if isinstance(node, ast.FunctionDef) and node.name == "_clear_date_range")
    assign = None
    for node in ast.walk(func):
        if (isinstance(node, ast.Assign)
                and any(getattr(t, "id", "") == "statements" for t in node.targets)):
            assign = node
            break
    assert assign is not None, "_clear_date_range no longer builds a `statements` list"

    def _consts(node):
        if not isinstance(node, (ast.Tuple, ast.List)):
            return None
        values = []
        for item in node.elts:
            if not isinstance(item, ast.Constant):
                return None
            values.append(item.value)
        return values

    def _text(node, texts):
        if isinstance(node, ast.Constant):
            return "" if node.value is None else str(node.value)
        if isinstance(node, ast.BinOp):
            return _text(node.left, texts) + _text(node.right, texts)
        if isinstance(node, ast.Name):
            return texts.get(node.id, "")
        return ""

    # `requires` is sometimes an inline tuple and sometimes a local name
    # (`receipt_requires`); the SQL is sometimes built from a shared window
    # fragment (`receipt_window`) or a fragment of a fragment (`doomed_load`
    # → `empty_load`, t_b59a6a6a). Resolve both by replaying the local
    # assignments to a fixed point — five passes covers the nesting depth the
    # clear uses today, and a deeper one only loses text, never invents it.
    names: dict = {}
    texts: dict = {}
    for _pass in range(5):
        for node in ast.walk(func):
            if not (isinstance(node, ast.Assign) and len(node.targets) == 1
                    and isinstance(node.targets[0], ast.Name)):
                continue
            target = node.targets[0].id
            values = _consts(node.value)
            if values is not None:
                names[target] = values
            text = _text(node.value, texts)
            if text:
                # A name assigned in both branches of the transport probe keeps
                # both variants: the audit asks whether the closure exists at all,
                # not which branch a given data dir takes.
                texts[target] = (texts[target] + "\n" + text) if target in texts else text

    def _requires(node):
        if isinstance(node, ast.Name):
            return names.get(node.id, [])
        return _consts(node) or []

    out = []
    for element in assign.value.elts:
        relation = element.elts[0].value
        sql = _text(element.elts[2], texts)
        assert sql, "the clear's SQL for %s could not be read as literal text" % relation
        out.append((relation, _requires(element.elts[1]), sql))
    return out


def test_statements_are_delete_for_their_own_relation():
    for relation, _requires, sql in _clear_statements():
        assert sql.startswith("DELETE FROM %s" % relation), (
            "%s's statement deletes a different relation: %r" % (relation, sql[:60]))


def test_every_fk_child_of_a_cleared_relation_is_cleared_first():
    graph = _fk_graph()
    order = [relation for relation, _requires, _sql in _clear_statements()]
    index = {rel: i for i, rel in enumerate(order)}

    problems = []
    for parent in order:
        for child in sorted(graph.get(parent, ())):
            if child not in index:
                problems.append(
                    "%s has an FK into %s, which the clear deletes, but %s is not "
                    "in the clear: the delete raises ForeignKeyViolation (or leaves a "
                    "dangling id)" % (child, parent, child))
            elif index[child] > index[parent]:
                problems.append(
                    "%s is deleted after its parent %s (positions %d > %d)"
                    % (child, parent, index[child], index[parent]))
    assert not problems, "\n".join(problems)


def test_cross_window_children_join_the_parents_window():
    by_relation = {rel: sql for rel, _requires, sql in _clear_statements()}
    missing = [rel for rel, fragment in CROSS_WINDOW_JOINS.items()
               if fragment not in by_relation.get(rel, "")]
    assert not missing, (
        "these relations are deleted by their own date only, so a dependent whose "
        "date is past the window would survive a cleared parent: %s" % ", ".join(missing))


def test_the_demand_ledger_is_cleared_with_the_stockouts():
    """`inv.sku_demand_daily` is the other product of the flush the stockout
    events come from, and it is the one the FK audit above cannot see.

    The two are written together by `inventory.flush_sales` — and the ledger is
    written as an ACCUMULATOR (`lost_units = lost_units + EXCLUDED.lost_units`),
    which is correct while a day has many writers and wrong the moment a day is
    replayed. This routine IS the replay: it deletes `inv.stockout_events` for
    the window and regenerates it. Leaving the ledger behind made the
    re-generated day read old + new — dev/106 after a 30-day window was
    force-backfilled twice held 308,882.6 lost units against the event feed's
    112,041.8, and test/107 (written once) was exactly 1:1 (t_7e719944).

    It cannot be derived from `schema.sql`'s FK graph: the ledger's only foreign
    keys are `hr.locations` and `pos.products`, reference data this clear never
    touches, so `test_every_fk_child_of_a_cleared_relation_is_cleared_first`
    passes without it. That is exactly why this test names it.
    """
    by_relation = {rel: sql for rel, _requires, sql in _clear_statements()}
    assert "inv.sku_demand_daily" in by_relation, (
        "the forced-backfill clear deletes inv.stockout_events but not the demand "
        "ledger written with it, so a replayed day accumulates on top of itself "
        "(t_7e719944)")
    assert "demand_date" in by_relation["inv.sku_demand_daily"], (
        "the ledger row is the day: it must be cleared by its own demand_date, "
        "not by a join to a parent this clear does not delete")
    assert "%(sd)s" in by_relation["inv.sku_demand_daily"] and \
           "%(ed)s" in by_relation["inv.sku_demand_daily"], (
        "the ledger must be cleared over the same DATE window as the stockouts")


def _window_problems(main_path: Path = MAIN) -> list:
    """Every window that names the wrong clock.

    Two checks per cleared relation with a date window:

      * the statement must name the clock `WINDOW_CLOCKS` declares for it — a
        window is a decision, and a relation whose window silently changes
        column (or a new relation that arrives with no declared clock) fails;
      * that clock may not be a `DEFAULT NOW()` column unless the writer sets
        it (`WRITER_SET_NOW_DEFAULTS`), because `NOW()` is the INSERT clock:
        a row written by a backfill takes the wall clock of that backfill, so
        it is never inside its own business window and the clear leaves it
        behind (t_b59a6a6a: clear 2026-11-14, replay it, clear it again →
        HTTP 500 on `load_items_fulfillment_id_fkey`, nothing cleared).

    Attribution is by declaration, not by parsing the nested SQL: a statement
    like `inv.short_ship_events` joins the fulfillment window, so it CONTAINS
    `created_at BETWEEN` for a relation it is not windowing itself.
    """
    now_defaults = _now_default_columns()
    problems = []
    for relation, requires, sql in _clear_statements(main_path):
        if relation in REFERENCE_ONLY:
            continue
        declared = WINDOW_CLOCKS.get(relation)
        if declared is None:
            problems.append(
                "%s's delete is not declared: decide it in WINDOW_CLOCKS (the "
                "instant the row is ABOUT, never the instant it was inserted) or "
                "in REFERENCE_ONLY (it carries no window of its own)" % relation)
            continue
        if "%s BETWEEN" % declared not in sql:
            problems.append(
                "%s's window no longer names %s (its declared business clock); "
                "the columns it does name: %s"
                % (relation, declared, sorted(set(WINDOW_RE.findall(sql)))))
        if (relation, declared) in now_defaults and \
                (relation, declared) not in WRITER_SET_NOW_DEFAULTS:
            problems.append(
                "%s's window names %s.%s, which takes the DDL default NOW() — the "
                "insert clock of whatever backfill wrote the row, never the instant "
                "the row is about: a backfilled row is not inside its own window, "
                "and the clear leaves it behind" % (relation, relation, declared))
    return problems


def test_every_window_names_a_business_clock_rather_than_an_ingest_clock():
    problems = _window_problems()
    assert not problems, "\n".join(problems)


def test_the_load_window_names_the_simulated_departure():
    """The specific defect, pinned: `departed_at`, not `created_at`.

    `transport.dispatch_loads` writes `departed_at = sim_dt` and lets
    `created_at` default to `NOW()`, so a load dispatched by a backfill has a
    wall-clock `created_at` that matches no past window, while its business
    clock always does.
    """
    by_relation = {rel: sql for rel, _requires, sql in _clear_statements()}
    loads = by_relation["transport.loads"]
    assert "departed_at BETWEEN" in loads, (
        "the load window must name departed_at (the sim instant the truck left); "
        "created_at is the insert clock and a backfilled load is never inside a "
        "past window keyed on it (t_b59a6a6a)")
    assert "created_at BETWEEN" not in loads


def test_a_load_whose_lines_all_go_leaves_with_them():
    """Rule 2, for the pair the FK audit cannot see.

    A load can sit outside the window while carrying an in-window fulfillment —
    a truck that left at 00:05 with an order approved at 23:50 the day before.
    Its lines have to be deleted by the fulfillment, not only by the load, and
    the load itself must not be left on the books empty (nor be deletable while
    a receipt still names it: that is why `transport.load_items` is posed
    before `inv.receipts` in the list, which the FK audit checks).
    """
    by_relation = {rel: sql for rel, _requires, sql in _clear_statements()}
    items = by_relation["transport.load_items"]
    assert "fulfillment_id IN (" in items and "load_id IN (" in items, (
        "transport.load_items must be deleted by its load AND by its fulfillment: "
        "an out-of-window load carrying an in-window fulfillment otherwise blocks "
        "fulfillment.orders' delete")
    loads = by_relation["transport.loads"]
    assert "NOT EXISTS" in loads, (
        "a load whose lines have all been deleted by this clear must go too, or "
        "it sits on the books with no lines and no business date inside the window")


def test_the_writer_set_allowlist_is_not_rot():
    """Every entry must be a window column the clear really uses, and the
    generator must really pass it — otherwise the allowlist is a lie that
    licenses an ingest clock."""
    used = set()
    for relation, requires, sql in _clear_statements():
        named = {relation} | set(requires)
        for column in WINDOW_RE.findall(sql):
            for holder in named:
                if (holder, column) in WRITER_SET_NOW_DEFAULTS:
                    used.add((holder, column))
    stale = sorted(set(WRITER_SET_NOW_DEFAULTS) - used)
    assert not stale, (
        "these WRITER_SET_NOW_DEFAULTS entries no longer name a window column: %s"
        % ", ".join("%s.%s" % pair for pair in stale))

    not_written = sorted(
        (holder, column) for (holder, column) in used
        if column not in _insert_columns(holder))
    assert not not_written, (
        "these columns are allowed as business clocks because their writer sets "
        "them, but no generator INSERT names them — the row takes DEFAULT NOW(), "
        "i.e. the ingest clock: %s"
        % ", ".join("%s.%s" % pair for pair in not_written))


def test_the_audit_has_teeth():
    """Plant the pre-fix API source and require the audit to fail on it."""
    source = MAIN.read_text(encoding="utf-8")
    broken, replaced = re.subn(r"departed_at BETWEEN", "created_at BETWEEN", source)
    assert replaced >= 4, (
        "the load windows no longer read as expected (%d departed_at windows)" % replaced)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "main_prefix.py"
        path.write_text(broken, encoding="utf-8")
        problems = _window_problems(path)
    assert any("transport.loads" in problem and "departed_at" in problem
               for problem in problems), (
        "the audit passed the pre-fix load window (created_at, the insert clock), "
        "so it cannot catch the class it exists for: %r" % (problems,))
