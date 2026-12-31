"""
The department -> vendor map must survive a restart (t_e57e4397).

THE DEFECT
----------
`seed_supplier_assignments` runs on EVERY boot ("Assigned 495 products across 7
vendors" in each container start's log). It drew one vendor per department with

    for department in {p['department'] for p in products}:      # a SET
        dept_vendor[department] = random.choice(pool)           # ambient RNG

Two things there are process-scoped, not decision-scoped: iteration over a set
of strings follows `PYTHONHASHSEED` (randomised per process by default), and the
module-level `random` is seeded from the OS at import. So the mapping was
re-drawn on every restart, `inv.products.supplier_id` was re-pointed, and every
`inv.short_ship_events` row already written kept the vendor it recorded at the
time — which is no longer the product's vendor. SEMA-14 measures exactly that.

Measured on dev/106 on 2026-11-28 (not inferred):

    short_ship_events 21,672   orphans 17,412
    written before that boot's re-seed (2026-11-28 20:21:16)   21,627 -> 17,412
    written since                                                50 ->      0

test/107 showed 0 orphans only because its data dir had been re-created three
minutes after that boot. The original card's 24,347 rows on test/107 belonged to
a data dir that no longer exists.

WHAT THESE TESTS PIN
--------------------
1. The plan is a pure function of (catalogue, departments, stored assignment):
   two draws under different ambient RNG states produce the SAME map, and the
   vendor list's order does not matter.
2. The stored assignment wins. Once `inv.products` points a department at a
   vendor, a later boot re-uses that vendor verbatim instead of drawing again.
3. The DSD / warehouse split survives the incumbent rule: a DSD department
   never keeps (or receives) a warehouse vendor, and a warehouse department
   never receives a DSD one.
4. The regression itself is demonstrated, not asserted by faith:
   monkeypatching the decision RNG back to the ambient module reproduces the old
   flip-flop.

No database here — `plan_supplier_assignments` is the half of the seed that
decides, and it is the half that was unstable. The live A/B (same 495 products,
two seeds, catalogue re-pointed vs not) was run against scratch PostgreSQL from
both `origin/main` and this branch and is recorded on the card.
"""
import os
import random

import pytest

from grocery.generator.models import suppliers
from .cross_schema_integrity import ASSERTIONS


def _vendor(name, model, code=None):
    return {
        'supplier_id': 'id-' + name,
        'supplier_name': name,
        'supplier_code': code or name[:8].upper(),
        'fulfillment_model': model,
        'lead_time_mean_days': 2.0,
        'lead_time_stddev_days': 0.5,
    }


WAREHOUSE = [
    _vendor('C&S Wholesale Grocers', 'warehouse', 'CSWG'),
    _vendor('Nash Finch', 'warehouse', 'NFIN'),
    _vendor('UNFI', 'warehouse', 'UNFI'),
    _vendor('Supervalu', 'warehouse', 'SVLU'),
]
DSD = [
    _vendor('FreshFields Produce', 'dsd', 'FFPR'),
    _vendor('KeHE Distributors', 'dsd', 'KEHE'),
]
VENDORS = WAREHOUSE + DSD

DSD_DEPARTMENTS = ['Produce', 'Deli']

PRODUCTS = [
    {'product_id': 'p-%s-%02d' % (dept, i), 'department': dept}
    for dept in ('Produce', 'Deli', 'Bakery', 'Frozen Foods', 'Household')
    for i in range(9)
]


def _map(planned):
    """The product -> vendor_id map, which is the thing that must not move."""
    return {product_id: vendor['supplier_id']
            for product_id, vendor in planned.items()}


def _plan(ambient_seed, vendors=None, incumbent=None):
    random.seed(ambient_seed)
    return suppliers.plan_supplier_assignments(
        vendors if vendors is not None else VENDORS,
        PRODUCTS,
        incumbent_by_department=incumbent or {},
        dsd_departments=DSD_DEPARTMENTS,
    )


# ---------------------------------------------------------------------------
# 1. The plan is reproducible from its inputs
# ---------------------------------------------------------------------------

def test_two_boots_with_different_process_entropy_agree():
    """Two seeds of the ambient RNG must not move the map.

    This is the A/B the card asks for, in the smallest form: the old code drew
    from exactly this RNG, so `random.seed(1)` then `random.seed(2)` was enough
    to move a department to a different vendor.
    """
    assert _map(_plan(1)) == _map(_plan(2))


def test_the_catalogue_order_does_not_move_the_map():
    """Vendor rows arrive from a query; their order is not a decision."""
    forward = _map(_plan(7))
    backward = _map(_plan(7, vendors=list(reversed(VENDORS))))
    assert forward == backward


def test_plan_is_empty_without_a_catalogue_or_products():
    assert suppliers.plan_supplier_assignments([], PRODUCTS) == {}
    assert suppliers.plan_supplier_assignments(VENDORS, []) == {}


# ---------------------------------------------------------------------------
# 2. The stored assignment wins
# ---------------------------------------------------------------------------

def test_incumbent_vendor_is_reused_verbatim():
    """Bakery already belongs to Supervalu: a later boot must not re-draw it."""
    drawn = _map(_plan(11))['p-Bakery-00']
    other = next(v['supplier_id'] for v in WAREHOUSE
                 if v['supplier_id'] != drawn)

    planned = _plan(11, incumbent={'Bakery': other})

    assert {pid: vid for pid, vid in _map(planned).items()
            if pid.startswith('p-Bakery')} == {
        pid: other for pid, vid in _map(planned).items()
        if pid.startswith('p-Bakery')}
    # ... and the other departments are untouched by that incumbent.
    assert _map(planned)['p-Household-00'] == _map(_plan(11))['p-Household-00']


def test_incumbent_that_left_the_catalogue_is_replaced():
    planned = _map(_plan(3, incumbent={'Bakery': 'id-a-vendor-that-was-deleted'}))
    assert planned['p-Bakery-00'] in {v['supplier_id'] for v in WAREHOUSE}


# ---------------------------------------------------------------------------
# 3. The DSD / warehouse split survives both rules
# ---------------------------------------------------------------------------

def test_dsd_departments_get_a_dsd_vendor_and_warehouse_departments_a_warehouse_one():
    dsd_ids = {v['supplier_id'] for v in DSD}
    warehouse_ids = {v['supplier_id'] for v in WAREHOUSE}
    planned = _map(_plan(5))
    for pid, vendor_id in planned.items():
        if pid.startswith('p-Produce') or pid.startswith('p-Deli'):
            assert vendor_id in dsd_ids, pid
        else:
            assert vendor_id in warehouse_ids, pid


def test_an_incumbent_cannot_keep_a_dsd_department_on_a_warehouse_vendor():
    """SEMA-16/SEMA-30: a warehouse vendor cannot deliver a DSD department.

    A data dir assigned before `dsd_departments` named Produce carries a
    warehouse vendor there. Keeping it would put a warehouse short on the shelf
    (`detected_source = 'dsd_delivery'`) — the split must re-point instead.
    """
    stale = WAREHOUSE[0]['supplier_id']
    planned = _map(_plan(5, incumbent={'Produce': stale}))
    assert planned['p-Produce-00'] != stale


def test_a_perishable_department_falls_back_to_warehouse_without_dsd_vendors():
    planned = _map(_plan(5, vendors=WAREHOUSE))
    assert planned['p-Produce-00'] in {v['supplier_id'] for v in WAREHOUSE}


# ---------------------------------------------------------------------------
# 4. The regression itself
# ---------------------------------------------------------------------------

def test_the_process_rng_is_what_repointed_the_catalogue(monkeypatch):
    """Reproduce the defect by putting the ambient RNG back in the decision.

    If this test ever fails, `_stable_rng` has stopped being the thing that
    makes the map stable — the property the other tests assert would then be a
    coincidence of the fixtures rather than of the code.
    """
    monkeypatch.setattr(suppliers, '_stable_rng', lambda *parts: random)

    assert _map(_plan(1)) != _map(_plan(2))


def test_the_decision_rng_ignores_the_ambient_state():
    suppliers._stable_rng('verisim-vendor-assignment', 'bakery', 'A|B').random()
    random.seed(1)
    first = suppliers._stable_rng('verisim-vendor-assignment', 'bakery', 'A|B').random()
    random.seed(2)
    second = suppliers._stable_rng('verisim-vendor-assignment', 'bakery', 'A|B').random()

    assert first == second


# ---------------------------------------------------------------------------
# 5. The seam SEMA-14 scopes to: vendor changes move it, restatements do not
#    (t_b6a60132)
# ---------------------------------------------------------------------------
# Until t_b6a60132 the seam was `max(inv.products.updated_at)`. The seed bumps
# `updated_at` on ANY rewritten row, so a lead-time restatement moved the seam
# exactly like a vendor change did — and three artifacts (SEMA-14's note, the
# committed .sql, the model docstring) said it moved only on a vendor change.
# Measured on dev/106: the 21:08 boot restated 283 promises with 0 vendor
# changes and moved the seam 47 minutes past the 20:21 re-seed it was meant to
# mark, so the assertion's window was empty and read green.
#
# The seam is now `inv.products.supplier_assigned_at`, and the write decides per
# row, from the row it is updating. The live half — a lead-time restatement that
# leaves the seam alone and a re-point that moves it — is
# `test_supplier_schema.py` §11 (it needs Postgres); these run everywhere.

def test_the_assignment_write_moves_the_seam_only_on_a_vendor_change():
    """The statement, not a Python-side guess, decides.

    An unconditional `supplier_assigned_at = NOW()` here would move the seam on
    every lead-time restatement again — exactly the defect this card fixed — and
    a second, unguarded write would do the same.
    """
    sql = suppliers.ASSIGN_PRODUCTS_SQL
    assert 'supplier_assigned_at = CASE' in sql
    assert 'ip.supplier_id IS DISTINCT FROM v.supplier_id' in sql
    assert 'ELSE ip.supplier_assigned_at END' in sql
    assert sql.count('supplier_assigned_at =') == 1, (
        'more than one write to the seam: an unguarded one would move it on a '
        'lead-time restatement')


def test_sema14_scopes_to_the_assignment_seam_not_the_row_write_clock():
    spec = next(a for a in ASSERTIONS if a.id == 'SEMA-14')
    assert 'ip.supplier_assigned_at' in spec.sql, (
        'SEMA-14 still scopes to a clock that a lead-time restatement moves')
    assert 'max(updated_at)' not in spec.sql
    # The prose names the same seam as the SQL — the defect was the two
    # disagreeing about what moves it.
    assert 'supplier_assigned_at' in spec.note


def test_the_committed_sql_names_the_same_seam():
    """The SEMA-14 block a psql operator actually runs names `supplier_assigned_at`.

    Since t_2c90619c the committed file is generated byte for byte from
    `ASSERTIONS` — `scripts/regen_integrity_sql.py` emits id, title, note and sql —
    and `test_cross_schema_integrity.py::test_committed_sql_spec_is_exactly_what_the_generator_emits`
    owns the whole file, so a hand edit can no longer drift from a spec. That guard
    fails on any byte, though; this one fails on the defect itself, which is why it
    reads the rendered block end to end rather than trusting the module.
    """
    path = os.path.join(os.path.dirname(__file__), '..', 'sql',
                        'check_cross_schema_integrity.sql')
    text = open(path, encoding='utf-8').read()
    block = text.split('-- [SEMA-14]')[1].split('-- [SEMA-15]')[0]
    assert 'ip.supplier_assigned_at' in block
    assert 'max(updated_at)' not in block


# ---------------------------------------------------------------------------
# 6. The same seam SEMA-30 scopes to, and why the clock is `created_at`
#    (t_6dde0c4a)
# ---------------------------------------------------------------------------
# SEMA-30 joins a store-order line to `inv.products.supplier_id`, which is the
# product's CURRENT vendor, not the vendor that owned the shelf when the order
# was raised. The 1.3.22 coverage repair (t_b5339905) moved Deli from the
# INACTIVE DSD vendor FRFP (whose shelves fall back to warehouse ordering by
# design) to the ACTIVE DSD vendor KEHE, so every pre-existing Deli store-order
# line now joined to an active DSD vendor: 15,795 rows on test/107 and 15,826
# on prod/109, all written before that boot's vendor assignment. Those lines
# were lawful when raised and the vendor of the time is recorded nowhere, so the
# assertion scopes to `inv.products.supplier_assigned_at` — the seam SEMA-14
# already uses — instead of a dated floor that would have to be re-cut on the
# next coverage repair. Live test on test/107 2026-12-30: 15,795 unscoped,
# 0 scoped; a wrong-channel order raised under the current assignment is
# written after the seam and is still caught.

def test_sema30_scopes_to_the_assignment_seam():
    spec = next(a for a in ASSERTIONS if a.id == 'SEMA-30')
    assert 'so.created_at >= ip.supplier_assigned_at' in spec.sql, (
        'SEMA-30 lost its vendor-assignment epoch scope: a pre-existing '
        'warehouse-fallback order line joins to the CURRENT vendor and reads '
        'as an active-DSD violation again (15,795 rows on test/107)')
    assert 'so.order_dt >= ip.supplier_assigned_at' not in spec.sql, (
        'SEMA-30 must scope on the WRITE clock, not order_dt: a backfilled '
        'order row is written NOW for a historical order_dt, so an order_dt '
        'scope would exclude the whole backfill window from the check')
    # The channel rule it exists to hold is still intact.
    assert "s.fulfillment_model = 'dsd'" in spec.sql
    assert 's.is_active' in spec.sql
    assert 'ordering.store_order_items' in spec.sql

    # The prose names the seam and both cards the scope is justified by.
    assert 'supplier_assigned_at' in spec.note
    assert 't_6dde0c4a' in spec.note
    assert 't_b5339905' in spec.note


def test_the_committed_sql_sema30_block_scopes_to_the_same_seam():
    path = os.path.join(os.path.dirname(__file__), '..', 'sql',
                        'check_cross_schema_integrity.sql')
    text = open(path, encoding='utf-8').read()
    block = text.split('-- [SEMA-30]')[1].split('-- [SEMA-31]')[0]
    assert 'so.created_at >= ip.supplier_assigned_at' in block
    assert 'so.order_dt >= ip.supplier_assigned_at' not in block
    assert 'supplier_assigned_at' in block


# ---------------------------------------------------------------------------
# 7. The epoch SEMA-16 scopes to: the ORIGINATING store order (t_d51fc2ca)
# ---------------------------------------------------------------------------
# SEMA-30's history has a second event row: the pre-epoch Deli warehouse store
# orders were received under the new vendor after KEHE became Deli's active
# DSD vendor, and `record_short_ships` stamped each receiving short-ship with
# the product's CURRENT vendor (KEHE, dsd) while detected_source stayed
# 'receiving'. 411 rows on test/107, 246 on prod/109 — 158 / 87 distinct
# store orders, all written 2026-12-30 00:00 .. 00:59, before the 07:15 / 07:20
# assignment. SEMA-14's clause (`se.created_at >= ip.supplier_assigned_at`)
# cannot exclude them: se.created_at is the receiving dock's write instant
# (20:35), already after the assignment. The scope has to reach the
# originating store order via se.fulfillment_id ->
# fulfillment.orders.store_order_id -> ordering.store_orders.created_at. A
# dsd_delivery short has no fulfillment parent (its CHECK ties that to the
# source), so its own write clock is the only one there is; an INNER JOIN on
# the fulfillment parent would silently drop that whole arm.
# Measured live 2026-12-31: 411 unscoped / 0 scoped on test/107, 246 / 0 on
# prod/109; a wrong-channel short written under the current assignment is
# written after the seam and is still caught.

def test_sema16_scopes_to_the_originating_store_order_epoch():
    spec = next(a for a in ASSERTIONS if a.id == 'SEMA-16')
    sql = ' '.join(spec.sql.split())
    assert 'JOIN inv.products ip ON ip.product_id = se.product_id' in sql
    assert 'LEFT JOIN fulfillment.orders fo ON fo.fulfillment_id = se.fulfillment_id' in sql
    assert 'LEFT JOIN ordering.store_orders so ON so.order_id = fo.store_order_id' in sql
    assert 'COALESCE(so.created_at, se.created_at) >= ip.supplier_assigned_at' in sql, (
        'SEMA-16 lost its vendor-assignment epoch scope through the originating '
        'store order: the pre-epoch Deli warehouse short-ships join to the '
        'current active-DSD vendor and read as receiving violations again '
        '(411 rows on test/107, 246 on prod/109)')
    assert 'AND se.created_at >= ip.supplier_assigned_at' not in sql, (
        'SEMA-16 must not scope on the short-ship\'s own write clock alone: '
        'that is the receiving dock instant (20:35), after the 07:15 vendor '
        'assignment, so it excludes none of the history it is meant to scope out')
    # The channel rule it exists to hold is still intact, both arms.
    assert "s.fulfillment_model = 'dsd'" in sql
    assert "s.fulfillment_model = 'warehouse'" in sql
    assert "se.detected_source = 'receiving'" in sql
    assert "se.detected_source = 'dsd_delivery'" in sql
    assert 'CURRENT_DATE' in sql

    # The prose names the seam and the cards the scope is justified by.
    assert 'supplier_assigned_at' in spec.note
    assert 't_d51fc2ca' in spec.note
    assert 't_6dde0c4a' in spec.note
    assert 't_b5339905' in spec.note


def test_the_committed_sql_sema16_block_scopes_through_the_store_order():
    path = os.path.join(os.path.dirname(__file__), '..', 'sql',
                        'check_cross_schema_integrity.sql')
    text = open(path, encoding='utf-8').read()
    block = text.split('-- [SEMA-16]')[1].split('-- [SEMA-17]')[0]
    assert 'COALESCE(so.created_at, se.created_at) >= ip.supplier_assigned_at' in block
    assert 'LEFT JOIN ordering.store_orders so' in block
    assert 'supplier_assigned_at' in block
