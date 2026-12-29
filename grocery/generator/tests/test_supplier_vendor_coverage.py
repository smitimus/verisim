"""
Every configured vendor must carry at least one department (t_b5339905).

THE DEFECT
----------
`plan_supplier_assignments` drew ONE vendor per department independently:

    _stable_rng('verisim-vendor-assignment', department, pool).choice(pool)

On the default catalogue both DSD departments (Produce, Deli) drew FreshFields
Produce, so KeHE Distributors — a configured DSD vendor with 21 active
`inv.supplier_delivery_schedules` rows on test/107 — had ZERO SKUs, wrote no
`inv.dsd_deliveries`, and therefore no `inv.dsd_delivery_items`; the supplier
columns downstream of that drop (`raw_inv.dsd_delivery_items.supplier_id` /
`.supplier_name` and the staging mirrors) were single-valued by construction.
The nine warehouse departments drew four of the five warehouse vendors,
leaving McLane Company with none. Measured on test/107 2026-12-29 13:25 EST:
products per supplier C&S 90, FreshFields 90, Nash Finch 90, Supervalu 90,
UNFI 135, **KeHE 0**, **McLane 0**; `inv.dsd_deliveries` FreshFields 65 /
**KeHE 0**; `inv.dsd_delivery_items` 5,311 rows, all FreshFields.

WHAT THESE TESTS PIN
--------------------
1. Coverage on the SHIPPED catalogue: every configured vendor (both DSD, all
   five warehouse) carries at least one department, and the DSD / warehouse
   split survives.
2. Determinism: the plan does not move with ambient RNG state, vendor row
   order, or a second boot over an already-covered map.
3. Repair: the map the old draw left on test/107 (both DSD departments on
   FreshFields, McLane with none) is repaired by exactly one move per empty
   vendor — from the most-loaded vendor, first department by name — and
   re-planning the repaired map moves nothing.
4. Fewer departments than vendors keeps the historic preference: one DSD
   department is not forced off its incumbent because a second DSD vendor
   exists (coverage is impossible there and is not claimed).

No database here — `plan_supplier_assignments` is the pure decision; the live
half is the fresh-standalone probe recorded on the card.
"""
import os
import random

import pytest
import yaml

from grocery.generator.config import Config, _apply_yaml
from grocery.generator.models import suppliers

CONFIG_PATH = os.path.abspath(os.path.join(
    os.path.dirname(__file__), '..', '..', 'config.yaml'))


def _default_catalogue():
    """The shipped grocery catalogue as the vendor rows reach the planner.

    Reads the repo's own `grocery/config.yaml` because that is the file the
    compose stack mounts and an operator edits; a hand-copied department list
    here would go stale the day the catalogue gains or loses one.
    """
    if not os.path.exists(CONFIG_PATH):
        pytest.skip(f'{CONFIG_PATH} not found')
    with open(CONFIG_PATH) as f:
        data = yaml.safe_load(f)
    cfg = Config()
    _apply_yaml(cfg, data)
    vendors = [dict(v, supplier_id='id-' + (v.get('code') or v['name']),
                    supplier_code=v.get('code') or v['name'],
                    supplier_name=v['name'])
               for v in cfg.vendors.vendors]
    products = [{'product_id': '%s-%02d' % (d['name'], i),
                 'department': d['name']}
                for d in cfg.departments for i in range(3)]
    return cfg, vendors, products


def _dept_map(planned, products):
    """{department: {supplier_code...}} — what the planner actually installed."""
    out = {}
    for p in products:
        vendor = planned[p['product_id']]
        out.setdefault(p['department'], set()).add(vendor['supplier_code'])
    return out


def _counts(planned, products):
    counts = {}
    for p in products:
        code = planned[p['product_id']]['supplier_code']
        counts[code] = counts.get(code, 0) + 1
    return counts


def _plan(cfg, vendors, products, incumbent=None):
    return suppliers.plan_supplier_assignments(
        vendors, products,
        incumbent_by_department=incumbent or {},
        dsd_departments=cfg.vendors.dsd_departments)


# ---------------------------------------------------------------------------
# 1. Every configured vendor carries a department on the shipped catalogue
# ---------------------------------------------------------------------------

def test_every_configured_vendor_carries_at_least_one_department():
    """The shipped catalogue has 2 DSD departments over 2 DSD vendors and 9
    warehouse departments over 5 warehouse vendors, so coverage is achievable
    for every configured vendor and must hold."""
    cfg, vendors, products = _default_catalogue()
    planned = _plan(cfg, vendors, products)
    counts = _counts(planned, products)
    missing = sorted(v['supplier_code'] for v in vendors
                     if counts.get(v['supplier_code'], 0) == 0)
    assert missing == [], (
        'configured vendor(s) with no department: %s — a vendor with delivery '
        'schedules and no SKUs never delivers' % missing)


def test_both_configured_dsd_vendors_supply_a_department():
    """FreshFields and KeHE both carry a perishable department — the defect
    was KeHE sitting on 21 active schedules with 0 SKUs and 0 deliveries."""
    cfg, vendors, products = _default_catalogue()
    planned = _plan(cfg, vendors, products)
    dept_map = _dept_map(planned, products)

    dsd_codes = {v['supplier_code'] for v in vendors
                 if v['fulfillment_model'] == 'dsd'}
    assert dsd_codes == {'FRFP', 'KEHE'}, dsd_codes
    dsd_departments = {d.strip().lower() for d in cfg.vendors.dsd_departments}
    served = set()
    for dept, codes in dept_map.items():
        if dept.strip().lower() in dsd_departments:
            assert len(codes) == 1, (dept, codes)
            assert codes <= dsd_codes, (dept, codes)
            served |= codes
    assert served == dsd_codes, (
        'both DSD vendors must carry a DSD department, got %s' % served)


def test_all_configured_warehouse_vendors_supply_a_department():
    """McLane Company is the vendor the old draw left empty; every warehouse
    vendor must now carry at least one non-DSD department, and no warehouse
    department may land on a DSD vendor (or the reverse)."""
    cfg, vendors, products = _default_catalogue()
    planned = _plan(cfg, vendors, products)
    dept_map = _dept_map(planned, products)

    dsd_departments = {d.strip().lower() for d in cfg.vendors.dsd_departments}
    warehouse_codes = {v['supplier_code'] for v in vendors
                       if v['fulfillment_model'] == 'warehouse'}
    dsd_codes = {v['supplier_code'] for v in vendors
                 if v['fulfillment_model'] == 'dsd'}

    served = set()
    for dept, codes in dept_map.items():
        assert len(codes) == 1, (dept, codes)
        if dept.strip().lower() in dsd_departments:
            continue
        assert codes <= warehouse_codes, (dept, codes)
        served |= codes
    assert served == warehouse_codes, (
        'every warehouse vendor must carry a department, got %s' % served)
    assert 'MCLN' in served


def test_every_product_of_a_department_points_at_one_vendor():
    cfg, vendors, products = _default_catalogue()
    planned = _plan(cfg, vendors, products)
    for dept, codes in _dept_map(planned, products).items():
        assert len(codes) == 1, (dept, codes)


# ---------------------------------------------------------------------------
# 2. Determinism
# ---------------------------------------------------------------------------

def test_the_plan_ignores_process_entropy_and_catalogue_order():
    cfg, vendors, products = _default_catalogue()

    random.seed(1)
    first = {pid: v['supplier_id'] for pid, v in _plan(cfg, vendors, products).items()}
    random.seed(2)
    second = {pid: v['supplier_id'] for pid, v in _plan(cfg, vendors, products).items()}
    assert first == second

    backward = _plan(cfg, list(reversed(vendors)), list(reversed(products)))
    assert {pid: v['supplier_id'] for pid, v in backward.items()} == first


# ---------------------------------------------------------------------------
# 3. Repair of an existing, uncovered map (what test/107 carries today)
# ---------------------------------------------------------------------------
# The exact department→vendor map measured on test/107 on 2026-12-29 13:25 EST
# (`select pd.name, s.supplier_code ... group by 1,2`), i.e. what the old
# independent draw installed: both DSD departments on FreshFields, none on
# KeHE, none of the nine warehouse departments on McLane.
LEGACY_107 = {
    'Produce': 'FRFP', 'Deli': 'FRFP',
    'Bakery': 'CSWG', 'Household': 'CSWG',
    'Beverages': 'NASH', 'Snacks & Candy': 'NASH',
    'Canned & Dry Goods': 'SVAL', 'Meat & Seafood': 'SVAL',
    'Dairy & Eggs': 'UNFI', 'Frozen Foods': 'UNFI',
    'Personal Care': 'UNFI',
}


def _incumbent_ids(vendors, by_code):
    by_code_to_id = {v['supplier_code']: v['supplier_id'] for v in vendors}
    return {dept: by_code_to_id[code] for dept, code in by_code.items()}


def test_an_existing_map_that_left_a_vendor_empty_is_repaired_by_one_move_each():
    """test/107's stored assignment leaves KeHE and McLane with nothing.

    The repair must move exactly one department to each of them — from the
    most-loaded vendor, first department by name — so the data dir converges
    on the next boot without re-pointing departments that are already covered.
    """
    cfg, vendors, products = _default_catalogue()
    ids = _incumbent_ids(vendors, LEGACY_107)

    planned = _plan(cfg, vendors, products, incumbent=ids)
    new_map = {dept: next(iter(codes))
               for dept, codes in _dept_map(planned, products).items()}

    moved = {dept: (LEGACY_107[dept], new_map[dept])
             for dept in LEGACY_107 if new_map[dept] != LEGACY_107[dept]}
    assert moved == {
        'Deli': ('FRFP', 'KEHE'),           # FreshFields' first by name moves
        'Dairy & Eggs': ('UNFI', 'MCLN'),   # UNFI's first by name moves
    }, moved

    # Every other department — and every configured vendor — is as required.
    assert _counts(planned, products).get('KEHE', 0) > 0
    assert _counts(planned, products).get('MCLN', 0) > 0
    assert all(v['supplier_code'] in new_map.values() for v in vendors)

    # A second boot over the repaired map moves NOTHING (SEMA-14's stability).
    repaired_ids = _incumbent_ids(vendors, new_map)
    again = _plan(cfg, vendors, products, incumbent=repaired_ids)
    assert {pid: v['supplier_code'] for pid, v in again.items()} == \
        {pid: v['supplier_code'] for pid, v in planned.items()}


def test_a_fresh_seed_and_a_repaired_data_dir_converge_on_the_same_map():
    """An upgraded data dir and a fresh install must not disagree about which
    vendor supplies which department — the same generator version has to
    produce the same structural population of vendors everywhere."""
    cfg, vendors, products = _default_catalogue()
    ids = _incumbent_ids(vendors, LEGACY_107)

    fresh = {pid: v['supplier_code']
             for pid, v in _plan(cfg, vendors, products).items()}
    repaired = {pid: v['supplier_code']
                for pid, v in _plan(cfg, vendors, products, incumbent=ids).items()}
    assert repaired == fresh


def test_the_repair_takes_from_the_most_loaded_vendor_deterministically():
    """Synthetic, so the rule is stated without the shipped catalogue's names:
    3 vendors, 4 departments, one vendor empty and one holding three."""
    vendors = [
        {'supplier_id': 'id-AAA', 'supplier_code': 'AAA', 'supplier_name': 'Alpha Supply',
         'fulfillment_model': 'warehouse'},
        {'supplier_id': 'id-BBB', 'supplier_code': 'BBB', 'supplier_name': 'Beta Supply',
         'fulfillment_model': 'warehouse'},
        {'supplier_id': 'id-CCC', 'supplier_code': 'CCC', 'supplier_name': 'Gamma Supply',
         'fulfillment_model': 'warehouse'},
    ]
    products = [{'product_id': 'p-' + d, 'department': d}
                for d in ('Alpha', 'Bravo', 'Charlie', 'Delta')]
    incumbent = {'Alpha': 'id-AAA', 'Bravo': 'id-AAA', 'Charlie': 'id-AAA',
                 'Delta': 'id-BBB'}

    planned = suppliers.plan_supplier_assignments(
        vendors, products, incumbent_by_department=incumbent,
        dsd_departments=['Produce', 'Deli'])
    dept_vendor = {dept: next(iter(codes))
                   for dept, codes in _dept_map(planned, products).items()}

    # CCC was empty: it takes Alpha — the first by name of the most-loaded
    # vendor (AAA holds three; BBB holds one).
    assert dept_vendor == {'Alpha': 'CCC', 'Bravo': 'AAA', 'Charlie': 'AAA',
                           'Delta': 'BBB'}, dept_vendor


# ---------------------------------------------------------------------------
# 4. Fewer departments than vendors — the preference is not overridden
# ---------------------------------------------------------------------------

def test_a_single_department_is_not_moved_off_its_vendor_for_coverage():
    """1 DSD department over 2 DSD vendors cannot cover both. The incumbent
    must stand (a re-point here would orphan history for a coverage that is
    impossible anyway)."""
    cfg, vendors, products = _default_catalogue()
    dsd_vendors = [v for v in vendors if v['fulfillment_model'] == 'dsd']
    frfp = next(v for v in vendors if v['supplier_code'] == 'FRFP')
    produce_only = [p for p in products if p['department'] == 'Produce']

    planned = suppliers.plan_supplier_assignments(
        dsd_vendors, produce_only,
        incumbent_by_department={'Produce': frfp['supplier_id']},
        dsd_departments=['Produce', 'Deli'])
    assert {v['supplier_code'] for v in planned.values()} == {'FRFP'}
