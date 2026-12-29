"""
The vendor wind-down — kanban t_92b4e8b9.

THE GAP
-------
`inv.suppliers.is_active` and `inv.supplier_delivery_schedules.is_active` were
both seeded TRUE and NOTHING ever set either FALSE: `seed_suppliers` even
re-asserted `is_active = TRUE` on every boot's upsert, and
`generate_dsd_deliveries` only ever created drops for a schedule that was
active AND whose supplier was active. So
`mart.mart_vendor_performance.dsd_deliveries_on_inactive_schedule` — a delivery
joined to a schedule whose `is_active` is false — was unrepresentable in
generated data (measured pr-1/140 2026-12-14: 7 suppliers, 0 inactive; 24
schedule rows, 0 on an inactive supplier; 47 deliveries, 0 on an inactive
schedule) and read 0 on every dataset.

WHAT THESE TESTS PIN
--------------------
1. The retirement calendar is a pure function of the vendor's config entry, the
   contract's oldest writable day and today — counted from the FLOOR, not from
   row history a retention trim could delete.
2. Two stages, in this order: the SCHEDULE closes on `retires_after_days`, the
   SUPPLIER row goes inactive the day after the wind-down ends. While the
   supplier is still active `ordering` still treats its SKUs as DSD — one
   replenishment channel until the contract ends.
3. `advance_vendor_lifecycle` only ever sets `is_active` FALSE, and is
   idempotent: a replayed day updates nothing it already updated.
4. `seed_suppliers` no longer re-asserts `is_active = TRUE` on conflict — a
   restart must not revive a retired vendor — and still returns the inactive
   rows so the incumbent-vendor seed cannot re-point a retired vendor's
   departments onto another vendor.
5. `fetch_suppliers(include_inactive=True)` is the one read the vendor phase uses
   to still see a winding-down vendor; the default stays active-only.
"""
import inspect
from datetime import date, datetime

import pytest

from grocery.generator import main as gen_main
from grocery.generator.config import Config
from grocery.generator.models import suppliers

TODAY = date(2026, 12, 14)   # reference day the fixtures pin; never the wall clock


def _cfg(window=30):
    cfg = Config()
    cfg.generator.backfill_window_days = window
    return cfg


def _entry(**overrides):
    entry = {'name': 'FreshFields Produce', 'code': 'FRFP',
             'fulfillment_model': 'dsd',
             'retires_after_days': 20, 'wind_down_days': 7}
    entry.update(overrides)
    return entry


# ---------------------------------------------------------------------------
# 1. The retirement calendar
# ---------------------------------------------------------------------------
def test_the_retirement_dates_count_from_the_oldest_writable_day():
    """window 30 → floor 2026-11-14; +20 days closed = 2026-12-04; the
    wind-down runs to 2026-12-11; the supplier row goes inactive on 2026-12-12."""
    cfg = _cfg(30)
    entry = _entry()
    assert suppliers.vendor_schedule_closed_on(entry, cfg, TODAY) == date(2026, 12, 4)
    assert suppliers.vendor_wind_down_until(entry, cfg, TODAY) == date(2026, 12, 11)
    assert suppliers.vendor_supplier_inactive_on(entry, cfg, TODAY) == date(2026, 12, 12)


def test_the_retirement_moves_with_the_window_not_with_row_history():
    """A wider window pushes the closure later by the same number of days: the
    date is computed from the contract floor, so a retention trim that deletes
    old rows cannot shift it."""
    entry = _entry()
    assert (suppliers.vendor_schedule_closed_on(entry, _cfg(60), TODAY)
            == date(2026, 11, 4))           # 2026-10-15 (TODAY - 60) + 20
    # Window 10 < 20: floor is 2026-12-04, closed is 2026-12-24 — still a date,
    # just after today; the arithmetic is the same one.
    assert (suppliers.vendor_schedule_closed_on(entry, _cfg(10), TODAY)
            == date(2026, 12, 24))


def test_a_vendor_without_retirement_keys_never_retires():
    entry = {'name': 'KeHE Distributors', 'code': 'KEHE',
             'fulfillment_model': 'dsd'}
    cfg = _cfg()
    assert suppliers.vendor_schedule_closed_on(entry, cfg, TODAY) is None
    assert suppliers.vendor_wind_down_until(entry, cfg, TODAY) is None
    assert suppliers.vendor_supplier_inactive_on(entry, cfg, TODAY) is None


def test_a_malformed_retirement_value_is_ignored_not_fatal():
    """The vendor phase is non-raising by design; a config typo must not take
    the vendor phase down on every tick."""
    cfg = _cfg()
    assert suppliers.vendor_schedule_closed_on(
        _entry(retires_after_days='soon'), cfg, TODAY) is None
    assert suppliers.vendor_schedule_closed_on(
        _entry(retires_after_days=-3), cfg, TODAY) is None


def test_a_missing_wind_down_defaults_to_zero_days():
    cfg = _cfg()
    entry = _entry()
    entry.pop('wind_down_days')
    closed = suppliers.vendor_schedule_closed_on(entry, cfg, TODAY)
    assert suppliers.vendor_wind_down_until(entry, cfg, TODAY) == closed
    assert suppliers.vendor_supplier_inactive_on(entry, cfg, TODAY) == \
        date.fromordinal(closed.toordinal() + 1)


def test_the_config_entry_is_found_by_code_or_by_name():
    cfg = _cfg()
    by_code = suppliers.vendor_config_entry(cfg, 'FRFP')
    by_name = suppliers.vendor_config_entry(cfg, None, 'FreshFields Produce')
    assert by_code is not None and by_code.get('retires_after_days') == 20
    assert by_name is by_code
    assert suppliers.vendor_config_entry(cfg, 'NOPE', 'Nobody') is None
    assert suppliers.vendor_config_entry(cfg) is None


def test_the_shipped_config_retires_exactly_one_dsd_vendor():
    """The retirement is a configured behaviour, not a default for every
    vendor: the dataclass catalogue carries it on FreshFields and nowhere else."""
    retiring = [v['name'] for v in Config().vendors.vendors
                if v.get('retires_after_days') is not None]
    assert retiring == ['FreshFields Produce'], retiring


# ---------------------------------------------------------------------------
# 2. advance_vendor_lifecycle — two stages, idempotent
# ---------------------------------------------------------------------------
class _Cursor:
    def __init__(self, db):
        self.db = db
        self._rows = []
        self.rowcount = 0

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        flat = ' '.join(sql.split())
        self.db.statements.append((flat, params))
        self._rows = []
        self.rowcount = 0
        if 'SELECT supplier_id::text, supplier_code, supplier_name, is_active' in flat:
            self._rows = [tuple(row) for row in self.db.suppliers]
        elif 'UPDATE inv.supplier_delivery_schedules' in flat:
            self.rowcount = self.db.close_schedules(params[0])
        elif 'UPDATE inv.suppliers' in flat:
            self.rowcount = self.db.retire_supplier(params[0])

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None


class _LifecycleDB:
    """The two tables the lifecycle touches, with the UPDATE predicates
    (`AND is_active`) actually enforced so idempotence is exercised."""

    def __init__(self, suppliers_rows, schedules=None):
        # [[supplier_id, code, name, is_active], ...]
        self.suppliers = [list(row) for row in suppliers_rows]
        self.schedules = dict(schedules or {})   # supplier_id -> int active rows
        self.statements = []
        self.commits = 0

    def cursor(self, *args, **kwargs):
        return _Cursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        pass

    def close_schedules(self, supplier_id):
        if self.schedules.get(supplier_id, 0) <= 0:
            return 0
        n = self.schedules[supplier_id]
        self.schedules[supplier_id] = 0
        return n

    def retire_supplier(self, supplier_id):
        for row in self.suppliers:
            if row[0] == supplier_id and row[3]:
                row[3] = False
                return 1
        return 0


SUPPLIER_ID = 'c5334b00-1722-408c-b339-d82fba56bf72'


def _db():
    return _LifecycleDB(
        [[SUPPLIER_ID, 'FRFP', 'FreshFields Produce', True],
         ['22222222-0000-0000-0000-000000000002', 'KEHE', 'KeHE Distributors', True]],
        schedules={SUPPLIER_ID: 12,
                   '22222222-0000-0000-0000-000000000002': 12})


def test_nothing_is_closed_before_the_retirement_day():
    db = _db()
    counts = suppliers.advance_vendor_lifecycle(
        db, _cfg(), datetime(2026, 12, 3, 23, 30),
        today=TODAY)     # day before closed (12-04)

    assert counts == {'schedules_closed': 0, 'suppliers_retired': 0}
    assert db.schedules[SUPPLIER_ID] == 12
    assert db.suppliers[0][3] is True


def test_the_schedule_closes_on_the_retirement_day_and_the_supplier_does_not():
    """Stage 1 only — the supplier stays active while its old schedule winds
    down, so `ordering` keeps treating its SKUs as DSD (one channel)."""
    db = _db()
    counts = suppliers.advance_vendor_lifecycle(
        db, _cfg(), datetime(2026, 12, 4, 23, 30), today=TODAY)

    assert counts == {'schedules_closed': 12, 'suppliers_retired': 0}
    assert db.schedules[SUPPLIER_ID] == 0
    assert db.suppliers[0][3] is True, (
        'the supplier went inactive with its wind-down still running — the '
        'warehouse would start ordering the same SKUs the old schedule is '
        'still delivering')
    # KEHE has no retirement config: its schedule is untouched.
    assert db.schedules['22222222-0000-0000-0000-000000000002'] == 12


def test_the_supplier_retires_the_day_after_the_wind_down_ends():
    """Wind-down runs through 2026-12-11; the supplier goes inactive 12-12."""
    db = _db()
    suppliers.advance_vendor_lifecycle(
        db, _cfg(), datetime(2026, 12, 11, 23, 30), today=TODAY)
    assert db.suppliers[0][3] is True, 'retired before its wind-down ended'

    counts = suppliers.advance_vendor_lifecycle(
        db, _cfg(), datetime(2026, 12, 12, 23, 30), today=TODAY)
    assert counts == {'schedules_closed': 0, 'suppliers_retired': 1}
    assert db.suppliers[0][3] is False


def test_the_lifecycle_is_idempotent_on_a_replayed_day():
    db = _db()
    first = suppliers.advance_vendor_lifecycle(
        db, _cfg(), datetime(2026, 12, 12, 23, 30), today=TODAY)
    second = suppliers.advance_vendor_lifecycle(
        db, _cfg(), datetime(2026, 12, 12, 23, 30), today=TODAY)
    third = suppliers.advance_vendor_lifecycle(
        db, _cfg(), datetime(2026, 12, 13, 23, 30), today=TODAY)

    assert first == {'schedules_closed': 12, 'suppliers_retired': 1}
    assert second == {'schedules_closed': 0, 'suppliers_retired': 0}
    assert third == {'schedules_closed': 0, 'suppliers_retired': 0}
    assert db.suppliers[0][3] is False


def test_a_vendor_already_inactive_is_never_revived():
    db = _LifecycleDB([[SUPPLIER_ID, 'FRFP', 'FreshFields Produce', False]],
                      schedules={SUPPLIER_ID: 0})
    counts = suppliers.advance_vendor_lifecycle(
        db, _cfg(), datetime(2026, 12, 20, 23, 30), today=TODAY)
    assert counts == {'schedules_closed': 0, 'suppliers_retired': 0}
    assert db.suppliers[0][3] is False
    assert not any('SET is_active = TRUE' in sql.upper() for sql, _ in db.statements)


def test_the_lifecycle_only_targets_dsd_vendors():
    """A warehouse vendor has no delivery schedule to close, and deactivating
    one would silently drop its short-ships from the receiving attribution."""
    src = inspect.getsource(suppliers.advance_vendor_lifecycle)
    assert "fulfillment_model = 'dsd'" in src


# ---------------------------------------------------------------------------
# 3. Seeding: the boot must not revive a retired vendor, nor re-point its SKUs
# ---------------------------------------------------------------------------
def test_the_seed_upsert_does_not_touch_is_active():
    """`seed_suppliers` runs on every container start. It used to set
    `is_active = TRUE` on conflict, which would undo every retirement."""
    src = inspect.getsource(suppliers.seed_suppliers)
    upsert = src[src.index('ON CONFLICT (supplier_name) DO UPDATE SET'):]
    assert 'is_active = TRUE' not in upsert, (
        'the seed upsert re-activates a retired vendor on the next boot')


def test_the_seed_returns_inactive_rows_so_the_incumbent_vendor_survives():
    """`seed_supplier_assignments` resolves a department's incumbent against
    the vendor list it is handed. A retired vendor missing from that list would
    have its departments re-drawn onto another vendor and every product
    re-pointed. The seed therefore hands back every row."""
    src = inspect.getsource(suppliers.seed_suppliers)
    assert 'fetch_suppliers(conn, include_inactive=True)' in src


def test_fetch_suppliers_is_active_only_by_default_and_opt_in_for_the_phase():
    sig = inspect.signature(suppliers.fetch_suppliers)
    assert sig.parameters['include_inactive'].default is False
    src = inspect.getsource(suppliers.fetch_suppliers)
    assert 'if include_inactive else' in src
    assert 'is_active' in src

    phase_src = inspect.getsource(gen_main._run_vendor_phase)
    assert 'include_inactive=True' in phase_src, (
        'the vendor phase cannot draw a wind-down drop without the retired '
        "vendor's row")


def test_the_vendor_phase_runs_the_lifecycle_before_the_drops():
    """The schedule must be closed BEFORE the day's drop, or the retirement day
    delivers against an active schedule and the wind-down measure starts a day
    late."""
    src = inspect.getsource(gen_main._run_vendor_phase)
    assert src.index('advance_vendor_lifecycle') < src.index('generate_dsd_deliveries')
