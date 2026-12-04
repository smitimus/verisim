"""
The backfill pass fails itself when it leaves a broken loyalty ledger
(t_b7250ae4).

The card: a 30-day backfill left ~300 members' first priced ledger row anchored
outside their opening `bonus` row on both slots, and nothing in the generator
noticed — the seam was found days later by a data-lab card that thought to
measure it. `verify_raw_vs_source` cannot see it (the EDW mirrors a broken
source faithfully) and the dbt guard only fires once data-lab's test runs.

So `main.run_backfill` now ends by asking the HARNESS's own predicate (HARD-42,
HARD-43 — loaded by id from `tests/cross_schema_integrity.py`, never copied) and
FAILS THE PASS on a non-zero count.

What these tests pin, DB-free:

* the guard executes each assertion's SQL verbatim, so a re-based assertion
  re-bases the guard in the same commit and the two can never drift;
* a non-zero count raises `BackfillIntegrityError` carrying the counts and a
  sample of offending rows, and logs them;
* the guard cannot return "clean" when it cannot run — an unknown assertion id
  or an unloadable spec raises instead of comparing nothing (the t_f75fda11
  defect class);
* `run_backfill` calls it, and does so AFTER it has returned the generator to
  realtime (raising before that transition would wedge the pass instead of
  reporting it).

The real-database half — a clean pass logging the verdict, and a pass that
leaves a seam raising the error — is proven on a throwaway data dir in
`EVIDENCE-t_b7250ae4.md`; a fake cursor can only echo this file's arithmetic.
"""
import inspect
import logging

import pytest

import grocery.generator.integrity as integrity
import grocery.generator.main as gen_main
from grocery.generator.tests.cross_schema_integrity import ASSERTIONS

BY_ID = {a.id: a for a in ASSERTIONS}


# ---------------------------------------------------------------------------
# A cursor that answers the guard's two statements per assertion
# ---------------------------------------------------------------------------

class _GuardCursor:
    def __init__(self, db):
        self._db = db
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql, params=None):
        self._db.executed.append(sql)
        assertion_id = next(
            (aid for aid, spec in BY_ID.items() if spec.sql.strip() in sql), None)
        if assertion_id is None:
            raise AssertionError(f'guard ran SQL that is not an assertion: {sql}')
        if sql.lstrip().lower().startswith('select count(*)'):
            count = self._db.counts.get(assertion_id, 0)
            self._rows = [(count,)]
        else:
            self._rows = [('pt-1', assertion_id, 1)] * self._db.sample_rows

    def fetchone(self):
        return self._rows[0]

    def fetchall(self):
        return list(self._rows)


class _GuardDB:
    def __init__(self, counts=None, sample_rows=2):
        self.counts = dict(counts or {})
        self.sample_rows = sample_rows
        self.executed = []

    def cursor(self, *args, **kwargs):
        return _GuardCursor(self)

    def commit(self):
        pass


@pytest.fixture(autouse=True)
def _fresh_spec_cache(monkeypatch):
    """Each case starts from an unloaded spec, so the loader runs for real."""
    monkeypatch.setattr(integrity, '_specs', None)


# ---------------------------------------------------------------------------
# The predicate is the harness's
# ---------------------------------------------------------------------------

def test_the_guard_runs_each_harness_assertion_verbatim():
    """A copy of the SQL here would be the drift the module exists to prevent."""
    db = _GuardDB()
    integrity.pass_end_verdict(db)

    for assertion_id in integrity.BACKFILL_GUARD_IDS:
        sql = BY_ID[assertion_id].sql
        assert any(sql.strip() in stmt for stmt in db.executed), (
            f'{assertion_id} was not run from the harness spec — the guard '
            'has its own copy of the predicate')


def test_the_guard_checks_hard42_and_hard43_by_default():
    assert set(integrity.BACKFILL_GUARD_IDS) == {'HARD-42', 'HARD-43'}


# ---------------------------------------------------------------------------
# Zero passes, non-zero fails the pass
# ---------------------------------------------------------------------------

def test_a_zero_verdict_passes_and_is_logged(caplog):
    db = _GuardDB()
    with caplog.at_level(logging.INFO, logger=integrity.log.name):
        verdict = integrity.require_clean_pass(db)

    assert verdict == {'HARD-42': 0, 'HARD-43': 0}
    assert any('Backfill pass verified' in r.message and 'HARD-42 0' in r.message
               for r in caplog.records)


def test_a_non_zero_count_fails_the_pass(caplog):
    """The card's defect, at the guard's boundary: 3 offenders must raise."""
    db = _GuardDB(counts={'HARD-43': 3})
    with caplog.at_level(logging.ERROR, logger=integrity.log.name):
        with pytest.raises(integrity.BackfillIntegrityError) as excinfo:
            integrity.require_clean_pass(db)

    assert excinfo.value.counts == {'HARD-42': 0, 'HARD-43': 3}
    assert 'HARD-43=3' in str(excinfo.value)
    assert excinfo.value.samples.get('HARD-43'), 'no sample rows travelled with the error'
    assert any(r.levelno == logging.ERROR and 'HARD-43=3' in r.getMessage()
               for r in caplog.records)
    # ... and it does not stop at the first failing assertion's sibling: both
    # were measured, so the log states the whole verdict.
    assert any('HARD-42=0' in r.getMessage() for r in caplog.records)


def test_a_small_count_still_fails_the_pass():
    """No threshold: one offending row is a broken chain."""
    with pytest.raises(integrity.BackfillIntegrityError):
        integrity.require_clean_pass(_GuardDB(counts={'HARD-42': 1}))


# ---------------------------------------------------------------------------
# A guard that cannot run must say so
# ---------------------------------------------------------------------------

def test_an_unknown_assertion_id_fails_the_pass():
    db = _GuardDB()
    with pytest.raises(integrity.BackfillIntegrityError) as excinfo:
        integrity.pass_end_verdict(db, assertion_ids=('HARD-42', 'HARD-99'))

    assert 'HARD-99' in str(excinfo.value)
    assert 'cannot run' in str(excinfo.value)


def test_a_trailing_semicolon_in_a_spec_cannot_break_the_guard(monkeypatch):
    """The guard embeds the spec's SELECT as a subquery; a `;` would end the
    statement early and turn a clean pass into an error."""
    from dataclasses import replace

    spec = BY_ID['HARD-43']
    monkeypatch.setattr(integrity, '_specs',
                        {'HARD-43': replace(spec, sql=spec.sql.strip() + ';')})
    db = _GuardDB()
    integrity.pass_end_verdict(db, assertion_ids=('HARD-43',))
    assert not db.executed[0].rstrip().endswith(';')


def test_an_unloadable_spec_fails_the_pass(monkeypatch, tmp_path):
    monkeypatch.setattr(integrity, '_SPEC_PATH', str(tmp_path / 'missing.py'))
    with pytest.raises(integrity.BackfillIntegrityError) as excinfo:
        integrity.require_clean_pass(_GuardDB())

    assert 'cannot run' in str(excinfo.value)


# ---------------------------------------------------------------------------
# Wiring: run_backfill runs it, and only once it is back in realtime
# ---------------------------------------------------------------------------

def _run_backfill_source():
    return inspect.getsource(gen_main.run_backfill)


def test_run_backfill_calls_the_guard():
    assert 'integrity.require_clean_pass(conn)' in _run_backfill_source(), (
        'run_backfill no longer asserts its own ledger — a broken chain goes '
        'back to being found by a downstream card, if at all')


def test_the_guard_runs_after_the_transition_back_to_realtime():
    """Order is load-bearing: before the transition a failure re-enters the
    pass forever with the range exhausted, which is a wedge, not a report."""
    src = _run_backfill_source()
    transition = src.index("SET mode = 'realtime'")
    guard = src.index('integrity.require_clean_pass(conn)')
    assert transition < guard, (
        'the guard runs before run_backfill returns the generator to realtime: '
        'a failure there re-enters run_backfill on every tick')

    # ... and after the settle it is judging: a guard ahead of the re-derivation
    # would measure the chain the pass has not written yet.
    settle = src.index('settle_loyalty_ledger')
    assert settle < guard


def test_the_guard_is_the_last_thing_the_pass_does():
    """Nothing may write between the settled ledger and the verdict."""
    src = _run_backfill_source()
    guard = src.index('integrity.require_clean_pass(conn)')
    tail = src[guard:]
    for later in ('backfill_customers', 'record_stats', 'settle_loyalty_ledger'):
        assert later not in tail, f'{later} runs after the integrity guard'
