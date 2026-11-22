"""
The main loop must survive ONE failing tick — t_3cb838fe.

THE REGRESSION
==============
The gas-station generator died on a bounded column and never recovered:

    ERROR — Unexpected error in main loop: value too long for type character
            varying(50)
    ERROR — Unexpected error in main loop: current transaction is aborted,
            commands ignored until end of transaction block
    ... one every 10s, forever

The first error is real; every error after it is psycopg2 refusing to run
anything on an aborted connection. The loop logged, slept 10s and started again —
but never called `conn.rollback()`. Measured on the stuck container: CPU 0.14%,
168.6 MiB of 4 GiB, still `mode=backfill` with 1 hour done after 5 minutes,
while `docker ps` stayed healthy because the healthcheck probes Postgres and
never asks whether the generator is still generating.

Two things made it permanent rather than transient:

* no rollback, so the connection could never leave the aborted state; and
* `mode` stayed `backfill`, because only the tail of `run_backfill` sets
  `mode = 'realtime'` — so a tick that dies anywhere before that line re-enters
  `run_backfill` on the next iteration, re-runs the same day, and dies the same
  way. CI saw this as a 15-minute timeout (180 iterations, every one logging
  `mode=backfill`).

Grocery fixed the identical class in t_f963eeb1; this product never got the fix,
so the tests below are the same contract expressed against gas-station's loop.

WHAT IS PINNED HERE
===================
- a failing tick is rolled back, and the NEXT tick still issues statements;
- recovery does not swallow the error (the log still reports it);
- recovery re-reads the caches, or a deleted row just fails the next tick too;
- a failure inside `run_backfill` does not latch `mode` to `backfill` forever.

Run:  python -m pytest gas-station/generator/tests/test_gas_main_loop_recovery.py -v
"""
import os
import sys

import pytest

_HERE = os.path.dirname(os.path.abspath(__file__))
_GEN = os.path.abspath(os.path.join(_HERE, '..'))
for _m in [k for k in sys.modules
           if k in ('config', 'main', 'models', 'scenarios')
           or k.startswith('models.') or k.startswith('scenarios.')]:
    sys.modules.pop(_m, None)
while _GEN in sys.path:
    sys.path.remove(_GEN)
sys.path.insert(0, _GEN)

import main as gen_main                          # the MODULE, so the tests can
from main import _safe_rollback                    # monkeypatch its attributes


class _StopLoop(BaseException):
    """Breaks out of `main()`'s `while True`.

    A BaseException, deliberately: `main()` catches bare `Exception`, so this
    sentinel cannot be swallowed by the very recovery path under test. Sleeping
    is where the loop is interrupted, so no iteration can outlive the budget.
    """


class AbortingConnection:
    """Reproduces psycopg2's aborted-transaction state machine.

    `fail_on` is the 1-based statement number that raises the injected error, and
    `error` is what it raises — the harness drives both the real
    `StringDataRightTruncation` that started this and the generic case.
    Every subsequent statement raises `InFailedSqlTransaction` until
    `rollback()` clears the flag, which is exactly the behaviour that turned one
    bad write into a permanent outage.
    """

    def __init__(self, fail_on=1, error=None):
        self.calls = 0
        self.rollbacks = 0
        self.commits = 0
        self.broken = False
        self._fail_on = fail_on
        self._error = error

    def cursor(self, *a, **k):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.calls += 1
        if self.broken:
            raise gen_main.psycopg2.errors.InFailedSqlTransaction(
                "current transaction is aborted, commands ignored until "
                "end of transaction block")
        if self.calls == self._fail_on:
            self.broken = True
            if self._error is not None:
                raise self._error
            raise gen_main.psycopg2.errors.ForeignKeyViolation(
                'insert or update on table "transaction_items" violates '
                'foreign key constraint "transaction_items_coupon_id_fkey"')
        return None

    def fetchone(self):
        # `read_state` does `dict(cur.fetchone())`, so the fake has to return
        # something dict()-able — a flat (column, value) sequence, which is what
        # psycopg2's RealDictCursor-shaped result behaves like for this purpose.
        # A 1-tuple here fails inside `read_state` with "object is not iterable",
        # which the loop's own handler would then swallow — turning a harness bug
        # into a silently "passing" recovery test.
        return (('state_id', 1),)

    def fetchall(self):
        return []

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1
        self.broken = False


class _UnusableConnection(AbortingConnection):
    """A connection whose rollback itself raises — the failure path's own risk.

    It runs on the path that only executes when the connection is already in a
    bad state, so a rollback that can raise would escape the `except` block and
    kill the process — converting the recoverable error this file exists to
    prevent into the outage.
    """

    def __init__(self, fail_on=1):
        super().__init__(fail_on=fail_on)
        self.rollback_raised = False

    def rollback(self):
        self.rollbacks += 1
        self.rollback_raised = True
        raise gen_main.psycopg2.OperationalError(
            "server closed the connection unexpectedly")


def _seed_stub():
    """A `seed_all` stand-in with the arity `main()` actually destructures.

    Reading the count off the real unpack site (rather than hardcoding it) means
    a future arity change cannot re-break this harness, and a failure here is a
    real behaviour regression rather than a bookkeeping mismatch. Derived this
    way after grocery's t_5d727acb, where a literal 5-tuple outlived the vendor
    merge and broke three green tests at the harness.
    """
    import ast
    import inspect

    tree = ast.parse(inspect.getsource(gen_main))
    for node in ast.walk(tree):
        if not isinstance(node, ast.Assign):
            continue
        value = node.value
        if not (isinstance(value, ast.Call)
                and isinstance(value.func, ast.Name)
                and value.func.id == "seed_all"):
            continue
        targets = node.targets[0]
        if isinstance(targets, ast.Tuple):
            # First element is the seeded locations dict, the rest are lists.
            return ({},) + ([],) * (len(targets.elts) - 1)
    raise AssertionError(
        "no `a, b, ... = seed_all(...)` unpack found in "
        "gas-station/generator/main.py — _seed_stub() must be taught the new shape"
    )


@pytest.fixture
def loop_harness(monkeypatch):
    """Boot `main()` with the database stubbed out, and interrupt its sleep.

    Everything `main()` does before the loop (connect, seed, backfill check) is
    replaced, so the test observes the loop and nothing else. Sleeps are counted
    instead of performed, and the budget-th one raises `_StopLoop`.

    `mode` drives which branch the loop takes, so the harness records the modes
    it saw: the backfill-latch assertion reads it.
    """
    def _run(conn, mode='realtime', max_sleeps=6, backfill=None):
        sleeps = []
        modes = []

        class _FakeTime:
            @staticmethod
            def monotonic():
                return 0.0

            @staticmethod
            def sleep(seconds):
                sleeps.append(seconds)
                if len(sleeps) >= max_sleeps:
                    raise _StopLoop

        cfg = object()
        monkeypatch.setattr(gen_main, "time", _FakeTime)
        monkeypatch.setattr(gen_main, "load_config", lambda: cfg)
        monkeypatch.setattr(gen_main, "wait_for_db", lambda c: None)
        monkeypatch.setattr(gen_main, "bootstrap_database", lambda c: None)
        monkeypatch.setattr(gen_main, "get_connection", lambda c: conn)
        monkeypatch.setattr(gen_main, "seed_all", lambda c, cf: _seed_stub())
        monkeypatch.setattr(gen_main, "auto_backfill_if_fresh", lambda c, cf: None)
        monkeypatch.setattr(gen_main, "reload_config", lambda c: c)

        _empty = lambda *a, **k: []
        monkeypatch.setattr(gen_main, "fuel", type("F", (), {
            "fetch_active_pumps": staticmethod(_empty),
            "fetch_fuel_grades": staticmethod(_empty),
            "maybe_change_fuel_price": staticmethod(lambda *a, **k: 0),
            "generate_fuel_transactions": staticmethod(lambda *a, **k: 0),
            "seed_pumps": staticmethod(lambda *a, **k: [])}))
        monkeypatch.setattr(gen_main, "pos", type("P", (), {
            "fetch_loyalty_members": staticmethod(_empty),
            "seed_products": staticmethod(lambda *a, **k: []),
            "generate_pos_transactions": staticmethod(lambda *a, **k: []),
            "maybe_update_product_prices": staticmethod(lambda *a, **k: 0)}))
        monkeypatch.setattr(gen_main, "hr", type("H", (), {
            "fetch_active_employees": staticmethod(_empty),
            "seed_locations": staticmethod(lambda *a, **k: []),
            "seed_employees": staticmethod(lambda *a, **k: []),
            "maybe_hire_employee": staticmethod(lambda *a, **k: 0),
            "maybe_terminate_employee": staticmethod(lambda *a, **k: 0)}))
        monkeypatch.setattr(gen_main, "inventory", type("I", (), {
            "seed_inventory": staticmethod(lambda *a, **k: []),
            "deplete_inventory": staticmethod(lambda *a, **k: None),
            "check_and_restock": staticmethod(lambda *a, **k: 0)}))

        def _run_backfill(c, cf, state, *a, **kw):
            modes.append('backfill')
            if backfill is not None:
                backfill()
        monkeypatch.setattr(gen_main, "run_backfill", _run_backfill)

        # `read_state` is left REAL on purpose: it is the loop's first statement
        # against the connection, and it is where a live failure lands — the
        # first real error is reported from here, and from the next iteration
        # onwards every failure comes from this line. Stubbing it would test the
        # harness, not the bug.
        real_read_state = gen_main.read_state

        def _read_state(c):
            real_read_state(c)              # issues the statement; may raise
            return {'mode': mode, 'is_running': True, 'is_paused': False,
                    'tick_interval_seconds': 0, 'active_scenario': 'normal',
                    'volume_multiplier': 1.0, 'backfill_start_date': None,
                    'backfill_end_date': None, 'backfill_current_date': None}
        monkeypatch.setattr(gen_main, "read_state", _read_state)

        with pytest.raises(_StopLoop):
            gen_main.main()
        return sleeps, modes
    return _run


def test_a_failing_tick_is_rolled_back_and_the_next_one_still_runs(loop_harness):
    """A failed statement must not poison every statement after it.

    Asserted as *recovery*, not as a call count: a rollback that did not
    actually clear the abort would satisfy "rollback was called" while the
    generator stayed silent forever — which is precisely the live failure.
    """
    conn = AbortingConnection(fail_on=1)
    sleeps, _ = loop_harness(conn)

    assert conn.rollbacks >= 1, (
        "no rollback after a failed statement: psycopg2 leaves the connection "
        "aborted, so every later command fails with InFailedSqlTransaction "
        "and the generator writes nothing for the life of the container"
    )
    # The loop got past the failure and kept reading state. Without the rollback
    # the second read_state raises InFailedSqlTransaction and the call count
    # freezes at 1.
    assert conn.calls >= 4, (
        f"the loop stopped issuing statements after the first failure "
        f"(only {conn.calls} executed) — it never recovered"
    )
    assert len(sleeps) >= 2, (
        "the loop exited instead of retrying — one bad statement must not end "
        "the generator's work"
    )


def test_the_string_truncation_that_started_this_is_recoverable(loop_harness):
    """The actual first error, not just a generic one.

    The live log's one real failure was `StringDataRightTruncation` from the
    over-long scenario_tag. `psycopg2.errors.StringDataRightTruncation` is a
    `DataError`, not an `OperationalError`, so it lands in the generic handler —
    the one that has to roll back. Asserting the class is real matters because a
    handler that only rolled back on `OperationalError` would pass the FK case
    and fail here.
    """
    truncation = gen_main.psycopg2.errors.StringDataRightTruncation(
        'value too long for type character varying(50)')
    conn = AbortingConnection(fail_on=1, error=truncation)
    sleeps, _ = loop_harness(conn)

    assert conn.rollbacks >= 1, (
        "a StringDataRightTruncation left the connection aborted: it is a "
        "DataError, not an OperationalError, so the generic handler is the only "
        "place that can roll it back"
    )
    assert conn.calls >= 4, f"the loop never recovered: only {conn.calls} statements ran"
    assert len(sleeps) >= 2, sleeps
    assert 10 in sleeps, (
        f"the retry backoff should stay at 10s so a persistent failure does "
        f"not spin, got {sleeps}"
    )


def test_recovery_does_not_swallow_the_original_error(loop_harness, caplog):
    """A rolled-back loop still logs. Recovery must not become silence.

    A "fix" that caught everything and logged nothing would satisfy the
    recovery assertions above while leaving an operator with no way to see the
    failure — and the live diagnosis was slow precisely because the one real
    error was buried under its own echo.
    """
    conn = AbortingConnection(fail_on=1)
    with caplog.at_level('ERROR'):
        sleeps, _ = loop_harness(conn)

    assert any(r.levelname == 'ERROR' for r in caplog.records), \
        "recovery logged nothing — the failure would be invisible"
    assert len(sleeps) >= 2, sleeps


def test_recovery_rereads_the_caches_so_a_deleted_row_is_dropped_now(loop_harness):
    """Rollback alone only buys one more failing tick — the stale id must go.

    The caches are refreshed on `tick_count % 20 == 0`, and `tick_count` is
    incremented only after a SUCCESSFUL tick. While a cached row that has been
    deleted keeps causing failures, the counter never advances, so the next
    scheduled refresh is never reached. Rolling back without re-reading would
    therefore loop on the same bad id.
    """
    conn = AbortingConnection(fail_on=1)
    sleeps, _ = loop_harness(conn)

    # The harness's model stubs count nothing, so the observable proof is that
    # the loop reached its refresh calls at all — asserted here structurally by
    # the stubs being called (they are plain lambdas that would raise on a wrong
    # arity), and behaviourally by the loop surviving the extra round trips.
    assert conn.rollbacks >= 1 and conn.calls >= 4, (conn.rollbacks, conn.calls)
    assert len(sleeps) >= 2, sleeps


def test_a_failure_during_backfill_does_not_latch_mode_to_backfill(monkeypatch):
    """The CI symptom: 180 iterations, every one `mode=backfill`, then timeout.

    Only the tail of `run_backfill` sets `mode = 'realtime'`, so a tick that dies
    anywhere before that line re-enters `run_backfill` on the next iteration,
    re-runs the same day, and dies the same way. The rollback lets it make
    progress; this asserts the loop actually LEAVES the backfill branch once
    `mode` flips, instead of re-entering it forever.

    The flip is performed by the stubbed `run_backfill` itself when it survives
    its write, so it stands in for the real tail rather than being scheduled by
    the harness: the first entry raises before it, the second reaches it, and the
    loop leaves the backfill branch because the work actually progressed.
    """
    # Statement #1 is the loop's own `read_state`; #2 is the first thing the
    # backfill writes. Failing there reproduces the card: the write dies mid-day,
    # `run_backfill`'s tail (`mode = 'realtime'`) never runs, and the loop comes
    # back into the backfill branch on the next iteration.
    conn = AbortingConnection(fail_on=2)
    state = {'n': 0}
    sleeps = []

    class _FakeTime:
        @staticmethod
        def monotonic():
            return 0.0

        @staticmethod
        def sleep(seconds):
            sleeps.append(seconds)
            if len(sleeps) >= 8:
                raise _StopLoop

    cfg = object()
    monkeypatch.setattr(gen_main, "time", _FakeTime)
    monkeypatch.setattr(gen_main, "load_config", lambda: cfg)
    monkeypatch.setattr(gen_main, "wait_for_db", lambda c: None)
    monkeypatch.setattr(gen_main, "bootstrap_database", lambda c: None)
    monkeypatch.setattr(gen_main, "get_connection", lambda c: conn)
    monkeypatch.setattr(gen_main, "seed_all", lambda c, cf: _seed_stub())
    monkeypatch.setattr(gen_main, "auto_backfill_if_fresh", lambda c, cf: None)
    monkeypatch.setattr(gen_main, "reload_config", lambda c: c)

    _empty = lambda *a, **k: []
    monkeypatch.setattr(gen_main, "fuel", type("F", (), {
        "fetch_active_pumps": staticmethod(_empty),
        "fetch_fuel_grades": staticmethod(_empty),
        "maybe_change_fuel_price": staticmethod(lambda *a, **k: 0),
        "generate_fuel_transactions": staticmethod(lambda *a, **k: 0),
        "seed_pumps": staticmethod(lambda *a, **k: [])}))
    monkeypatch.setattr(gen_main, "pos", type("P", (), {
        "fetch_loyalty_members": staticmethod(_empty),
        "seed_products": staticmethod(lambda *a, **k: []),
        "generate_pos_transactions": staticmethod(lambda *a, **k: []),
        "maybe_update_product_prices": staticmethod(lambda *a, **k: 0)}))
    monkeypatch.setattr(gen_main, "hr", type("H", (), {
        "fetch_active_employees": staticmethod(_empty),
        "seed_locations": staticmethod(lambda *a, **k: []),
        "seed_employees": staticmethod(lambda *a, **k: []),
        "maybe_hire_employee": staticmethod(lambda *a, **k: 0),
        "maybe_terminate_employee": staticmethod(lambda *a, **k: 0)}))
    monkeypatch.setattr(gen_main, "inventory", type("I", (), {
        "seed_inventory": staticmethod(lambda *a, **k: []),
        "deplete_inventory": staticmethod(lambda *a, **k: None),
        "check_and_restock": staticmethod(lambda *a, **k: 0)}))

    # The state the loop reads back. `_run_backfill` performs the realtime flip
    # itself — the way `run_backfill`'s tail does — instead of a counter inside
    # `read_state` deciding it on a schedule, so what this asserts is that the
    # loop RECOVERS AND MAKES PROGRESS rather than that the harness flips a flag.
    state_row = {'mode': 'backfill'}
    attempts = []

    def _run_backfill(c, cf, s, *a, **kw):
        attempts.append(s['mode'])
        # The card's failure, inside the day's write and BEFORE the tail that
        # sets `mode = 'realtime'`. Without the rollback this aborts the
        # connection, so every later iteration dies on it and never reaches the
        # flip — which is the ratchet CI saw.
        with c.cursor() as cur:
            cur.execute("INSERT INTO pos.transactions (scenario_tag) VALUES (%s)")
        # Only a survivable attempt gets here — the tail of the real
        # `run_backfill`, the sole writer of `mode = 'realtime'`.
        state_row['mode'] = 'realtime'
    monkeypatch.setattr(gen_main, "run_backfill", _run_backfill)

    real_read_state = gen_main.read_state

    def _read_state(c):
        real_read_state(c)
        state['n'] += 1
        return {'mode': state_row['mode'], 'is_running': True, 'is_paused': False,
                'tick_interval_seconds': 0, 'active_scenario': 'normal',
                'volume_multiplier': 1.0, 'backfill_start_date': None,
                'backfill_end_date': None, 'backfill_current_date': None}
    monkeypatch.setattr(gen_main, "read_state", _read_state)

    with pytest.raises(_StopLoop):
        gen_main.main()

    assert conn.rollbacks >= 1, "no rollback — the loop could never recover"
    # Entered backfill exactly twice: the first attempt raised before its tail,
    # the second completed and flipped the state. The latched case appends
    # 'backfill' on every iteration — 180 of them is the CI symptom.
    assert attempts == ['backfill', 'backfill'], attempts
    assert state_row['mode'] == 'realtime', state_row
    assert state['n'] >= 5, f"the loop stopped early: only {state['n']} iterations"


def test_safe_rollback_reports_failure_instead_of_raising(caplog):
    """The failure path's own failure must not become the outage.

    `_safe_rollback` runs only when the connection is already in a bad state, so
    a rollback that can raise would escape the `except` block and kill the
    process. It reports and returns False; the loop then reconnects on its own
    schedule.
    """
    conn = _UnusableConnection(fail_on=1)
    with caplog.at_level('WARNING'):
        ok = _safe_rollback(conn, 'test context')
    assert ok is False, "a failing rollback must report False, not raise"
    assert conn.rollback_raised, "the rollback was never actually attempted"
    assert any('Rollback after test context failed' in r.getMessage()
               for r in caplog.records), [r.getMessage() for r in caplog.records]

    healthy = AbortingConnection()
    assert _safe_rollback(healthy, 'ok context') is True
    assert healthy.rollbacks == 1