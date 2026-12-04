"""
The backfill pass's own integrity guard (t_b7250ae4).

A backfill pass is the one moment the generator is alone with the loyalty
ledger: it has just re-derived the chain (`pos.settle_loyalty_ledger`) and is
about to hand the data dir back to realtime. Until this module existed nothing
asked whether the chain it just wrote is the chain the harness describes, so a
pass could leave ~300 members' first priced row anchored outside their opening
`bonus` row and the first process to notice was a downstream data-lab card that
thought to measure it. `verify_raw_vs_source` cannot see it — the EDW mirrors a
broken source faithfully — and the dbt guard only fires once data-lab's test
runs.

Two properties are deliberate, and both are the point of the module:

* **The predicate is the HARNESS's.** `require_clean_pass` loads
  `tests/cross_schema_integrity.py` — the shipped file the committed
  `sql/check_cross_schema_integrity.sql` is generated from — and runs that
  assertion's SQL by id. Re-basing an assertion therefore re-bases this guard in
  the same commit, whether the form is the absolute chain or the retention-floor
  step; a second copy of the SQL here is exactly how the two would drift.
* **It cannot pass silently when it cannot run.** An assertion id that is not in
  the spec, or a spec that cannot be loaded, raises. A guard that answers "no
  offenders" because it compared nothing is the t_f75fda11 defect class.
"""
from __future__ import annotations

import importlib.util
import logging
import os
import sys
from typing import Any, Dict, List, Sequence, Tuple

log = logging.getLogger(__name__)

#: What a backfill pass must leave holding. Both assertions are about the
#: loyalty ledger because that is the one structure a pass re-derives wholesale:
#: HARD-42 checks `balance_after` against the member's own chain, HARD-43 that
#: `pos.loyalty_members.points_balance` is that chain's end.
BACKFILL_GUARD_IDS: Tuple[str, ...] = ('HARD-42', 'HARD-43')

#: How many offending rows travel with the error, for the log line. The COUNT is
#: always exact; the sample exists so the first reader of the log can look one
#: member up without re-running anything.
SAMPLE_ROWS = 5

_SPEC_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                          'tests', 'cross_schema_integrity.py')
_specs: Dict[str, Any] | None = None


class BackfillIntegrityError(RuntimeError):
    """A backfill pass left the database failing one of its own assertions.

    Raised *after* the pass has returned the generator to realtime: retrying a
    settled ledger cannot repair it, and raising before the transition would
    re-enter `run_backfill` on every tick with the mode still `backfill`, i.e.
    a silent wedge instead of a reported failure.
    """

    def __init__(self, message: str, counts: Dict[str, int] | None = None,
                 samples: Dict[str, List[tuple]] | None = None):
        super().__init__(message)
        self.counts = dict(counts or {})
        self.samples = dict(samples or {})


def _assertions() -> Dict[str, Any]:
    """`{assertion_id: AssertionSpec}` from the shipped harness spec."""
    global _specs
    if _specs is None:
        name = 'grocery_cross_schema_integrity_spec'
        spec = importlib.util.spec_from_file_location(name, _SPEC_PATH)
        if spec is None or spec.loader is None:
            raise BackfillIntegrityError(
                f'the backfill integrity guard cannot run: {_SPEC_PATH} is '
                'not loadable')
        module = importlib.util.module_from_spec(spec)
        # Registered BEFORE it runs: the spec's `from __future__ import
        # annotations` turns its dataclass fields into strings, and dataclasses
        # resolves those through sys.modules[cls.__module__].
        sys.modules[name] = module
        try:
            spec.loader.exec_module(module)
            _specs = {a.id: a for a in module.ASSERTIONS}
        except Exception as exc:                      # noqa: BLE001
            sys.modules.pop(name, None)
            raise BackfillIntegrityError(
                f'the backfill integrity guard cannot run: {_SPEC_PATH} could '
                f'not be loaded ({exc.__class__.__name__}: {exc})') from exc
    return _specs


def _count_and_sample(conn, sql: str) -> Tuple[int, List[tuple]]:
    """`(offenders, up to SAMPLE_ROWS of them)` for one assertion's SELECT."""
    body = sql.strip()
    if body.endswith(';'):
        body = body[:-1]
    with conn.cursor() as cur:
        cur.execute(f'SELECT count(*) FROM (\n{body}\n) AS offenders')
        count = int(cur.fetchone()[0])
        if not count:
            return 0, []
        cur.execute(f'SELECT * FROM (\n{body}\n) AS offenders LIMIT {SAMPLE_ROWS:d}')
        return count, list(cur.fetchall() or [])


def pass_end_verdict(conn, assertion_ids: Sequence[str] = BACKFILL_GUARD_IDS
                     ) -> Dict[str, int]:
    """`{assertion_id: offender_count}` — the pass-end check, without raising."""
    specs = _assertions()
    counts: Dict[str, int] = {}
    samples: Dict[str, List[tuple]] = {}
    for assertion_id in assertion_ids:
        spec = specs.get(assertion_id)
        if spec is None:
            raise BackfillIntegrityError(
                f'the backfill integrity guard cannot run: {assertion_id} is '
                f'not an assertion in {_SPEC_PATH}')
        counts[assertion_id], rows = _count_and_sample(conn, spec.sql)
        if rows:
            samples[assertion_id] = rows
    if any(counts.values()):
        raise BackfillIntegrityError(
            'backfill pass failed the integrity guard: '
            + ', '.join(f'{k}={v}' for k, v in counts.items()),
            counts=counts, samples=samples)
    return counts


def require_clean_pass(conn, assertion_ids: Sequence[str] = BACKFILL_GUARD_IDS
                       ) -> Dict[str, int]:
    """Assert the pass left a ledger its own chain describes; raise if not.

    Called at the very end of `main.run_backfill`. On success the verdict is
    logged at INFO (so a clean pass is a measurement, not an absence of noise);
    on failure the counts and a few offending rows are logged at ERROR and
    `BackfillIntegrityError` is raised.
    """
    try:
        counts = pass_end_verdict(conn, assertion_ids)
    except BackfillIntegrityError as exc:
        log.error('%s — sample offending rows: %s', exc,
                  getattr(exc, 'samples', {}) or 'none')
        raise
    log.info('Backfill pass verified: %s — 0 offenders.',
             ', '.join(f'{aid} 0' for aid in counts))
    return counts
