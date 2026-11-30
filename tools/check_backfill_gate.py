"""Pin the CI backfill gate's release condition (t_4bb9593e).

The integration job builds the standalone image, smoke-tests it, then — before the
API contract suite — waits for the container's first-boot 30-day backfill. That
wait is load-bearing: the suite compares row counts between two calls, so starting
it on a database that is still being written turns pagination into a flake.

It used to release on `mode=realtime || mode=stopped` alone, and `stopped` is also
what a container reports BEFORE its backfill thread starts — `schema.sql` seeds
`control.generator_state.mode` as `stopped`, and /health answers ~6 s after
`docker run`. Measured in job 1870 (run 696): released at 09:32:21 with
`pos.transactions=0`; the suite then spent 283 s instead of 78 s waiting for the
backfill it had just paused. A green contract job is only evidence if the
generator was live when it started.

So the decision now lives in `.github/scripts/backfill-gate.sh`, and this checker
pins it two ways:

* it EXECUTES the script over a truth table — release requires a mode that is out
  of backfill AND a non-zero row count, and `stopped` with zero rows must keep
  waiting (the exact shape that was wrong);
* it reads the grocery workflow and asserts the step delegates to the script with
  both values, so the condition cannot drift back to an inline mode-only test.

Usage:  python tools/check_backfill_gate.py
        (exit 0 clean, 1 problems found — the same shape as check_workflows.py;
        the checkout is derived from this file's location, and the test suite
        passes `main(root=...)` to audit a mutated copy)
"""
from __future__ import annotations

import pathlib
import re
import subprocess
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import _offline_deps  # noqa: E402  (needs the sys.path insert above)

# Derived from this file's location, never from sys.argv: this module is imported
# by the test suite, where argv[1] belongs to pytest (t_a6ecb731).
CHECKOUT = pathlib.Path(__file__).resolve().parents[1]
GATE_REL = ".github/scripts/backfill-gate.sh"
WORKFLOW_REL = ".github/workflows/verisim-grocery.yml"
STEP_NAME = "Wait for the initial 30-day backfill to finish"

# The script's contract, as a table. (mode, rows, must_release, why)
GATE_CASES: tuple[tuple[str, str, bool, str], ...] = (
    ("realtime", "105432", True, "the settled case: out of backfill, data written"),
    ("stopped", "10031", True,
     "a generator stopped on purpose AFTER it ran — the case the stopped branch exists for"),
    ("stopped", "0", False,
     "t_4bb9593e: the not-yet-started container (schema seeds mode=stopped, pos=0)"),
    ("stopped", "", False, "status answered but the canary route did not"),
    ("stopped", "unknown", False, "a JSON parse miss is not a row count"),
    ("stopped", "-1", False, "a negative total is not a row count"),
    ("stopped", "1", True, "one row is already evidence the generator ran"),
    ("backfill", "250000", False,
     "rows are moving -- only a mode change says the backfill finished"),
    ("backfill", "0", False, "still seeding"),
    ("realtime", "0", False, "realtime with nothing written cannot run a contract suite"),
    ("", "", False, "the API did not answer at all"),
    ("unknown", "5000", False, "an unrecognised mode is not 'out of backfill'"),
)


def check_gate(gate: pathlib.Path) -> list[str]:
    """Execute the real script for every row of the table; return the failures."""
    problems: list[str] = []
    if not gate.is_file():
        return [f"{GATE_REL}: missing — the workflow's wait step delegates to it"]
    for mode, rows, must_release, why in GATE_CASES:
        proc = subprocess.run(
            ["bash", str(gate), mode, rows], capture_output=True, text=True,
        )
        released = proc.returncode == 0
        expected_rc = 0 if must_release else 1
        if released != must_release or proc.returncode != expected_rc:
            problems.append(
                f"{GATE_REL}: mode={mode!r} rows={rows!r} -> rc={proc.returncode} "
                f"({proc.stdout.strip() or proc.stderr.strip() or 'no output'}); "
                f"expected rc={expected_rc} because {why}"
            )
        elif not proc.stdout.strip():
            problems.append(
                f"{GATE_REL}: mode={mode!r} rows={rows!r} decided silently — "
                f"the job log must say which condition failed"
            )
    # An incomplete call is a workflow fault, not a poll: it must not read as
    # "settled" even though one argument was supplied.
    for argv in (["realtime"], ["realtime", "10", "extra"]):
        proc = subprocess.run(["bash", str(gate), *argv], capture_output=True, text=True)
        if proc.returncode == 0:
            problems.append(
                f"{GATE_REL}: {argv} released (rc=0); the script takes exactly "
                f"<mode> <rows> and a misuse must not count as a decision"
            )
    return problems


def _step_body(workflow: pathlib.Path) -> tuple[str | None, str | None]:
    """(body, problem) for the backfill-wait step of the integration job."""
    for archive in _offline_deps.archive_paths():
        if archive not in sys.path:
            sys.path.append(archive)
    import yaml  # noqa: PLC0415

    if not workflow.is_file():
        return None, f"{WORKFLOW_REL}: missing"
    doc = yaml.safe_load(workflow.read_text(encoding="utf-8")) or {}
    steps = (doc.get("jobs") or {}).get("integration", {}).get("steps") or []
    step = next((s for s in steps
                 if isinstance(s, dict) and str(s.get("name") or "") == STEP_NAME), None)
    if step is None:
        return None, (f"{WORKFLOW_REL}: no integration step named {STEP_NAME!r} — the "
                      f"gate this checker pins is gone")
    return str(step.get("run") or ""), None


def check_workflow(workflow: pathlib.Path) -> list[str]:
    """The wait step must delegate both values to the gate script."""
    body, problem = _step_body(workflow)
    if body is None:
        return [problem or f"{WORKFLOW_REL}: no run body for {STEP_NAME!r}"]
    problems: list[str] = []
    if GATE_REL.rsplit("/", 1)[-1] not in body:
        problems.append(
            f"{WORKFLOW_REL}: {STEP_NAME!r} does not delegate to {GATE_REL}; an "
            f"inline release condition is how mode=stopped+0 rows shipped (t_4bb9593e)"
        )
    elif not re.search(r'"\$GATE"\s+"\$MODE"\s+"\$TOTAL"', body):
        problems.append(
            f"{WORKFLOW_REL}: {STEP_NAME!r} does not pass BOTH the mode and the row "
            f'count ("$GATE" "$MODE" "$TOTAL"); a mode alone is not evidence the '
            f"generator ran (t_4bb9593e)"
        )
    if "pos/transactions" not in body:
        problems.append(
            f"{WORKFLOW_REL}: {STEP_NAME!r} does not read the canary row count "
            f"(pos/transactions), so it has no evidence the generator ran"
        )
    # The historical shape, verbatim. Keeping it out is the point of the checker.
    if re.search(r'=\s*"stopped"\s*\]\s*;?\s*then', body):
        problems.append(
            f"{WORKFLOW_REL}: {STEP_NAME!r} still releases on mode=stopped alone — "
            f"that is the t_4bb9593e defect (a pre-bootstrap container reports it)"
        )
    # Every `exit 0` in the step must be the gate's decision, not a second opinion.
    lines = body.splitlines()
    for i, line in enumerate(lines):
        if not re.match(r"\s*exit 0\s*$", line):
            continue
        context = " ".join(lines[max(0, i - 1):i + 1])
        if 'GATE' not in context and "backfill-gate.sh" not in context:
            problems.append(
                f"{WORKFLOW_REL}: an `exit 0` in {STEP_NAME!r} is not guarded by the "
                f"gate script — the release decision must be the script's"
            )
    return problems


def main(root: pathlib.Path | None = None) -> int:
    # `root` exists so a test can point the checker at a mutated copy, the same
    # shape as tools/check_workflows.py::main.
    checkout = root if root is not None else CHECKOUT
    rc = 0

    problems = check_gate(checkout / GATE_REL)
    if problems:
        rc = 1
        for p in problems:
            print(f"FAIL — {p}")
    else:
        print(f"{GATE_REL}: OK — {len(GATE_CASES)} release/keep-waiting cases hold")

    problems = check_workflow(checkout / WORKFLOW_REL)
    if problems:
        rc = 1
        for p in problems:
            print(f"FAIL — {p}")
    else:
        print(f"{WORKFLOW_REL}: OK — {STEP_NAME!r} delegates mode + rows to the gate")

    return rc


if __name__ == "__main__":
    # No argv: the checkout is derived from this file's location (t_a6ecb731).
    # A mutated copy is handed to `main(root=...)` by the test suite, never by a
    # positional argument.
    raise SystemExit(main())
