#!/usr/bin/env bash
# Assert that `python` is the CPython 3.11 that actions/setup-python should have
# provided, then build the job's virtualenv from it.
#
# WHY THIS EXISTS (t_e5f25a7c, run 711 / job 1914)
# -------------------------------------------------
# The runner image (docker.gitea.com/runner-images:ubuntu-latest) ships ONLY the
# system Python 3.12, and it is PEP 668 "externally managed". actions/setup-python@v5
# normally downloads CPython 3.11 from github.com/actions/python-versions, but on
# this act runner a failed download no longer errors the step — it silently leaves
# the system 3.12 as `python`, and the FIRST thing to notice is the next step's
# `pip install`, which dies with `error: externally-managed-environment` in a job
# that never collected a test. The red said nothing about the real cause.
#
# So this script is the explicit gate. If 3.11 did not materialise it fails HERE,
# with a message that names the interpreter and the setup step, instead of letting
# pip blame the environment one step later. It then builds `.venv` so every later
# `pip install`/`pytest` runs inside a virtualenv, where PEP 668 cannot apply —
# the system interpreter's packages are never touched.
#
# It expects actions/setup-python to have run first (it is the step that populates
# the tool cache / download). With a pre-seeded tool cache on the runner this is a
# zero-network local hit; see .github/CI-RUNNER.md.
set -euo pipefail

venv="${1:-.venv}"

raw="$(python --version 2>&1 || true)"
interp="$(command -v python 2>/dev/null || true)"
echo "python -> ${raw:-<no python on PATH>} (${interp:-<none>})"

case "$raw" in
  "Python 3.11."*) ;;
  *)
    # Fail the SETUP, not the next step. ::error:: makes this the annotation on
    # the run in the Gitea/Actions UI, so the red is attributed correctly.
    echo "::error title=Python 3.11 unavailable::actions/setup-python did not provide CPython 3.11 — 'python --version' is '${raw:-nothing}'. The 3.11 interpreter was neither in the runner's tool cache nor downloadable from github.com/actions/python-versions (transient network or a manifest miss). This is a RUNNER/SETUP failure, not a test failure; without this gate the next step's pip reported it as PEP 668 'externally-managed-environment' (t_e5f25a7c). Re-run the job: a transient fetch from github.com is the usual cause. If it recurs, see .github/CI-RUNNER.md §3 — pre-seeding the interpreter is NOT supported by this runner build (measured), so the gate is the remedy, not a cache."
    exit 1
    ;;
esac

# A virtualenv, so `pip install` can never hit the system Python's PEP 668 lock.
python -m venv "$venv" >/dev/null
"$venv/bin/python" -m pip install --quiet --upgrade pip
venv_bin="$(cd "$venv/bin" && pwd)"

# Put the venv FIRST on PATH for every later step, not just at the call sites
# that spell out `.venv/bin/python`. The suites shell out to bare `python3` —
# reconciliation-tests.sh and credential-gate-tests.sh both parse the workflow
# with PyYAML — and a subprocess inherits PATH, not the step's command line. With
# the deps installed only inside the venv those harnesses died on a bare
# `ModuleNotFoundError: yaml` that read as a test failure (t_e5f25a7c, job 1944).
if [ -n "${GITHUB_PATH:-}" ] && [ -f "${GITHUB_PATH}" ]; then
  printf '%s\n' "$venv_bin" >> "$GITHUB_PATH"
  echo "added $venv_bin to \$GITHUB_PATH (bare python/python3 now resolve to the venv)"
else
  echo "::warning title=Python 3.11 venv not on PATH::\$GITHUB_PATH is not set, so a step that shells out to bare python3 will get the system interpreter. The .venv/bin/python call sites still work (t_e5f25a7c)."
fi

echo "venv interpreter: $("$venv_bin/python" --version 2>&1) at $venv_bin/python"
