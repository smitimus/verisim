"""Structural check of the GitHub Actions workflows.

A workflow is only syntax-checked when GitHub runs it, so a typo in a job name or
a malformed `needs:` shows up as a red run rather than as a review comment. This
parses every workflow and asserts the shape the release contract depends on:

* the jobs exist and `publish` gates on both test jobs;
* every `run:` step is a mapping (not a bare string), which is what silently
  disables a step;
* the credential guard is present and is NOT gated on the secret being non-empty —
  the t_44f5663e regression, where a publish reported success while publishing
  nothing for three weeks;
* the release/host split is declared (t_e9b274b6, t_823eb90c): the gate receives
  PUBLISH_HERE (hold-only), a release held for GitHub becomes a notice that names
  GitHub as the only publisher and preaches no `PUBLISH_HERE=true` escape hatch, and
  the "not a release" notice does not fire on a release;
* a held release cannot REACH the credential or the push (t_c8e6edbe): every step in
  `publish` that logs in, builds, tags, pushes, verifies or spends DOCKER_* requires
  `steps.gate.outputs.publish == 'true'` — otherwise a Gitea release is red again at the
  credential guard, which is the step t_e9b274b6 moved it away from;
* no workflow carries a SECOND publish target (t_563c72f1): Docker Hub is the only
  target the release contract names, so a `REGISTRY_*` variable or a
  `docker/login-action` step pointing at ANY registry other than Docker Hub must not
  survive anywhere (ghcr.io and quay.io included — an "allowlist" of other hosts is
  a second target with a friendlier name).

Usage:  python tools/check_workflows.py [checkout]

`checkout` defaults to the tree this file lives in. On the command line it is read
from `sys.argv[1]` in the `__main__` block at the bottom — the ONLY place argv is
consulted, because this module is imported by the test suite, where argv belongs to
pytest and argv[1] is whatever path pytest was pointed at (t_a6ecb731). Code that
imports the module points it at a copy with `main(root)`.
"""
from __future__ import annotations

import pathlib
import re
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import _offline_deps  # noqa: E402  (needs the sys.path insert above)

# The DEFAULT repo root, derived from this file's location. sys.argv is NOT read at
# import time: this module is imported by the test suite, where sys.argv belongs to
# pytest and argv[1] is whatever path pytest was pointed at (t_a6ecb731, caught in
# CI), so a positional argument taken here would be pytest's. A command-line caller
# can still name a checkout — that is read in the `__main__` block, which an import
# never executes (t_c11a6bf3: the docstring promised it and argv was discarded, so a
# shell-level mutation probe against a copy printed THIS tree's verdict and exited 0).
CHECKOUT = pathlib.Path(__file__).resolve().parents[1]
WORKFLOWS = CHECKOUT / ".github" / "workflows"

# Every workflow must build-and-gate before it publishes.
REQUIRED_JOBS = ("test", "integration", "publish")


def main(root: pathlib.Path | str | None = None) -> int:
    # `root` exists so a caller can point the checker at a mutated copy (same shape
    # as tools/check_publish_tags.py::main): the test suite passes one positionally,
    # and the CLI passes sys.argv[1]. Production callers pass nothing and get the
    # checkout this file lives in.
    root = pathlib.Path(root) if root is not None else None
    workflows_dir = (root / ".github" / "workflows") if root is not None else WORKFLOWS
    # yaml is a declared dependency of this project (pyproject/requirements), so
    # CI has it; the offline helper only matters on hosts that cannot pip install.
    for archive in _offline_deps.archive_paths():
        if archive not in sys.path:
            sys.path.append(archive)
    import yaml  # noqa: PLC0415

    rc = 0
    files = sorted(workflows_dir.glob("*.yml")) + sorted(workflows_dir.glob("*.yaml"))
    if not files:
        print(f"no workflows under {workflows_dir}")
        return 2

    for path in files:
        name = path.name
        try:
            doc = yaml.safe_load(path.read_text())
        except Exception as exc:  # noqa: BLE001
            print(f"{name}: FAIL — does not parse: {exc}")
            rc = 1
            continue

        jobs = doc.get("jobs") or {}
        missing = [j for j in REQUIRED_JOBS if j not in jobs]
        if missing:
            print(f"{name}: FAIL — missing job(s) {missing}; has {sorted(jobs)}")
            rc = 1
            continue

        # publish must wait for both gates, or a red test can still ship.
        needs = jobs["publish"].get("needs")
        needs = [needs] if isinstance(needs, str) else list(needs or [])
        if not {"test", "integration"} <= set(needs):
            print(f"{name}: FAIL — publish.needs={needs}, must include test + integration")
            rc = 1
        else:
            print(f"{name}: OK — publish gated on {sorted(set(needs))}")

        # Steps must be mappings; a bare string step is ignored by Actions.
        for job_name, job in jobs.items():
            for step in job.get("steps") or []:
                if not isinstance(step, dict):
                    print(f"{name}: FAIL — {job_name} has a non-mapping step: {step!r}")
                    rc = 1

        # The credential guard: present, and NOT conditioned on the secret's value.
        publish_steps = jobs["publish"].get("steps") or []
        guard = next(
            (s for s in publish_steps
             if isinstance(s, dict) and "DOCKER_USERNAME" in str(s.get("run", ""))
             and "exit 1" in str(s.get("run", ""))),
            None,
        )
        if guard is None:
            print(f"{name}: FAIL — no credential guard in publish "
                  f"(a missing credential must fail the run)")
            rc = 1
        elif "DOCKER_USERNAME" in str(guard.get("if", "")):
            print(f"{name}: FAIL — the credential guard is gated on the secret's "
                  f"value: if: {guard.get('if')!r} — that is the t_44f5663e "
                  f"regression (green publish, nothing published)")
            rc = 1
        else:
            print(f"{name}: OK — credential guard present and not value-gated")

        # ── a held release must not REACH the credential or the push (t_c8e6edbe) ──
        # The check above only asserts the guard EXISTS and is not value-gated. Nothing
        # asserted that a `publish=false` decision actually skips the steps that spend
        # the credential or push the image. Drop `&& steps.gate.outputs.publish == 'true'`
        # from the guard and a Gitea release goes red again at the exact step
        # t_e9b274b6 moved it away from — with every check green, because the guard is
        # still present and still not value-gated. That is the card this closes.
        CREDENTIAL_OR_PUSH = (
            "docker/login-action",
            "docker/build-push-action",
            "docker/setup-buildx-action",
        )
        ungated = []
        for step in publish_steps:
            if not isinstance(step, dict):
                continue
            uses = str(step.get("uses") or "")
            run = str(step.get("run") or "")
            touches = (
                any(marker in uses for marker in CREDENTIAL_OR_PUSH)
                or "DOCKER_USERNAME" in run
                or "DOCKER_PASSWORD" in run
                or "compute-push-tags.sh" in run
                or "verify-release-published.sh" in run
                or "reclaim-runner-disk.sh" in run
            )
            if not touches:
                continue
            if "steps.gate.outputs.publish == 'true'" not in str(step.get("if") or ""):
                ungated.append(step.get("name") or uses or "<unnamed step>")
        if ungated:
            print(f"{name}: FAIL — these publish steps do not require "
                  f"`steps.gate.outputs.publish == 'true'`: {ungated}. A held release "
                  f"then runs them, and on the internal source the credential guard is "
                  f"the missing-credential red t_e9b274b6 removed (t_c8e6edbe).")
            rc = 1
        else:
            print(f"{name}: OK — every credential/push step requires the gate's publish decision")

        # ── ONE publish target: Docker Hub, and nothing else (t_563c72f1) ──────
        # The estate registry is LAN-only; every job runs on GitHub-hosted CI with
        # no self-hosted runner (t_523adf8d), so a step that authenticates to it or
        # a ref that names it can only time out — and it does so AFTER the Hub
        # push, which is the half-publish the credential gate exists to prevent.
        # The removal is only real if no workflow can act on it again, so this is
        # asserted over the whole file, including the job-level `env:` block.
        #
        # Comment lines are exempt: the workflow explains WHY the second registry
        # went away, and naming the variables it used is history, not wiring.
        #
        # The login-host list is Docker Hub and nothing else. It used to accept
        # ghcr.io/quay.io, which made "one publish target" false exactly where it
        # is doctrine: a gated `docker/login-action` to either host left this
        # check at rc 0 (review round 1 on t_563c72f1). A second registry is a
        # second registry whatever its name; if one is ever wanted, the contract
        # changes first and this list changes with it.
        second_registry = re.compile(r"REGISTRY_(?:NAME|IMAGE|USERNAME|PASSWORD)|vars\.REGISTRY_")
        text = path.read_text(encoding="utf-8")
        sr_hits = [
            f"{lineno}: {line.strip()}"
            for lineno, line in enumerate(text.splitlines(), 1)
            if second_registry.search(line) and not line.lstrip().startswith("#")
        ]
        for job_name, job in jobs.items():
            for step in job.get("steps") or []:
                if not isinstance(step, dict):
                    continue
                with_ = step.get("with") or {}
                if "login-action" in str(step.get("uses") or "") and "registry" in with_:
                    host = str(with_.get("registry") or "")
                    if host not in ("docker.io", "https://index.docker.io"):
                        sr_hits.append(f"job {job_name!r} logs in to registry {host!r}")
        if sr_hits:
            print(f"{name}: FAIL — this workflow still carries a second publish "
                  f"target. Docker Hub is the only target (t_563c72f1); the "
                  f"estate registry is unreachable from GitHub-hosted CI "
                  f"(t_523adf8d). Offending line(s): " + "; ".join(sr_hits))
            rc = 1
        else:
            print(f"{name}: OK — Docker Hub is the only publish target")

        # ── the release/host split is DECLARED, not left to a red job (t_e9b274b6) ──
        # Two hosts run this workflow and only GitHub publishes images. A release push on
        # the other host used to go red at the credential guard after every release — on
        # the source of truth, chasing a secret it will never have. `publish-gate.sh`
        # emits `publishes_elsewhere` and the job turns it into one notice naming GitHub
        # as the only publisher. Four ways to lose that, all silent without this check:
        #   * the gate stops receiving PUBLISH_HERE, so no host can declare an explicit
        #     hold;
        #   * the notice step disappears — a green hold with no explanation, which is
        #     the "green publish that published nothing" failure class wearing a
        #     different hat;
        #   * the notice stops naming GitHub as the only publisher (t_823eb90c) — a
        #     held release then reads like an accident rather than the retired path;
        #   * a step invites `PUBLISH_HERE=true` again — the escape hatch t_823eb90c
        #     retired (a non-GitHub host holds regardless, but the invitation must not
        #     come back);
        #   * the plain "held — not a release" notice starts firing on a release too,
        #     printing two contradictory lines about the same push.
        gate_step = next((s for s in publish_steps
                          if isinstance(s, dict) and s.get("id") == "gate"), None)
        if gate_step is None:
            print(f"{name}: FAIL — the publish job has no `id: gate` step, so no "
                  f"`steps.gate.outputs.*` consumer can ever be true (t_e9b274b6)")
            rc = 1
        elif "vars.PUBLISH_HERE" not in str(gate_step.get("env") or {}):
            print(f"{name}: FAIL — the gate step does not pass PUBLISH_HERE "
                  f"(${{{{ vars.PUBLISH_HERE }}}}); no host can then declare an "
                  f"explicit hold (t_823eb90c)")
            rc = 1
        else:
            print(f"{name}: OK — the gate step receives PUBLISH_HERE")

        elsewhere_notice = next(
            (s for s in publish_steps
             if isinstance(s, dict)
             and "publishes_elsewhere == 'true'" in str(s.get("if") or "")
             and "::notice" in str(s.get("run") or "")),
            None,
        )
        notice_run = str(elsewhere_notice.get("run") or "") if elsewhere_notice else ""
        if elsewhere_notice is None:
            print(f"{name}: FAIL — no publish step turns "
                  f"`steps.gate.outputs.publishes_elsewhere == 'true'` into a notice. "
                  f"A release held on Gitea then passes with no line saying GitHub is "
                  f"the only publisher — the t_e9b274b6 symptom with the red removed "
                  f"and nothing put in its place.")
            rc = 1
        elif "GitHub" not in notice_run or "only image publisher" not in notice_run:
            print(f"{name}: FAIL — the held-release notice does not name GitHub as the "
                  f"only image publisher (t_823eb90c). A held release then reads like an "
                  f"accident instead of the retired Gitea publish path.")
            rc = 1
        elif any(
            isinstance(s, dict)
            and ("Set the PUBLISH_HERE" in str(s.get("run") or "")
                 or "PUBLISH_HERE repository variable to 'true'" in str(s.get("run") or ""))
            for s in publish_steps
        ):
            print(f"{name}: FAIL — a publish step still invites the "
                  f"`PUBLISH_HERE=true` escape hatch. That path was retired "
                  f"(t_823eb90c): only GitHub publishes, and a non-GitHub host holds "
                  f"regardless of the variable.")
            rc = 1
        else:
            print(f"{name}: OK — a held release names GitHub as the only publisher and "
                  f"invites no PUBLISH_HERE escape hatch")

        held = next((s for s in publish_steps
                     if isinstance(s, dict) and "Publishing held" in str(s.get("name") or "")),
                    None)
        if held is not None and "publishes_elsewhere" not in str(held.get("if") or ""):
            print(f"{name}: FAIL — the `Publishing held — not a release` notice also "
                  f"fires on a release held for the mirror (its `if:` does not exclude "
                  f"publishes_elsewhere), so the log carries two contradictory lines "
                  f"about one push (t_e9b274b6)")
            rc = 1
        elif held is not None:
            print(f"{name}: OK — the not-a-release notice does not fire on a release")

        # ── the standalone-image job must not run on pull requests ──────────
        # t_19eb986e: a ~1 GB image plus a multi-GB buildx builder state, per run,
        # on the ONE 40 G act-runner volume that the blocking `test` job shares
        # with a monitoring stack. A card branch pushes several times per PR, and
        # `publish` builds its own image anyway — so a pull-request build is disk
        # churn against the gate, not coverage.
        integration_if = str(jobs["integration"].get("if") or "")
        if "pull_request" not in integration_if:
            print(f"{name}: FAIL — jobs.integration has no `if:` excluding pull "
                  f"requests (if: {integration_if!r}); every PR push then pays "
                  f"~1 GB image + builder state on the gate's runner (t_19eb986e)")
            rc = 1
        else:
            print(f"{name}: OK — the image job is gated off pull requests")

        # ── no step may hard-code the loopback address of the smoke container ──
        # On the self-hosted act runner the job runs INSIDE a container with the
        # host's docker socket, so `-p 8010:8000` publishes on the runner host and
        # `localhost:8010` from the job is the job itself: measured "connection
        # refused" every time, and the step burned its full 180 s while the image
        # was healthy (t_19eb986e). The smoke step resolves an address and exports
        # it; every later step must read that variable.
        #
        # Only step BODIES and inputs are inspected — the prose above these steps
        # has to be free to name the address it is warning about.
        run_bodies = [str(s.get("run") or "") for s in jobs["integration"].get("steps") or []]
        with_values = " ".join(str(v) for s in jobs["integration"].get("steps") or []
                               for v in (s.get("with") or {}).values())
        if any("://localhost:" in body for body in run_bodies):
            print(f"{name}: FAIL — an integration step hard-codes a `localhost` URL. "
                  f"On the act runner that address is the job container, not the "
                  f"published port (t_19eb986e). Export it from the smoke step.")
            rc = 1
        elif not any("API_BASE_URL=" in body for body in run_bodies):
            print(f"{name}: FAIL — no integration step exports an *_API_BASE_URL "
                  f"for the container's API; the smoke step owns the address "
                  f"(t_19eb986e)")
            rc = 1
        else:
            print(f"{name}: OK — the API address is resolved once and exported")

        # A tar round-trip is a second full copy of the image on the runner root.
        if "type=docker,dest=" in with_values:
            print(f"{name}: FAIL — the image build writes a tar via "
                  f"`outputs: type=docker,dest=…` and reloads it; use `load: true` "
                  f"(t_19eb986e)")
            rc = 1

        # ── every image build reclaims the runner's disk FIRST (t_66c9f612) ──
        # bench/108 has ONE 40 G volume for the act runner AND the monitoring pane.
        # A push runs two workflows, each loading a ~1 GB image into the daemon, so
        # a grocery build followed by a gas-station build on the same push ran out
        # of room at the buildx export — twice — and the gas-station job never
        # reached its contract suite (run 243 / jobs 635 + 641). The reclaim step
        # runs before buildx creates its builder and is the only thing that makes
        # the second build in a push window start from the first one's disk.
        RECLAIM = ".github/scripts/reclaim-runner-disk.sh"
        for job_name, job in sorted(jobs.items()):
            steps = job.get("steps") or []
            buildx_at = [i for i, s in enumerate(steps)
                         if isinstance(s, dict) and "setup-buildx-action" in str(s.get("uses") or "")]
            if not buildx_at:
                continue
            before_at = [i for i, s in enumerate(steps)
                         if RECLAIM in str((s or {}).get("run") or "")
                         and " before" in str((s or {}).get("run") or "")]
            if not before_at or before_at[0] > buildx_at[0]:
                print(f"{name}: FAIL — job {job_name!r} sets up buildx without first "
                      f"reclaiming the runner's disk ({RECLAIM} before); the second "
                      f"image build in a push window then runs out of room "
                      f"(t_66c9f612)")
                rc = 1
            else:
                print(f"{name}: OK — {job_name} reclaims the runner's disk before buildx")

        # ── and the image job must leave the runner as it found it ──
        # The smoke container's postgres data dir is an ANONYMOUS volume; `docker rm
        # -f` without -v leaves ~900 MB behind on every torn-down run (measured on
        # bench/108), and the loaded image itself survives until the next prune.
        always_runs = [str(s.get("run") or "") for s in (jobs["integration"].get("steps") or [])
                       if isinstance(s, dict) and "always()" in str(s.get("if") or "")]
        if any(re.search(r"docker rm -f [^\s-]", r) for r in always_runs):
            print(f"{name}: FAIL — the smoke teardown uses `docker rm -f` without -v, "
                  f"so its anonymous postgres volume survives the run (~900 MB per "
                  f"torn-down run on bench/108, t_66c9f612)")
            rc = 1
        elif not any("docker rm -fv" in r for r in always_runs):
            print(f"{name}: FAIL — no `if: always()` step removes the smoke container "
                  f"with its data volume (`docker rm -fv …`)")
            rc = 1
        else:
            print(f"{name}: OK — the teardown removes the smoke container and its volume")
        if not any(f"{RECLAIM} after" in r for r in always_runs):
            print(f"{name}: FAIL — no `if: always()` step runs `{RECLAIM} after`; the "
                  f"loaded image and the job's builder are left on the runner "
                  f"(t_66c9f612)")
            rc = 1
        else:
            print(f"{name}: OK — the job reclaims its own image and builder at the end")

    # ── every industry that ships an image has a workflow that builds it ─────
    # `support/standalone/Dockerfile` existed for months beside two siblings that
    # each had a workflow, and NOTHING built it: no smoke test, no contract suite,
    # no publish. That is how a support route could 500 on a real data dir and
    # still reach main green (t_72ed75f4). The rule is derived from the checkout
    # rather than from a hard-coded list, so a fourth industry inherits it the day
    # its Dockerfile lands.
    checkout = root if root is not None else CHECKOUT
    dockerfiles = sorted(checkout.glob("*/standalone/Dockerfile"))
    texts = {p.name: p.read_text(encoding="utf-8") for p in files}

    for dockerfile in dockerfiles:
        rel = dockerfile.relative_to(checkout).as_posix()
        builders = sorted(n for n, text in texts.items() if rel in text)
        if not builders:
            print(f"{rel}: FAIL — no workflow builds this image. Every industry with "
                  f"a standalone Dockerfile needs a workflow that builds it, smoke-"
                  f"tests the container and runs its API contract suite: without one "
                  f"a broken image reaches main green (t_72ed75f4).")
            rc = 1
        else:
            print(f"{rel}: OK — built by {builders}")

    # The other direction: a buildx step whose `file:` nobody ships fails at
    # `docker build`, deep inside an image job, which reads as a code fault. The
    # step is identified by `docker/build-push-action` rather than by the value's
    # extension — a `file:` on a build-push step IS a Dockerfile by definition, and
    # keying on the suffix is how a typo'd name slips through.
    for path in files:
        doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        for job_name, job in (doc.get("jobs") or {}).items():
            for step in job.get("steps") or []:
                if not isinstance(step, dict):
                    continue
                if "build-push-action" not in str(step.get("uses") or ""):
                    continue
                ref = str((step.get("with") or {}).get("file") or "")
                if not ref:
                    continue
                if not (checkout / ref).exists():
                    print(f"{path.name}: FAIL — job {job_name!r} builds {ref!r}, which "
                          f"does not exist in the checkout")
                    rc = 1

    # ── the Python toolchain is a venv built from an asserted 3.11 (t_e5f25a7c) ─
    # The runner image ships ONLY the system Python 3.12, which is PEP 668
    # "externally managed". A setup-python@v5 3.11 download that silently failed
    # left 3.12 as `python`, and the NEXT step's `pip install` died with
    # `error: externally-managed-environment` in a job that never collected a test
    # (run 711 / job 1914). Two invariants now hold in every job that runs Python:
    # the interpreter is asserted to be 3.11 by the shared gate script (which fails
    # the SETUP step, named, if the download is unavailable), and every pip/pytest
    # call runs inside `.venv` so the system interpreter's lock can never be the
    # first error and its packages are never touched.
    SETUP_GATE = ".github/scripts/setup-python311.sh"
    gate_script = checkout / SETUP_GATE
    gate_referenced = False
    for path in files:
        doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        for job_name, job in (doc.get("jobs") or {}).items():
            steps = [s for s in (job.get("steps") or []) if isinstance(s, dict)]
            bodies = [str(s.get("run") or "") for s in steps]
            wants_python = any(
                ("pip install" in b or "pytest" in b or "python tools/" in b)
                for b in bodies
            )
            if not wants_python:
                continue

            if not any(SETUP_GATE in b for b in bodies):
                print(f"{path.name}: FAIL — job {job_name!r} runs Python but never "
                      f"invokes {SETUP_GATE}; a silent setup-python 3.11 miss then "
                      f"surfaces as a pip PEP 668 error in a job that never runs a "
                      f"test (t_e5f25a7c)")
                rc = 1
            else:
                gate_referenced = True

            pins = [
                str((s.get("with") or {}).get("python-version") or "").strip().strip("'\"")
                for s in steps
                if "setup-python" in str(s.get("uses") or "")
            ]
            if "3.11" not in pins:
                print(f"{path.name}: FAIL — job {job_name!r} does not pin "
                      f"python-version '3.11' on actions/setup-python (got {pins})")
                rc = 1

            for body in bodies:
                for line in body.splitlines():
                    stripped = line.strip()
                    if not stripped or stripped.startswith("#"):
                        continue
                    if "--break-system-packages" in stripped:
                        print(f"{path.name}: FAIL — job {job_name!r} widens the "
                              f"system Python with --break-system-packages; install "
                              f"into .venv instead (t_e5f25a7c)")
                        rc = 1
                        continue
                    if "pip install" in stripped and ".venv/bin/python -m pip" not in stripped:
                        print(f"{path.name}: FAIL — job {job_name!r} runs a bare "
                              f"`pip install` outside .venv: {stripped!r} (t_e5f25a7c)")
                        rc = 1
                    if ("-m pytest" in stripped or "python tools/" in stripped) \
                            and ".venv/bin/python" not in stripped:
                        print(f"{path.name}: FAIL — job {job_name!r} runs the system "
                              f"interpreter instead of .venv/bin/python: {stripped!r} "
                              f"(t_e5f25a7c)")
                        rc = 1

    if gate_referenced and not gate_script.exists():
        print(f"{SETUP_GATE}: FAIL — the workflows invoke the shared Python 3.11 "
              f"assertion/venv gate, but the script is missing (t_e5f25a7c)")
        rc = 1
    elif gate_script.exists():
        body = gate_script.read_text(encoding="utf-8")
        # The venv must go on PATH, not only into `.venv/bin/python …` call sites.
        # The suite shells out to `python3` (reconciliation-tests.sh parses the
        # workflow with PyYAML, credential-gate-tests.sh does the same), and a
        # subprocess inherits PATH, not the step's command line — so with the deps
        # installed only inside the venv those harnesses fail with a bare
        # `ModuleNotFoundError: yaml` that reads as a broken test (t_e5f25a7c,
        # gas-station job 1944).
        if "GITHUB_PATH" not in body:
            print(f"{SETUP_GATE}: FAIL — the gate builds .venv but never puts it on "
                  f"$GITHUB_PATH, so a step that shells out to bare `python3` gets "
                  f"the system interpreter without the job's dependencies "
                  f"(t_e5f25a7c)")
            rc = 1
        # The whole point of the gate: fail the SETUP step with a named ::error::.
        if 'echo "::error' not in body:
            print(f"{SETUP_GATE}: FAIL — the gate fails without an ::error:: "
                  f"annotation, so a missing 3.11 is not attributed to the setup "
                  f"step (t_e5f25a7c)")
            rc = 1

    return rc


if __name__ == "__main__":
    # The shell contract is `python tools/check_workflows.py [checkout]`. argv is
    # read HERE and nowhere else: the test suite imports this module, and that never
    # executes this block, so pytest's own argv can never become a root (t_a6ecb731).
    # Discarding argv (t_c11a6bf3) made a shell-level mutation probe measure THIS
    # checkout while its caller believed it had measured the copy — and exit 0.
    raise SystemExit(main(pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else None))
