"""Tests for the build/config consistency checkers in tools/.

The checkers exist to catch failures that are silent by construction — a build
script that exits 0 while writing the wrong file, a config that has quietly forked
into two copies. A checker nobody has watched fail is a checker that does not
work, so each one gets a case that must fail and a case that must pass.

The config cases copy the repo into tmp_path first: the checkers read a checkout
from disk, so a fixture that mutated the repo would be testing the wrong thing
(and would leave a stale config.yaml behind for the next run).

Run:  python -m pytest gas-station/generator/tests/test_build_checks.py -v
"""
import importlib.util
import os
import pathlib
import re
import shlex
import shutil
import subprocess
import sys

import pytest
import yaml

REPO = pathlib.Path(__file__).resolve().parents[3]
TOOLS = REPO / "tools"

# The checkers read: each industry's generator + config, plus base/api/main.py.
INDUSTRIES = ("grocery", "gas-station", "support")


def _load(name):
    """Import a tools/ module by path (tools/ is not a package)."""
    sys.path.insert(0, str(TOOLS))
    try:
        spec = importlib.util.spec_from_file_location(f"_t_{name}", TOOLS / f"{name}.py")
        assert spec is not None and spec.loader is not None, f"cannot load tools/{name}.py"
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        sys.path.remove(str(TOOLS))


def _mini_tree(tmp_path: pathlib.Path, name: str) -> pathlib.Path:
    """A checkout copy holding everything check_configs.py reads.

    `.venv` is the CI job's virtualenv (built inside the checkout by
    `.github/scripts/setup-python311.sh`), never repo content. It must NOT be
    copied: this helper is called once per teeth case (~30x per suite run) and
    the gas-station job now installs streamlit/pandas/plotly there for the UI
    `/health` contract test (t_892482aa) — a ~600 MB venv copied 20+ times into
    `tmp_path` filled the act runner's shared 40 G volume and turned every
    later test into `OSError: [Errno 28] No space left on device` (run 760,
    job 3238). `.pytest_cache` is likewise runtime state, not source.
    """
    tree = tmp_path / name
    shutil.copytree(REPO, tree, ignore=shutil.ignore_patterns(
        "__pycache__", "*.pyc", ".git", ".venv", ".pytest_cache",
    ))
    assert all((tree / i / "generator" / "schema.sql").exists() for i in INDUSTRIES)
    return tree


def test_mini_tree_does_not_copy_the_ci_virtualenv(tmp_path):
    """The repo-copy fixture must never drag `.venv` into `tmp_path` (t_892482aa).

    In CI `setup-python311.sh` builds `.venv` inside the checkout, so a
    `copytree(REPO, …)` that forgets to ignore it copies the whole venv for
    every teeth case — ~600 MB each once streamlit/pandas/plotly are installed
    for `test_gas_ui_health_contract.py`. That exhausted the runner's disk on
    run 760 (job 3238: 25 failed + 55 errors, all `Errno 28`). Deleting
    `.venv` from the ignore list reproduces the failure.
    """
    tree = _mini_tree(tmp_path, "repo_mini_ignore")
    assert not (tree / ".venv").exists(), (
        "_mini_tree copied the CI virtualenv — 30+ repo copies will exhaust "
        "the runner's tmp/disk (t_892482aa)")
    assert not (tree / ".git").exists()
    assert not (tree / ".pytest_cache").exists()


# ── check_configs ────────────────────────────────────────────────────────────

def test_config_check_passes_on_the_repo():
    """The real tree has exactly one config per industry and they all load."""
    check_configs = _load("check_configs")
    assert check_configs.run(REPO) == 0, "check_configs failed on a clean checkout"


def test_config_check_fails_when_a_second_config_appears(tmp_path):
    """RED: re-introduce the orphan copy and the gate must fail.

    This is the regression that motivated the check — grocery's
    standalone/config.yaml drifted 117 lines behind config.yaml while the
    published image kept shipping it, and nothing noticed.
    """
    tree = _mini_tree(tmp_path, "repo")
    check_configs = _load("check_configs")

    # The clean tree must pass, or the failing assertion below proves nothing.
    assert check_configs.run(tree) == 0

    stale = tree / "grocery" / "standalone" / "config.yaml"
    stale.parent.mkdir(parents=True, exist_ok=True)
    stale.write_text((tree / "grocery" / "config.yaml").read_text())

    assert check_configs.run(tree) > 0, "a second config.yaml must fail the check"


def test_config_check_fails_when_the_shipped_copy_is_stale(tmp_path):
    """RED: the exact historical failure — a *stale* second copy, not a clone.

    A byte-identical copy is benign only by accident. The real regression is a
    copy that has fallen behind, so this plants one missing keys the
    authoritative config has.
    """
    tree = _mini_tree(tmp_path, "repo_stale")
    check_configs = _load("check_configs")
    assert check_configs.run(tree) == 0

    stale = tree / "grocery" / "standalone" / "config.yaml"
    stale.parent.mkdir(parents=True, exist_ok=True)
    authoritative = (tree / "grocery" / "config.yaml").read_text()
    # Chop the tail: lose the pricing/inventory/weather blocks.
    stale.write_text("\n".join(authoritative.splitlines()[:120]) + "\n")

    assert check_configs.run(tree) > 0, "a stale second config.yaml must fail the check"


def test_config_check_fails_on_an_unknown_config_key(tmp_path):
    """A config the generator will reject must fail here too.

    The generator rejects unknown keys (t_6081478a), so a typo'd config kills the
    generator on its first tick. Catching it here means the failure names the file
    before an image is built.
    """
    tree = _mini_tree(tmp_path, "repo_typo")
    check_configs = _load("check_configs")

    cfg_path = tree / "gas-station" / "config.yaml"
    cfg_path.write_text(cfg_path.read_text() + "\nvolumes:\n  not_a_real_key: 3\n")

    assert check_configs.run(tree) > 0, "an unknown config key must fail the check"


def test_config_check_fails_when_a_config_is_missing(tmp_path):
    """An industry with no config at all is a failure, not a skip."""
    tree = _mini_tree(tmp_path, "repo_missing")
    check_configs = _load("check_configs")
    (tree / "gas-station" / "config.yaml").unlink()
    assert check_configs.run(tree) > 0, "a missing config.yaml must fail the check"


# ── gen_api_docs ─────────────────────────────────────────────────────────────

def _api_docs_tree(tmp_path, name="repo_api_docs"):
    """A checkout holding exactly what `tools/gen_api_docs.py` reads.

    The config cases copy the whole repo because the checker walks every industry's
    generator; this one touches one source file, three strip scripts and three
    generated docs, so the fixture builds those instead of dragging the tree along
    twice.
    """
    tree = tmp_path / name
    for rel in ("base/api/main.py",
                "tools/gen_api_docs.py",
                "grocery/standalone/strip_gas_station.py",
                "gas-station/standalone/strip_grocery.py",
                "support/standalone/strip_support.py",
                "grocery/generator/docs/api_routes.md",
                "gas-station/generator/docs/api_routes.md",
                "support/generator/docs/api_routes.md"):
        dest = tree / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO / rel, dest)
    return tree


def test_generated_api_docs_match_the_served_routes():
    """The committed route docs are exactly what the strip scripts produce today.

    AGENTS.md's endpoint table documented twelve paths that no image has ever served
    — `/grocery/transactions`, `/grocery/supply-chain/orders`, `/grocery/employees`
    and friends, all of which answer 404 (t_f0e9c805) — because it was typed by hand
    and nothing compared it with the build product. The table is generated now, and
    this is the gate: add, rename or re-section a route without regenerating and the
    blocking `test` job fails instead of letting the doc rot.
    """
    gen = _load("gen_api_docs")
    assert gen.main(REPO, ["--industry", "all", "--check"]) == 0


def test_api_doc_gate_has_teeth(tmp_path, capsys):
    """RED, in both directions: a new route, and a hand-edited doc, must fail.

    A gate nobody has watched fail is a gate that does not work. The two directions
    are separate mistakes — a route added without regenerating is caught only by
    regenerating, while a table edited by hand is caught only by comparing — so both
    are exercised here.
    """
    gen = _load("gen_api_docs")
    tree = _api_docs_tree(tmp_path)
    assert gen.main(tree, ["--industry", "grocery", "--check"]) == 0, \
        "the unmutated copy must pass, or the failures below prove nothing"
    capsys.readouterr()

    # 1. a route the committed doc has never seen
    api = tree / "base" / "api" / "main.py"
    source = api.read_text()
    marker = '@app.get("/{industry}/status", tags=["Status"])'
    assert source.count(marker) == 1, "the /{industry}/status decorator moved; retarget this mutation"
    api.write_text(source.replace(marker, (
        '@app.get("/{industry}/brand-new", tags=["Status"])\n'
        'def brand_new(industry: str):\n'
        '    return {}\n\n'
        + marker)))
    assert gen.main(tree, ["--industry", "grocery", "--check"]) == 1, \
        "a route absent from the documented table must fail the check"
    out, err = capsys.readouterr()
    assert "brand-new" in out + err, out + err
    assert "STALE" in err, err

    # 2. the table edited by hand — the shape this card exists to stop
    tree2 = _api_docs_tree(tmp_path, "repo_api_docs_edited")
    doc = tree2 / "grocery/generator/docs/api_routes.md"
    row = "| GET | `/{industry}/pos/transactions` |"
    body = doc.read_text()
    assert row in body, "the transactions row moved; retarget this mutation"
    doc.write_text("\n".join(line for line in body.splitlines() if not line.startswith(row)) + "\n")
    assert gen.main(tree2, ["--industry", "grocery", "--check"]) == 1, \
        "a hand-deleted row must fail the check"
    out, err = capsys.readouterr()
    assert "pos/transactions" in out, out


# ── the other checkers, on the real tree ─────────────────────────────────────

def test_strip_scripts_keep_only_their_own_industry():
    """Each strip script keeps its routes, drops the others', and parses.

    The import half of the check needs fastapi, which the generator test job
    does not install — so the checker skips that half when the dependencies are
    absent, and this asserts the parts that always run: that the scripts exist,
    that their output parses, and that the kept route set is exactly right. A
    wrong route set fails here regardless of what is installed.
    """
    check_strip = _load("check_strip_scripts")
    assert check_strip.main() == 0


def test_api_schema_agreement_holds():
    """No route queries a table that no schema.sql creates, and no shared route
    projects a column an industry's schema.sql does not declare."""
    check = _load("check_api_schema_agreement")
    assert check.main() == 0


def test_api_schema_agreement_audits_the_shared_routes_it_was_written_for():
    """The column half must actually examine the routes of t_04e1e8be.

    That defect was invisible to the table half: `inv.receipts` and `inv.products`
    exist in every `schema.sql`, but `inv.receipts.load_id` and
    `inv.products.supplier_id` exist only in grocery's — so the two shared routes
    500'd `42703` on a gas-station data dir while the union table check passed.
    The audit skips a route whose SQL branches per industry or gates on a relation
    probe, and a skip rule that widened to cover these two would quietly restore
    exactly that blindness. So the routes are named, and gas-station must be one
    of the industries they were audited against.
    """
    check = _load("check_api_schema_agreement")
    src = (REPO / "base" / "api" / "main.py").read_text()
    schemas = {name: check.columns_in_schema(path)
               for name, path in check.industries(REPO).items()}
    findings, checked, skipped = check.column_findings(src, schemas)

    skipped_routes = {route for route, _ in skipped}
    for route in ("/{industry}/inventory/receipts", "/{industry}/inventory/products"):
        assert route not in skipped_routes, (
            f"{route} is no longer audited for columns ({dict(skipped)[route]}), so "
            "an unguarded column there would pass again (t_04e1e8be)")
    assert checked["gas-station"] > 0, (
        "no shared route body was audited against the gas-station schema")
    assert not findings, (
        "a shared route projects a column the gas-station schema lacks: "
        f"{findings}")


def test_shared_route_column_guard_has_teeth(tmp_path, capsys):
    """RED: drop the guard and the check must name the column and the industry.

    `inv.products.supplier_id` and `inv.receipts.load_id` are grocery's alone
    (t_04e1e8be), so projecting either one unconditionally is a parse-time
    `42703` — HTTP 500 — on every gas-station data dir. Both projections are
    guarded with `_has_column(industry, ...)` now; this removes each guard in a
    copy of the repo and requires the checker to fail *and* to say what broke.
    """
    check = _load("check_api_schema_agreement")
    tree = _mini_tree(tmp_path, "repo_unguarded_column")
    api = tree / "base" / "api" / "main.py"

    # The clean copy must pass first, or the failing assertions below prove
    # nothing about the mutation.
    assert check.main(tree) == 0, "the unmutated copy must pass"
    capsys.readouterr()

    source = api.read_text()
    unguarded = re.sub(
        r'load_id\s*=\s*\(\s*"r\.load_id, "\s*if\s*_has_column\([^)]*\)\s*else\s*""\s*\)',
        'load_id = "r.load_id, "', source, flags=re.S)
    assert unguarded != source, (
        "the receipts route no longer guards `r.load_id` with `_has_column`; if the "
        "guard moved, move this mutation with it (t_04e1e8be)")
    api.write_text(unguarded)
    assert check.main(tree) == 1, "an unguarded `r.load_id` must fail the check"
    out = capsys.readouterr().out
    assert "r.load_id" in out and "gas-station" in out, out

    unguarded_vendor = re.sub(
        r'supplier_id\s*=\s*\(\s*"ip\.supplier_id, "\s*if\s*_has_column\([^)]*\)\s*else\s*""\s*\)',
        'supplier_id = "ip.supplier_id, "', unguarded, flags=re.S)
    assert unguarded_vendor != unguarded, (
        "the products route no longer guards `ip.supplier_id` with `_has_column`; "
        "if the guard moved, move this mutation with it (t_04e1e8be)")
    api.write_text(unguarded_vendor)
    assert check.main(tree) == 1, (
        "an unguarded `ip.supplier_id` must fail the check — that was the other "
        "half of t_04e1e8be")
    out = capsys.readouterr().out
    assert "ip.supplier_id" in out and "gas-station" in out, out


def test_switch_status_sees_every_container_it_creates():
    """`switch.sh status` must not report 'none' for a container it can start.

    The gas-station branch used to look for `^verisim-gas-station$`, a name no
    mode creates, so a running dev stack printed "none" (t_a6ecb731).
    """
    # A shell script, so run it rather than importing it — same check, no copy.
    result = subprocess.run(
        ["bash", str(TOOLS / "check_switch_status.sh"), str(REPO)],
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_workflows_gate_publish_on_both_test_jobs():
    """Every workflow's publish job waits for test + integration, and keeps the
    credential guard ungated (the t_44f5663e regression)."""
    check = _load("check_workflows")
    assert check.main() == 0


# ── the release/host split (t_e9b274b6) ─────────────────────────────────────
# A release push on the host that does not hold the Docker Hub credential used to
# leave that host's `main` red at the credential guard after every release. The gate
# now splits "is this a release?" from "is this host the publisher?" and the job turns
# the second answer into one notice. Each of the three ways to lose that is asserted
# here, because all three pass CI silently and only show up as a confusing run later.

@pytest.mark.parametrize("before, after, why", [
    ("PUBLISH_HERE: ${{ vars.PUBLISH_HERE }}", "PUBLISH_HERE: ''",
     "the gate stops receiving the host's own declaration"),
    ("steps.gate.outputs.publishes_elsewhere == 'true'",
     "steps.gate.outputs.publish == 'never'",
     "the notice naming where a held release is published was removed"),
    ("&& steps.gate.outputs.publishes_elsewhere != 'true'", "",
     "the not-a-release notice also fires on a held release"),
    ("This host is tests-only — PUBLISH_HERE cannot make it publish.",
     "Set the PUBLISH_HERE repository variable to 'true' here only if this host should hold that credential and publish.",
     "a step invites the retired PUBLISH_HERE escape hatch again"),
    ("GitHub (smitimus/verisim), the only image publisher",
     "GitHub (smitimus/verisim), a publisher",
     "the held-release notice stops naming GitHub as the only publisher"),
    ("github.event_name != 'pull_request' && steps.gate.outputs.publish == 'true'",
     "github.event_name != 'pull_request'",
     "a held release still runs the credential guard (the t_c8e6edbe false red)"),
])
def test_publish_host_split_has_teeth(tmp_path, capsys, before, after, why):
    """RED: each way of dropping the declared host split must fail the checker."""
    check = _load("check_workflows")
    tree = _mini_tree(tmp_path, "repo_host_split")
    assert check.main(tree) == 0, "the unmutated copy must pass"
    wf = _grocery_workflow(tree)
    text = wf.read_text()
    assert before in text, f"plant target not found ({why}): {before!r}"
    wf.write_text(text.replace(before, after, 1))
    assert check.main(tree) == 1, f"the gate must fail when {why}"
    capsys.readouterr()


# ── the CI Python toolchain gate (t_e5f25a7c) ───────────────────────────────
# A setup-python@v5 3.11 download that silently failed left the runner image's
# system Python 3.12 as `python`, and the next step's `pip install` died with
# `error: externally-managed-environment` in a job that never collected a test.
# The checker now refuses that shape; these cases prove it has teeth.

def _grocery_workflow(tree: pathlib.Path) -> pathlib.Path:
    return tree / ".github" / "workflows" / "verisim-grocery.yml"


@pytest.mark.parametrize("before, after, why", [
    ("run: bash .github/scripts/setup-python311.sh",
     "run: 'true'",
     "the 3.11 assertion/venv gate was removed"),
    ("run: .venv/bin/python -m pip install pytest httpx",
     "run: pip install pytest httpx",
     "a bare `pip install` runs on the PEP 668 system interpreter"),
    ("run: .venv/bin/python -m pytest grocery/api/tests/ -v",
     "run: python -m pytest grocery/api/tests/ -v",
     "pytest runs on the system interpreter, not the venv"),
    ("run: .venv/bin/python -m pip install pytest httpx",
     "run: .venv/bin/python -m pip install --break-system-packages pytest httpx",
     "the system Python is widened with --break-system-packages"),
])
def test_python_toolchain_gate_has_teeth(tmp_path, capsys, before, after, why):
    """RED: each re-introduction of the PEP 668 defect must fail the checker."""
    check = _load("check_workflows")
    tree = _mini_tree(tmp_path, "repo_python_gate")
    assert check.main(tree) == 0, "the unmutated copy must pass"
    wf = _grocery_workflow(tree)
    text = wf.read_text()
    assert before in text, f"plant target not found ({why}): {before!r}"
    wf.write_text(text.replace(before, after, 1))
    assert check.main(tree) == 1, f"the gate must fail when {why}"
    capsys.readouterr()


def test_python_version_pin_is_required(tmp_path, capsys):
    """RED: a job that stops pinning 3.11 must fail the check."""
    check = _load("check_workflows")
    tree = _mini_tree(tmp_path, "repo_python_pin")
    assert check.main(tree) == 0
    wf = _grocery_workflow(tree)
    text = wf.read_text()
    assert "python-version: '3.11'" in text
    wf.write_text(text.replace("python-version: '3.11'", "python-version: '3.12'", 1))
    assert check.main(tree) == 1
    capsys.readouterr()


def test_setup_python311_script_fails_loudly_on_the_wrong_interpreter(tmp_path):
    """The shared gate must fail the SETUP step and NAME 3.11 when the interpreter
    is the image's 3.12 — never let a later pip report PEP 668 instead.

    This executes the real script against a `python` shim that answers like the
    runner image's system 3.12, which is exactly the failure state run 711 hit.
    """
    script = REPO / ".github" / "scripts" / "setup-python311.sh"
    shim_dir = tmp_path / "bin"
    shim_dir.mkdir()
    shim = shim_dir / "python"
    shim.write_text("#!/bin/sh\necho 'Python 3.12.3'\n")
    shim.chmod(0o755)
    work = tmp_path / "job"
    work.mkdir()
    env = dict(os.environ, PATH=f"{shim_dir}{os.pathsep}{os.environ.get('PATH', '')}")

    result = subprocess.run(
        ["bash", str(script), ".venv"],
        cwd=work, env=env, capture_output=True, text=True,
    )
    out = result.stdout + result.stderr
    assert result.returncode == 1, out
    assert "::error" in out, f"the failure must be an ::error:: annotation: {out}"
    assert "Python 3.11 unavailable" in out, out
    assert "3.12.3" in out, f"the message must name the actual interpreter: {out}"
    assert not (work / ".venv").exists(), "must not build a venv from the wrong interpreter"


@pytest.mark.parametrize("before, after, why", [
    ("GITHUB_PATH", "NOT_ON_PATH",
     "the venv is built but never put on PATH, so a step that shells out to "
     "bare python3 gets the system interpreter without PyYAML"),
    ('echo "::error title=Python 3.11 unavailable', 'echo "',
     "the gate stops emitting the ::error:: annotation that names 3.11"),
])
def test_python_gate_script_invariants_have_teeth(tmp_path, capsys, before, after, why):
    """RED: each way of hollowing out the gate script must fail the checker.

    The PATH half is not hypothetical: with the deps only inside `.venv`, the
    suite's own `reconciliation-tests.sh` (which runs bare `python3`) lost PyYAML
    and reported seven workflow claims as broken — gas-station job 1944.
    """
    check = _load("check_workflows")
    tree = _mini_tree(tmp_path, "repo_gate_invariants")
    assert check.main(tree) == 0, "the unmutated copy must pass"
    script = tree / ".github" / "scripts" / "setup-python311.sh"
    text = script.read_text()
    assert before in text, f"plant target not found ({why}): {before!r}"
    script.write_text(text.replace(before, after))
    assert check.main(tree) == 1, f"the gate must fail when {why}"
    capsys.readouterr()


def test_missing_gate_script_fails_the_checker(tmp_path, capsys):
    """RED: workflows invoking a gate script that is not in the checkout."""
    check = _load("check_workflows")
    tree = _mini_tree(tmp_path, "repo_gate_missing")
    assert check.main(tree) == 0
    (tree / ".github" / "scripts" / "setup-python311.sh").unlink()
    assert check.main(tree) == 1
    out = capsys.readouterr().out
    assert "missing" in out


# ── the dev generator probe (t_68838050) ────────────────────────────────────

def test_dev_generator_services_are_probed():
    """Every from-source dev stack asks the generator question on its generator.

    In dev mode the generator service declared no healthcheck at all, so a
    generator that crashed or wedged read `Up` with no annotation while nothing
    was generated — while postgres, one service over, answered `healthy`.
    """
    check = _load("check_compose_health_probe")
    assert check.main(REPO) == 0, "the dev generator probe gate failed on a clean checkout"


def test_dev_probe_gate_catches_a_missing_healthcheck(tmp_path, capsys):
    """RED: drop the block and the gate must fail — the absence was the defect."""
    check = _load("check_compose_health_probe")
    tree = _mini_tree(tmp_path, "repo_dev_no_healthcheck")
    assert check.main(tree) == 0, "the unmutated copy must pass"

    compose = tree / "grocery" / "compose.yaml"
    doc = yaml.safe_load(compose.read_text())
    removed = doc["services"]["verisim-grocery-dev-generator"].pop("healthcheck", None)
    assert removed, "the plant must actually remove a healthcheck"
    compose.write_text(yaml.safe_dump(doc, sort_keys=False))

    assert check.main(tree) != 0, (
        "a dev generator service with no healthcheck must fail the gate — that is "
        "exactly the t_68838050 defect")
    assert "verisim-grocery-dev-generator declares no healthcheck" in capsys.readouterr().out


def test_dev_probe_gate_catches_pg_isready(tmp_path, capsys):
    """RED: `pg_isready` covers the wrong process in a dev stack too."""
    check = _load("check_compose_health_probe")
    tree = _mini_tree(tmp_path, "repo_dev_pg_isready")
    assert check.main(tree) == 0

    compose = tree / "support" / "compose.yaml"
    doc = yaml.safe_load(compose.read_text())
    doc["services"]["verisim-support-dev-generator"]["healthcheck"]["test"] = [
        "CMD", "pg_isready", "-U", "verisim", "-d", "support"]
    compose.write_text(yaml.safe_dump(doc, sort_keys=False))

    assert check.main(tree) != 0, (
        "probing postgres on the generator service must fail the gate: it reads "
        "healthy while the generator is dead")
    assert "asks postgres whether it is up" in capsys.readouterr().out


def test_dev_probe_gate_catches_a_probe_that_stopped_asking(tmp_path, capsys):
    """RED: a probe that no longer reads control.generation_stats is not the question."""
    check = _load("check_compose_health_probe")
    tree = _mini_tree(tmp_path, "repo_dev_wrong_question")
    assert check.main(tree) == 0

    probe = tree / "gas-station" / "generator" / "dev_healthcheck.py"
    original = probe.read_text()
    mutated = original.replace("from control.generation_stats", "from pg_stat_activity", 1)
    assert mutated != original, "the plant must actually change the query"
    probe.write_text(mutated)

    assert check.main(tree) != 0, (
        "a dev probe that stopped asking about control.generation_stats must fail")
    assert "STALE_SQL never reads control.generation_stats" in capsys.readouterr().out


def test_dev_probe_gate_catches_drift_between_the_industries(tmp_path, capsys):
    """RED: the three copies are one question; a difference is drift.

    Nothing in the probe is industry-specific (the DB name comes from the env),
    so a copy that diverges means two stacks disagree about what healthy means.
    """
    check = _load("check_compose_health_probe")
    tree = _mini_tree(tmp_path, "repo_dev_probe_drift")
    assert check.main(tree) == 0

    probe = tree / "support" / "generator" / "dev_healthcheck.py"
    probe.write_text(probe.read_text() + "\n# a local edit nobody carried across\n")

    assert check.main(tree) != 0, "a forked dev probe must fail the gate"
    assert "no longer byte-identical" in capsys.readouterr().out


# ── the dev api and ui services (t_a8613aed) ────────────────────────────────

def test_dev_api_and_ui_services_are_probed():
    """Every from-source dev stack asks the api and the ui *their own* question.

    The generator got its probe in t_68838050 and its two neighbours stayed bare:
    `verisim-*-dev-api` and `verisim-*-dev-ui` declared no healthcheck at all, so
    `docker ps` printed `Up` with no annotation for both while nothing checked
    that either was serving.
    """
    check = _load("check_compose_health_probe")
    assert check.main(REPO) == 0, "the dev api/ui probe gate failed on a clean checkout"


def test_dev_api_probe_gate_catches_a_missing_healthcheck(tmp_path, capsys):
    """RED: drop the api block and the gate must fail — the absence was the defect."""
    check = _load("check_compose_health_probe")
    tree = _mini_tree(tmp_path, "repo_dev_api_no_healthcheck")
    assert check.main(tree) == 0, "the unmutated copy must pass"

    compose = tree / "grocery" / "compose.yaml"
    doc = yaml.safe_load(compose.read_text())
    removed = doc["services"]["verisim-grocery-dev-api"].pop("healthcheck", None)
    assert removed, "the plant must actually remove a healthcheck"
    compose.write_text(yaml.safe_dump(doc, sort_keys=False))

    assert check.main(tree) != 0, (
        "a dev api service with no healthcheck must fail the gate — that is "
        "exactly the t_a8613aed defect")
    assert "verisim-grocery-dev-api declares no healthcheck" in capsys.readouterr().out


def test_dev_ui_probe_gate_catches_pg_isready(tmp_path, capsys):
    """RED: `pg_isready` on the ui service covers the wrong process entirely."""
    check = _load("check_compose_health_probe")
    tree = _mini_tree(tmp_path, "repo_dev_ui_pg_isready")
    assert check.main(tree) == 0

    compose = tree / "support" / "compose.yaml"
    doc = yaml.safe_load(compose.read_text())
    doc["services"]["verisim-support-dev-ui"]["healthcheck"]["test"] = [
        "CMD", "pg_isready", "-U", "verisim", "-d", "support"]
    compose.write_text(yaml.safe_dump(doc, sort_keys=False))

    assert check.main(tree) != 0, (
        "probing postgres on the ui service must fail the gate: it reads healthy "
        "while streamlit is dead")
    assert "asks postgres whether it is up" in capsys.readouterr().out


def test_dev_api_probe_gate_catches_the_host_publish_port(tmp_path, capsys):
    """RED: inside the container the api is on 8000; 8010 is only the publish.

    A probe pointed at the publish port reads `connection refused` forever — a
    permanent `unhealthy` on a perfectly healthy api, which is worse than no probe
    because it teaches people to ignore the annotation (AGENTS.md).
    """
    check = _load("check_compose_health_probe")
    tree = _mini_tree(tmp_path, "repo_dev_api_host_port")
    assert check.main(tree) == 0

    compose = tree / "gas-station" / "compose.yaml"
    doc = yaml.safe_load(compose.read_text())
    doc["services"]["verisim-gas-station-dev-api"]["healthcheck"]["test"] = [
        "CMD", "python", "-c",
        "import urllib.request; urllib.request.urlopen("
        "'http://localhost:8011/health', timeout=5)"]
    compose.write_text(yaml.safe_dump(doc, sort_keys=False))

    assert check.main(tree) != 0, (
        "probing the host publish from inside the container must fail the gate")
    out = capsys.readouterr().out
    assert "never requests 8000/health" in out, out


def test_dev_ui_probe_gate_catches_a_service_that_disappeared(tmp_path, capsys):
    """RED: a deleted ui service takes its probe with it; the gate must count.

    The count is what caught support's missing standalone stack (t_14a824f8). A
    gate that only inspects the services it happens to find goes quiet the moment
    one is removed.
    """
    check = _load("check_compose_health_probe")
    tree = _mini_tree(tmp_path, "repo_dev_ui_missing_service")
    assert check.main(tree) == 0

    compose = tree / "gas-station" / "compose.yaml"
    doc = yaml.safe_load(compose.read_text())
    assert doc["services"].pop("verisim-gas-station-dev-ui"), "the plant must remove a service"
    compose.write_text(yaml.safe_dump(doc, sort_keys=False))

    assert check.main(tree) != 0, "a dev ui service that vanished must fail the gate"
    assert "only 2 of 3 dev ui services found" in capsys.readouterr().out


# ── a standalone image with no in-repo stack (t_14a824f8) ───────────────────

def test_every_industry_image_has_a_standalone_test_stack(tmp_path, capsys):
    """The support image's probe was exercised by no in-repo stack at all.

    `check_compose_health_probe.py`'s stack half found the grocery and
    gas-station test stacks and (before this card) nothing for support, while
    never asserting the count — so deleting a `compose.test.yaml` left the gate
    green and that image unverified until a deploy ran it for real.
    """
    check = _load("check_compose_health_probe")
    tree = _mini_tree(tmp_path, "repo_support_stack_missing")
    assert check.main(tree) == 0, "the unmutated copy must pass"

    (tree / "support" / "compose.test.yaml").unlink()

    assert check.main(tree) == 1, "a missing standalone stack must fail the gate"
    out = capsys.readouterr().out
    assert "only 2 of 3 compose services" in out, out
    assert "support image's probe" in out, out


def test_support_standalone_stack_runs_the_local_image_without_a_probe():
    """`./switch.sh test support` starts this stack, and the image supplies the probe."""
    doc = yaml.safe_load((REPO / "support" / "compose.test.yaml").read_text())
    service = doc["services"]["verisim-support-test"]
    assert service["container_name"] == "verisim-support-test"
    assert service["image"] == "verisim-support:local"
    assert "healthcheck" not in service, (
        "a compose healthcheck REPLACES the image's generator-aware probe "
        "(t_709508da); support's probe must stay the image's")
    assert service["ports"] == [
        "${VERISIM_SUPPORT_POSTGRES_PORT:-5501}:5432",
        "${VERISIM_SUPPORT_API_PORT:-8012}:8000",
        "${VERISIM_SUPPORT_UI_PORT:-8503}:8501",
    ], service["ports"]


def test_switch_sh_accepts_support_as_an_industry():
    """`./switch.sh test support` exited 'Unknown industry' before t_14a824f8.

    An unknown mode reaches the usage branch without touching Docker, so this
    proves the `support)` case matched and nothing else.
    """
    result = subprocess.run(
        ["bash", str(REPO / "switch.sh"), "no-such-mode", "support"],
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Unknown industry" not in result.stdout + result.stderr


def test_switch_status_reports_support_without_docker(tmp_path):
    """`status` iterated `for ind in grocery gas-station`; support was invisible."""
    bindir = tmp_path / "bin"
    bindir.mkdir()
    fake = bindir / "docker"
    fake.write_text("#!/bin/sh\n# every `docker ps` answers with one support container\necho verisim-support-test\n")
    fake.chmod(0o755)

    result = subprocess.run(
        ["bash", str(REPO / "switch.sh"), "status", "support"],
        capture_output=True, text=True,
        env={**os.environ, "PATH": f"{bindir}:{os.environ['PATH']}"},
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "support: test (local standalone image)" in result.stdout, result.stdout


# ── an industry image with no workflow that builds it (t_72ed75f4) ──────────

def test_every_industry_image_has_a_workflow_that_builds_it():
    """support/standalone/Dockerfile existed with no workflow at all.

    That is the gap t_72ed75f4 closed: nothing built the support image, smoke-tested
    it or ran a contract suite against it, so a support route that 500s — or a strip
    script that dropped the wrong section — reached main green. The rule is derived
    from the checkout (`*/standalone/Dockerfile`), not from a list, so a fourth
    industry inherits it. This asserts the real tree names every image's own file.
    """
    check = _load("check_workflows")
    assert check.main() == 0

    workflow_text = "\n".join(
        p.read_text(encoding="utf-8")
        for p in sorted((REPO / ".github" / "workflows").glob("*.y*ml"))
    )
    for industry in INDUSTRIES:
        rel = f"{industry}/standalone/Dockerfile"
        assert (REPO / rel).exists(), f"{rel} is missing from the checkout"
        assert rel in workflow_text, (
            f"{rel} is not built by any workflow — an image no CI job builds is "
            f"never smoke-tested and its API routes are never exercised "
            f"(t_72ed75f4)")


def test_workflow_checker_catches_an_image_no_workflow_builds(tmp_path, capsys):
    """RED: delete the support workflow and the checker must name the image.

    Pulling the third workflow is exactly the state this card found, so the gate has
    to fail on it — otherwise it would have reported the gap as fine.
    """
    check = _load("check_workflows")
    tree = _mini_tree(tmp_path, "repo_no_support_workflow")

    assert check.main(tree) == 0, "the unmutated copy must pass"
    capsys.readouterr()

    (tree / ".github" / "workflows" / "verisim-support.yml").unlink()
    assert check.main(tree) == 1, (
        "support/standalone/Dockerfile with no workflow building it must fail the "
        "check (t_72ed75f4)")
    out = capsys.readouterr().out
    assert "support/standalone/Dockerfile" in out, out
    assert "no workflow builds this image" in out, out


def test_workflow_checker_catches_a_workflow_naming_an_absent_dockerfile(tmp_path, capsys):
    """RED: a `file:` that does not exist fails at `docker build`, inside a job.

    That reads as a code fault on a run that never reached the tests, so it is
    checked statically here instead.
    """
    check = _load("check_workflows")
    tree = _mini_tree(tmp_path, "repo_absent_dockerfile")

    assert check.main(tree) == 0, "the unmutated copy must pass"
    capsys.readouterr()

    workflow = tree / ".github" / "workflows" / "verisim-support.yml"
    original = workflow.read_text()
    mutated = original.replace("file: support/standalone/Dockerfile",
                              "file: support/standalone/NoSuchfile", 1)
    assert mutated != original, "the mutation must actually be planted"
    workflow.write_text(mutated)

    assert check.main(tree) == 1, "a workflow naming an absent Dockerfile must fail"
    out = capsys.readouterr().out
    assert "does not exist in the checkout" in out, out


# ── the standalone-image job's PR gate and API address (t_19eb986e) ─────────

_CLEAN_WORKFLOW = """\
name: synthetic
on:
  pull_request:
jobs:
  test:
    steps:
      - run: "true"
  integration:
    if: github.event_name != 'pull_request'
    steps:
      - name: Reclaim runner disk
        run: bash .github/scripts/reclaim-runner-disk.sh before
      - name: Set up Docker Buildx
        uses: docker/setup-buildx-action@v3
      - name: Build image
        uses: docker/build-push-action@v5
        with:
          load: true
      - name: Smoke test
        run: |
          CANDIDATE_URLS="http://127.0.0.1:8000"
          echo "VERISIM_API_BASE_URL=${CANDIDATE_URLS}" >> "$GITHUB_ENV"
      - name: Tear down test container
        if: always()
        run: docker rm -fv verisim-test 2>/dev/null || true
      - name: Reclaim runner disk after the job
        if: always()
        run: bash .github/scripts/reclaim-runner-disk.sh after "img:sha"
  publish:
    needs: [test, integration]
    steps:
      - name: Publish gate — is this a release?
        id: gate
        env:
          PUBLISH_HERE: ${{ vars.PUBLISH_HERE }}
        run: bash .github/scripts/publish-gate.sh "" "" "" push
      - name: Require publish credentials
        if: github.event_name != 'pull_request' && steps.gate.outputs.publish == 'true'
        run: |
          if [ -z "${DOCKER_USERNAME}" ]; then exit 1; fi
      - name: Publishing held — not a release
        if: steps.gate.outputs.publish != 'true' && steps.gate.outputs.publishes_elsewhere != 'true'
        run: echo "held"
      - name: Publishing happens on GitHub
        if: steps.gate.outputs.publishes_elsewhere == 'true'
        run: echo "::notice title=GitHub::GitHub is the only image publisher for this release"
"""

# Everything the three new checks are supposed to catch, in one file: the image
# job runs on PRs, the smoke step curls a loopback that is the job container on
# the act runner, the address is not exported for later steps, and the build
# round-trips a ~1 GB tar through the job container's writable layer.
_REGRESSED_WORKFLOW = """\
name: synthetic
on:
  pull_request:
jobs:
  test:
    steps:
      - run: "true"
  integration:
    steps:
      - name: Build image
        uses: docker/build-push-action@v5
        with:
          outputs: type=docker,dest=/tmp/image.tar
      - name: Load image
        run: docker load --input /tmp/image.tar
      - name: Smoke test
        run: |
          curl -s http://localhost:8010/health
  publish:
    needs: [test, integration]
    steps:
      - name: Require publish credentials
        run: |
          if [ -z "${DOCKER_USERNAME}" ]; then exit 1; fi
"""


def test_workflows_checker_catches_the_pr_build_and_localhost_regressions(tmp_path, capsys):
    """RED: plant the t_19eb986e defects and the checker must fail by name.

    The runner has one 40 G volume shared with a monitoring stack, and the
    blocking `test` job needs it: a ~1 GB image build on every PR push is disk
    churn against the gate, not coverage. And on the self-hosted act runner the
    job runs INSIDE a container with the host's docker socket, so a `-p` publish
    lands on the runner host and `localhost` from the job is the job itself —
    measured "connection refused" every time. Both were live regressions, so
    both get a case that must fail.
    """
    check = _load("check_workflows")
    wf_dir = tmp_path / ".github" / "workflows"
    wf_dir.mkdir(parents=True)
    (wf_dir / "clean.yml").write_text(_CLEAN_WORKFLOW)

    # The clean copy must pass first, or the failing assertion below proves
    # nothing about the mutation.
    assert check.main(tmp_path) == 0, "the unmutated workflow must pass"
    assert "gated off pull requests" in capsys.readouterr().out

    (wf_dir / "regressed.yml").write_text(_REGRESSED_WORKFLOW)
    assert check.main(tmp_path) == 1, "the regressed workflow must fail"
    out = capsys.readouterr().out
    assert "pull requests" in out, out
    assert "localhost" in out, out
    assert "load: true" in out, out


# ── one publish target: the estate registry cannot come back (t_563c72f1) ────
# The second registry is LAN-only and every job runs on GitHub-hosted CI, so a
# step that logs in to it can only time out — after the Hub push. Removing the
# step is not enough on its own: the check must fail if a variable or a login
# step ever reappears, or "removed" degrades to "unset this week".

_SECOND_REGISTRY_WORKFLOW = _CLEAN_WORKFLOW.replace(
    "  publish:\n    needs: [test, integration]\n    steps:\n",
    "  publish:\n    needs: [test, integration]\n    env:\n"
    "      REGISTRY_IMAGE: ${{ vars.REGISTRY_IMAGE }}\n    steps:\n",
    1,
).replace(
    "      - name: Publishing held — not a release\n",
    "      - name: Log in to our registry\n"
    "        uses: docker/login-action@v3\n"
    "        with:\n"
    "          registry: ${{ env.REGISTRY_NAME }}\n"
    "          username: ${{ env.REGISTRY_USERNAME }}\n"
    "          password: ${{ env.REGISTRY_PASSWORD }}\n"
    "      - name: Publishing held — not a release\n",
    1,
)


def test_workflows_checker_bans_a_second_publish_target(tmp_path, capsys):
    """RED: the pre-removal registry wiring must be caught, by name."""
    check = _load("check_workflows")
    wf_dir = tmp_path / ".github" / "workflows"
    wf_dir.mkdir(parents=True)
    (wf_dir / "clean.yml").write_text(_CLEAN_WORKFLOW)

    assert check.main(tmp_path) == 0, "the unmutated workflow must pass"
    assert "Docker Hub is the only publish target" in capsys.readouterr().out

    assert _SECOND_REGISTRY_WORKFLOW != _CLEAN_WORKFLOW, "the mutation must be planted"
    (wf_dir / "regressed.yml").write_text(_SECOND_REGISTRY_WORKFLOW)
    assert check.main(tmp_path) == 1, "a second registry in the workflow must fail"
    out = capsys.readouterr().out
    assert "second publish target" in out, out
    assert "REGISTRY_IMAGE" in out, out
    assert "logs in to registry" in out, out


_HUB_ONLY_WORKFLOW = _CLEAN_WORKFLOW.replace(
    "      - name: Publishing held — not a release\n",
    "      - name: Mirror the image to a second registry\n"
    "        if: steps.gate.outputs.publish == 'true'\n"
    "        uses: docker/login-action@v3\n"
    "        with:\n"
    "          registry: ghcr.io\n"
    "          username: ${{ github.actor }}\n"
    "          password: ${{ secrets.GITHUB_TOKEN }}\n"
    "      - name: Publishing held — not a release\n",
    1,
)


def test_workflows_checker_bans_a_non_hub_login_target(tmp_path, capsys):
    """RED: a gated login to ANY non-Hub registry must fail, ghcr/quay included.

    The host check once allowlisted ghcr.io and quay.io, so a second publish
    target could be re-added with no `REGISTRY_*` variable anywhere and the
    guard still printed OK (review round 1 on t_563c72f1). Docker Hub is the only
    target the release contract names, so the allowlist is Hub-only. The login
    step here is gated exactly as the t_c8e6edbe rule requires, so the registry
    host is the ONLY reason this file may fail.
    """
    check = _load("check_workflows")
    wf_dir = tmp_path / ".github" / "workflows"
    wf_dir.mkdir(parents=True)
    (wf_dir / "clean.yml").write_text(_CLEAN_WORKFLOW)

    assert check.main(tmp_path) == 0, "the unmutated workflow must pass"
    capsys.readouterr()

    assert _HUB_ONLY_WORKFLOW != _CLEAN_WORKFLOW, "the mutation must be planted"
    (wf_dir / "regressed.yml").write_text(_HUB_ONLY_WORKFLOW)
    assert check.main(tmp_path) == 1, (
        "a gated docker/login-action to ghcr.io must fail: Docker Hub is the only "
        "publish target (t_563c72f1)"
    )
    out = capsys.readouterr().out
    assert "logs in to registry 'ghcr.io'" in out, out
    assert "second publish target" in out, out


# ── the CLI must check the tree it is POINTED AT (t_c11a6bf3) ────────────────
# The docstring promised `python tools/check_workflows.py <checkout>` while the
# `__main__` block threw argv away, so the CLI printed ITS OWN checkout's verdict.
# A review-time mutation probe against a copy planted a gated ghcr.io login, ran the
# CLI against the copy, read "OK — Docker Hub is the only publish target" and rc 0,
# and concluded the guard was dead. Every shell-level RED/GREEN control built on that
# invocation passes vacuously — the exact failure class this checker's own tests
# exist to prevent. These run a REAL subprocess: `main(root)` was never broken, so
# importing the module would test the half that already worked.

def test_workflows_cli_checks_the_checkout_it_is_given(tmp_path):
    """RED: a mutation planted in a copy must be seen by the shell invocation."""
    tree = tmp_path / "copy"
    wf_dir = tree / ".github" / "workflows"
    wf_dir.mkdir(parents=True)
    (wf_dir / "clean.yml").write_text(_CLEAN_WORKFLOW)
    cli = str(TOOLS / "check_workflows.py")

    clean = subprocess.run([sys.executable, cli, str(tree)], capture_output=True, text=True)
    assert clean.returncode == 0, clean.stdout + clean.stderr

    (wf_dir / "regressed.yml").write_text(_HUB_ONLY_WORKFLOW)
    mutated = subprocess.run([sys.executable, cli, str(tree)], capture_output=True, text=True)
    assert mutated.returncode == 1, (
        "the CLI ignored its <checkout> argument and checked its own tree, so the "
        "mutation planted in the copy was never seen (t_c11a6bf3):\n"
        f"{mutated.stdout}{mutated.stderr}"
    )
    assert "logs in to registry 'ghcr.io'" in mutated.stdout, mutated.stdout


def test_workflows_cli_without_an_argument_checks_its_own_checkout():
    """The default is unchanged: no argument means the tree this file lives in.

    This is the shape CI uses (`run: .venv/bin/python tools/check_workflows.py`), so
    it is pinned separately from the `main()` case the suite calls in-process.
    """
    result = subprocess.run(
        [sys.executable, str(TOOLS / "check_workflows.py")],
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "verisim-grocery.yml: OK" in result.stdout, result.stdout


# ── the runner's disk: reclaim before build, own leftovers after (t_66c9f612) ──

_DISK_REGRESSED_WORKFLOW = """\
name: synthetic
on:
  pull_request:
jobs:
  test:
    steps:
      - run: "true"
  integration:
    if: github.event_name != 'pull_request'
    steps:
      - name: Set up Docker Buildx
        uses: docker/setup-buildx-action@v3
      - name: Build image
        uses: docker/build-push-action@v5
        with:
          load: true
      - name: Smoke test
        run: |
          CANDIDATE_URLS="http://127.0.0.1:8000"
          echo "VERISIM_API_BASE_URL=${CANDIDATE_URLS}" >> "$GITHUB_ENV"
      - name: Tear down test container
        if: always()
        run: docker rm -f verisim-test 2>/dev/null || true
  publish:
    needs: [test, integration]
    steps:
      - name: Require publish credentials
        run: |
          if [ -z "${DOCKER_USERNAME}" ]; then exit 1; fi
"""


def test_workflows_checker_catches_the_runner_disk_regressions(tmp_path, capsys):
    """RED: a build that neither reclaims first nor cleans up after must fail.

    bench/108 is ONE 40 G volume for the act runner and the monitoring pane, and
    a push runs two image builds on it. On 2026-11-15 the gas-station build died
    at its buildx export with `no space left on device` twice, so it never reached
    its API contract suite and its publish job was skipped (t_66c9f612). Three
    regressions produced that, and each gets a case that must fail by name: no
    reclaim before buildx, a teardown that keeps the smoke container's anonymous
    postgres volume (`docker rm -f` without -v), and no reclaim of this job's own
    image and builder at the end.
    """
    check = _load("check_workflows")
    wf_dir = tmp_path / ".github" / "workflows"
    wf_dir.mkdir(parents=True)
    (wf_dir / "clean.yml").write_text(_CLEAN_WORKFLOW)

    assert check.main(tmp_path) == 0, "the unmutated workflow must pass"
    assert "reclaims the runner's disk before buildx" in capsys.readouterr().out

    (wf_dir / "regressed.yml").write_text(_DISK_REGRESSED_WORKFLOW)
    assert check.main(tmp_path) == 1, "the disk-regressed workflow must fail"
    out = capsys.readouterr().out
    assert "reclaiming the runner's disk" in out, out
    assert "without -v" in out, out
    assert "reclaim-runner-disk.sh after" in out, out


# ── the backfill gate: out of backfill is not evidence the generator ran ─────
# t_4bb9593e. `control.generator_state.mode` is seeded `stopped`, so a container
# whose backfill thread has not started yet reports mode=stopped with
# pos.transactions=0 about 6 s after `docker run`. The gate released on the mode
# alone, and the contract suite then started against the pre-bootstrap empty
# database (job 1870: 283 s instead of 78 s, while quiesced_generator waited for
# the backfill it had just paused).

_PRE_FIX_GATE = """#!/usr/bin/env bash
# The pre-t_4bb9593e release condition: the mode alone.
set -uo pipefail
MODE="${1:-}"
if [ "$MODE" = "realtime" ] || [ "$MODE" = "stopped" ]; then
  echo "Generator is out of backfill (mode=$MODE) — contract tests can run."
  exit 0
fi
exit 1
"""

# The three workflows whose integration job carries the wait step (t_9c2a6190).
_GATE_WORKFLOWS = (
    "verisim-grocery.yml",
    "verisim-gas-station.yml",
    "verisim-support.yml",
)
_GATE_CALL = 'if bash "$GATE" "$MODE" "$TOTAL"; then'
_MODE_ONLY_CONDITION = 'if [ "$MODE" = "realtime" ] || [ "$MODE" = "stopped" ]; then'


def _gate_tree(tmp_path, mutate=None):
    """A checkout copy holding the real gate script and ALL three workflows.

    The checker audits every industry's step; a mutated copy with only one
    workflow in it would report the other two missing, which is a failure for
    the wrong reason.
    """
    gate_dir = tmp_path / ".github" / "scripts"
    gate_dir.mkdir(parents=True)
    shutil.copy2(REPO / ".github" / "scripts" / "backfill-gate.sh", gate_dir)
    wf_dir = tmp_path / ".github" / "workflows"
    wf_dir.mkdir(parents=True)
    for name in _GATE_WORKFLOWS:
        text = (REPO / ".github" / "workflows" / name).read_text()
        if mutate is not None:
            text = mutate(name, text)
        (wf_dir / name).write_text(text)
    return tmp_path


def _mutating(target, replace):
    """A `_gate_tree` mutator that rewrites only `target` and proves it changed."""
    def mutate(name, text):
        if name != target:
            return text
        new = replace(text)
        assert new != text, f"the {name} step body this test mutates has changed shape"
        return new
    return mutate


def test_backfill_gate_requires_evidence_the_generator_ran(capsys):
    """The shipped gate passes its truth table and EVERY workflow delegates to it."""
    check = _load("check_backfill_gate")
    assert check.main() == 0, "check_backfill_gate failed on a clean checkout"
    out = capsys.readouterr().out
    for name in _GATE_WORKFLOWS:
        assert f".github/workflows/{name}" in out, (
            f"the checker did not audit {name} — a mode-only regression in that "
            f"step would be invisible (t_9c2a6190)"
        )


def test_backfill_gate_does_not_release_a_stopped_container_with_no_rows():
    """The exact acceptance clause, run against the real script (no API needed).

    job 1870 / run 696 released at `mode=stopped pos.transactions=0`. That must
    now keep waiting, and releasing must still be possible both ways the card
    allows: realtime, or a deliberately stopped generator that has written data.
    """
    gate = REPO / ".github" / "scripts" / "backfill-gate.sh"

    def run(mode, rows):
        return subprocess.run(["bash", str(gate), mode, rows],
                              capture_output=True, text=True)

    pre_bootstrap = run("stopped", "0")
    assert pre_bootstrap.returncode != 0, (
        "mode=stopped with zero rows released the gate — that is the t_4bb9593e "
        "defect (a container that has not started its backfill reports it)")
    assert "rows=0" in pre_bootstrap.stdout, pre_bootstrap.stdout

    assert run("realtime", "105432").returncode == 0
    assert run("stopped", "10031").returncode == 0, (
        "a generator stopped on purpose AFTER it ran must still release")
    assert run("backfill", "250000").returncode != 0, (
        "rows written during a running backfill are a moving dataset, not a settled one")


def test_backfill_gate_checker_catches_the_mode_only_script(tmp_path, capsys):
    """RED: put the pre-fix script back and the checker must fail by name.

    A gate nobody has watched fail is a gate that does not work, and this one is
    a shell conditional — the defect is invisible to anyone reading the workflow
    casually. The mutated copy holds the REAL workflows (so only the script is
    under test) beside the historical release condition.
    """
    check = _load("check_backfill_gate")
    tree = _gate_tree(tmp_path)
    (tree / ".github" / "scripts" / "backfill-gate.sh").write_text(_PRE_FIX_GATE)

    assert check.main(tree) == 1, "the mode-only gate must fail"
    out = capsys.readouterr().out
    assert "'stopped'" in out and "'0'" in out, out
    assert "t_4bb9593e" in out, out


@pytest.mark.parametrize("workflow", _GATE_WORKFLOWS)
def test_backfill_gate_checker_catches_a_mode_only_workflow_step(
    tmp_path, capsys, workflow
):
    """RED: reinline the old condition in ANY industry's wait step.

    t_9c2a6190 is exactly this: grocery was fixed and the two siblings kept the
    mode-only condition verbatim. The checker has to see each of them.
    """
    check = _load("check_backfill_gate")
    tree = _gate_tree(tmp_path, _mutating(
        workflow, lambda text: text.replace(_GATE_CALL, _MODE_ONLY_CONDITION, 1)))

    assert check.main(tree) == 1, f"an inline mode-only release in {workflow} must fail"
    out = capsys.readouterr().out
    assert f".github/workflows/{workflow}: " in out, out
    assert "mode=stopped alone" in out, out
    assert 'BOTH the mode and the row' in out, out


def test_backfill_gate_checker_catches_a_wrong_canary_route(tmp_path, capsys):
    """RED: gas-station borrowing a route its image does not serve.

    `/gas-station/pos/transactions` is the obvious copy-paste from grocery and it
    is a 404 on this image, so the sed would yield nothing and the gate would wait
    out the job. The checker pins the route per industry (t_9c2a6190).
    """
    check = _load("check_backfill_gate")
    tree = _gate_tree(tmp_path, _mutating(
        "verisim-gas-station.yml",
        lambda text: text.replace("/gas-station/fuel/transactions",
                                  "/gas-station/pos/transactions"),
    ))

    assert check.main(tree) == 1, "a canary route the image does not serve must fail"
    out = capsys.readouterr().out
    assert "does not read this industry's canary route" in out, out
    assert "/gas-station/fuel/transactions" in out, out


def test_backfill_gate_checker_catches_a_canary_missing_its_required_window(
    tmp_path, capsys
):
    """RED: gas-station's fuel route without start_dt/end_dt.

    Both are `Query(...)`, so a bare request answers 422 with no `total` — the
    gate would read "no data" until the job timeout, which is a deadlock, not a
    slow start. The window is therefore part of the contract this checker pins.
    """
    check = _load("check_backfill_gate")
    tree = _gate_tree(tmp_path, _mutating(
        "verisim-gas-station.yml",
        lambda text: text.replace(
            "/gas-station/fuel/transactions?start_dt=2000-01-01T00:00:00"
            "&end_dt=2100-01-01T00:00:00&limit=1",
            "/gas-station/fuel/transactions?limit=1",
        ),
    ))

    assert check.main(tree) == 1, "a canary missing its required window must fail"
    out = capsys.readouterr().out
    assert "start_dt" in out and "422" in out, out


def test_backfill_gate_checker_catches_a_row_count_that_is_not_read(tmp_path, capsys):
    """RED: a TOTAL that no longer comes from the canary is a stale number.

    The gate cannot tell a hard-coded (or leftover) count from a real one, so the
    checker has to insist the count is fetched on every poll.
    """
    check = _load("check_backfill_gate")
    tree = _gate_tree(tmp_path, _mutating(
        "verisim-support.yml",
        lambda text: text.replace(
            'TOTAL=$(curl -s "${API}/support/tickets?limit=1"',
            'TOTAL=0; _IGNORED=$(curl -s "${API}/support/tickets?limit=1"',
        ),
    ))

    assert check.main(tree) == 1, "a row count not read from the canary must fail"
    out = capsys.readouterr().out
    assert "does not take the row count from a curl of it" in out, out


@pytest.mark.parametrize(
    "name", ["check_strip_scripts", "check_api_schema_agreement", "check_workflows",
             "check_backfill_gate"]
)
def test_checkers_do_not_read_sys_argv_at_import(name):
    """A checker must find the repo from its own location, not from argv.

    This is a real regression, caught in CI on the first run of this branch:
    all three bound `CHECKOUT` from `sys.argv[1]`, so under `python -m pytest`
    — where argv belongs to pytest — they resolved paths *inside the tests
    directory*. `check_workflows` then reported "no workflows under
    .../tests/.github/workflows" and exited 2.

    The local runner used during development chdir'd and rewrote argv itself,
    so it reproduced the intended behaviour and never the real one. The rule is
    pinned on the source text: the checkout comes from `__file__`, and argv is
    indexed only inside the `if __name__ == "__main__":` block, which an import
    never executes. That boundary is deliberate — `python tools/<checker>.py
    [checkout]` is a documented CLI contract (t_c11a6bf3: the docstring promised
    one while the CLI discarded argv, so a mutation probe against a copy measured
    the clean tree and exited 0), and pytest's argv is what must never become a
    root. Comments and the module docstring are stripped first: these checkers
    explain the rule in their own prose, and a bare substring match would fail
    on that.
    """
    src = (TOOLS / f"{name}.py").read_text(encoding="utf-8")

    # Only the pre-`__main__` region runs on import, so only that half can pick up
    # pytest's argv. Below the guard the CLI contract is allowed to read one.
    import_time = src.split('if __name__ == "__main__":', 1)[0]

    lines = import_time.splitlines()
    if lines and lines[0].lstrip().startswith('"""'):
        for end, line in enumerate(lines):
            if end and line.strip().endswith('"""'):
                lines = lines[end + 1:]
                break
    body = "\n".join(
        line.split("  # ", 1)[0]
        for line in lines
        if not line.strip().startswith("#")
    )

    assert "argv[" not in body, (
        f"tools/{name}.py indexes argv at import time — under `python -m pytest` "
        f"that is the path pytest was given, not the repo root. Derive CHECKOUT "
        f"from pathlib.Path(__file__).resolve().parents[1] instead."
    )
    assert "__file__" in body, (
        f"tools/{name}.py must derive its checkout from its own location "
        f"(`pathlib.Path(__file__).resolve()…`), not from the working directory"
    )


# ── the publish-tag convention ──────────────────────────────────────────────

def test_published_tags_are_versions_not_commit_shas():
    """A registry tag must be a tracked version, never a bare commit SHA.

    The measured failure (t_4b05829c): both workflows' `Compute tags` step
    assigned `:${GITHUB_SHA}` on a main push, so 18 of the 28 tags on
    smiti/verisim-grocery were 40-character SHAs and the last versioned release
    was v1.3.3 on 2026-09-21. The run was green throughout — a green CI run is
    not a published artifact, and it was not a readable one either.

    The convention now lives in `.github/scripts/compute-push-tags.sh`, keyed to
    the VERSION file at the repo root. This asserts the whole chain: VERSION is a
    version, it agrees with pyproject, both workflows route through the script
    rather than inlining their own, and the script as executed emits the version
    for both a main push and a v* tag push.
    """
    check = _load("check_publish_tags")
    assert check.main() == 0, "check_publish_tags failed — see its output above"


def test_publish_tag_gate_has_teeth(tmp_path):
    """RED: re-introduce the SHA-only tag computation and the gate must fail.

    A gate nobody has watched fail is a gate that does not work. The claim in
    the test above is that `check_publish_tags` catches the exact defect it was
    written for, so this plants that defect in a copy of the repo and requires a
    failure. `main(root)` exists for this: the checker resolves the real checkout
    from its own location (t_a6ecb731), so a mutated copy has to be handed to it
    explicitly.
    """
    check = _load("check_publish_tags")
    tree = _mini_tree(tmp_path, "repo_sha_tags")
    # The clean copy must pass first, or the failing assertion below proves
    # nothing about the mutation.
    assert check.main(tree) == 0, "the unmutated copy must pass"

    workflow = tree / ".github" / "workflows" / "verisim-grocery.yml"
    original = workflow.read_text()
    mutated = original.replace(
        'OUT="$(bash .github/scripts/compute-push-tags.sh)"',
        'echo "tags=${IMAGE_NAME}:latest,${IMAGE_NAME}:${GITHUB_SHA}"',
    )
    # A mutation that changes nothing proves nothing (t_f6ce3eed): the compute
    # step has been reworded before, and a silent no-op here reads as "the gate
    # missed it" rather than "the plant never happened".
    assert mutated != original, "the SHA-only mutation must actually be planted"
    workflow.write_text(mutated)
    assert check.main(tree) != 0, (
        "an inlined :${GITHUB_SHA} tag computation must fail the gate — that is "
        "the t_4b05829c bug (18 of 28 registry tags were bare SHAs)"
    )


def test_publish_tag_gate_catches_a_missing_version_file(tmp_path):
    """RED: delete VERSION and the gate must fail rather than fall back to a SHA.

    The card's real complaint is that a publish can succeed while tagging the
    image with an opaque identifier. If losing VERSION silently degraded to the
    SHA, the gate would have to be rewritten to catch it — so losing it is a
    failure, asserted here.
    """
    check = _load("check_publish_tags")
    tree = _mini_tree(tmp_path, "repo_no_version")
    assert check.main(tree) == 0

    (tree / "VERSION").unlink()
    assert check.main(tree) != 0, "a missing VERSION must fail the gate"


def test_publish_tag_gate_catches_a_pyproject_drift(tmp_path):
    """Two files naming the same version is still two files — so a drift is loud.

    pyproject's version was 0.1.0 and had never been bumped, which is part of
    why nothing tracked a release number. Bumping it to match VERSION means the
    two must now agree, or the release name is ambiguous.
    """
    check = _load("check_publish_tags")
    tree = _mini_tree(tmp_path, "repo_version_drift")
    assert check.main(tree) == 0

    # Read the version to drift instead of naming one here. This used to
    # hardcode `version = "1.3.4"`, so on the next release (VERSION 1.3.4 ->
    # 1.3.5) the replace found nothing, no drift was planted, the gate rightly
    # returned 0, and this test failed the release push instead of the bug it
    # exists for (t_f6ce3eed). A mutation that changes nothing proves nothing,
    # so the plant itself is asserted.
    current = (tree / "VERSION").read_text().strip()
    pyproject = tree / "pyproject.toml"
    original = pyproject.read_text()
    drifted = original.replace(f'version = "{current}"', 'version = "0.1.0"', 1)
    assert drifted != original, (
        "the drift must actually be planted: pyproject.toml does not contain "
        f'version = "{current}"'
    )
    pyproject.write_text(drifted)

    assert check.main(tree) != 0, "a VERSION/pyproject drift must fail the gate"


# ── publish-tag-tests.sh case 7: the ambient-environment assertion ───────────

# The two forms of case 7's condition. The fixed one reads the child's summary
# AND its per-case verdict lines; the pre-fix one greps the transcript with `!`
# after `rm -f` deleted it, so grep exits 2 and the clause is true whatever the
# child printed (t_f9d451fc). Both are here so the teeth case can plant the
# pre-fix form and require a green — a test that only ever sees the fixed body
# cannot show that it detects the defect.
_PTT_FIXED_CLAUSE = (
    '  if [ "${ambient_rc}" -eq 0 ] \\\n'
    '     && [ "${ambient_failed}" = "0" ] \\\n'
    '     && [ "${ambient_fail_lines}" = "0" ]; then'
)
_PTT_PREFIXED_CLAUSE = (
    '  if [ "${ambient_rc}" -eq 0 ] && ! grep -qE \'^  FAIL\' "${AMBIENT_OUT}"; then'
)

# Child transcripts the stubbed `bash` prints instead of re-running the harness.
_PTT_CLEAN_CHILD = "  PASS  an innocent case\npublish-tag-tests: 19 passed, 0 failed\n"
_PTT_FAIL_LINE_CHILD = (
    "  PASS  an innocent case\n"
    "  FAIL  a case the child itself reported as failing\n"
    "publish-tag-tests: 19 passed, 0 failed\n"
)
_PTT_FAIL_SUMMARY_CHILD = "  PASS  an innocent case\npublish-tag-tests: 19 passed, 1 failed\n"


def _ptt_stub_bash(tmp_path):
    """A PATH entry whose `bash` fakes ONLY the harness's re-entry of itself.

    Case 7 runs the harness again as a child; that child is the thing under
    test, so it is replaced. Every other `bash` call (the fixtures' runs of
    compute-push-tags.sh) is delegated to the real interpreter, or cases 1-6
    would be faked as well and the harness would be green for no reason.
    """
    real = shutil.which("bash")
    assert real, "bash is required to run the tag harness"
    stub_dir = tmp_path / "ptt_stub_bin"
    stub_dir.mkdir(exist_ok=True)
    stub = stub_dir / "bash"
    stub.write_text(
        "#!/bin/bash\n"
        'if [ -n "${PTT_FAKE_CHILD:-}" ] && [ "$1" = "${PTT_HARNESS:-}" ]; then\n'
        '  cat "${PTT_FAKE_CHILD}"\n'
        "  exit 0\n"
        "fi\n"
        f'exec {shlex.quote(real)} "$@"\n',
        encoding="utf-8",
    )
    stub.chmod(0o755)
    return stub_dir, real


def _ptt_run_in_ambient_mode(tmp_path, tree, child_output, tag):
    """Run the harness with its own child re-entry stubbed to `child_output`."""
    harness = tree / ".github" / "scripts" / "publish-tag-tests.sh"
    stub_dir, real = _ptt_stub_bash(tmp_path)
    child = tmp_path / f"ptt_child_{tag}.out"
    child.write_text(child_output, encoding="utf-8")
    env = dict(os.environ)
    env["PATH"] = f"{stub_dir}{os.pathsep}{env.get('PATH', '')}"
    env["PTT_FAKE_CHILD"] = str(child)
    env["PTT_HARNESS"] = str(harness)
    return subprocess.run(
        [real, str(harness), str(tree)], capture_output=True, text=True, env=env,
    )


def _ptt_mini_tree(tmp_path, name):
    """Only what publish-tag-tests.sh reads: the two scripts plus VERSION."""
    tree = tmp_path / name
    (tree / ".github" / "scripts").mkdir(parents=True)
    for script in ("compute-push-tags.sh", "publish-tag-tests.sh"):
        shutil.copy2(REPO / ".github" / "scripts" / script,
                     tree / ".github" / "scripts" / script)
    shutil.copy2(REPO / "VERSION", tree / "VERSION")
    return tree


def test_ambient_environment_case_catches_a_failing_child(tmp_path):
    """RED: case 7 must go red on a child that prints FAIL while exiting 0.

    The case ran `rm -f "${AMBIENT_OUT}"` one line above the `grep` that read
    that file, so grep exited 2 ("No such file or directory"), `! grep` was true
    unconditionally, and the "no per-case FAIL lines" half of the assertion
    could never fail. It was rc=0 / 20-of-20 green, so the only visible symptom
    was a `grep:` line leaking into the blocking job's log (t_f9d451fc). The
    suite's final `[ "${FAIL}" -eq 0 ]` covers the case today, but a change that
    decouples the exit status from the FAIL counter would leave the clause
    silently vacuous — so it is asserted here, against a child that is deliberately
    contradictory: a FAIL line, and rc 0.

    This is the shape a stub `bash` on a PATH prefix exists for. The last block
    is the teeth: the same fixture against the pre-fix condition must stay GREEN,
    because a test that cannot distinguish the two bodies proves nothing.
    """
    harness = REPO / ".github" / "scripts" / "publish-tag-tests.sh"

    # The fixture must not be why the case fails: a clean child is 20/20, and
    # no `grep: … No such file or directory` line appears anywhere.
    clean = _ptt_run_in_ambient_mode(tmp_path, REPO, _PTT_CLEAN_CHILD, "clean")
    assert clean.returncode == 0, clean.stdout + clean.stderr
    assert "publish-tag-tests: 20 passed, 0 failed" in clean.stdout, clean.stdout
    assert "No such file or directory" not in clean.stdout + clean.stderr, (
        "the harness must not grep a file it has already deleted (t_f9d451fc):\n"
        + clean.stdout + clean.stderr
    )

    # A FAIL verdict line with rc=0 — only the per-case clause can catch it.
    noisy = _ptt_run_in_ambient_mode(tmp_path, REPO, _PTT_FAIL_LINE_CHILD, "fail_line")
    assert noisy.returncode != 0, (
        "case 7 stayed green on a child that printed a FAIL line while exiting 0: "
        "the assertion is dead again (t_f9d451fc)\n" + noisy.stdout
    )
    assert ("  FAIL  the result is identical under a hostile ambient environment"
            in noisy.stdout), noisy.stdout

    # The child's own summary is read independently. This is the future change
    # the card names: rc decoupled from the FAIL counter.
    summary = _ptt_run_in_ambient_mode(
        tmp_path, REPO, _PTT_FAIL_SUMMARY_CHILD, "fail_summary")
    assert summary.returncode != 0, (
        "case 7 accepted a child whose summary says '1 failed'\n" + summary.stdout
    )

    # TEETH: plant the pre-fix condition and require the SAME fixture to pass.
    tree = _ptt_mini_tree(tmp_path, "repo_pre_fix_ambient")
    victim = tree / ".github" / "scripts" / "publish-tag-tests.sh"
    original = victim.read_text(encoding="utf-8")
    mutated = original.replace(_PTT_FIXED_CLAUSE, _PTT_PREFIXED_CLAUSE)
    assert mutated != original, (
        "the pre-fix condition must actually be planted — the harness's case 7 "
        "block no longer contains:\n" + _PTT_FIXED_CLAUSE
    )
    victim.write_text(mutated, encoding="utf-8")
    dead = _ptt_run_in_ambient_mode(tmp_path, tree, _PTT_FAIL_LINE_CHILD, "dead")
    assert dead.returncode == 0, (
        "the pre-fix body must stay green on this fixture — that is the defect "
        "(an assertion that cannot fail); if it goes red, the assertions above "
        "are not measuring the FAIL-line clause\n" + dead.stdout
    )
    assert "publish-tag-tests: 20 passed, 0 failed" in dead.stdout, dead.stdout


# ── the dev UI host port default (t_09b6db23) ──────────────────────────────

def _switch_support_ui_default(script: str, port: str) -> str:
    """Rewrite support's `UI_PORT_DEFAULT` in a copy of switch.sh.

    Only the support branch may change: `UI_PORT_DEFAULT=8502` also appears in
    the gas-station branch, and a global replace would plant a second defect
    (gas-station's default) into a test about support's.
    """
    start = script.index("\n  support)\n")
    end = script.index("\n    ;;\n", start)
    branch = script[start:end]
    patched = branch.replace("UI_PORT_DEFAULT=8503", f"UI_PORT_DEFAULT={port}", 1)
    assert patched != branch, "the support branch must name its UI default"
    return script[:start] + patched + script[end:]


def _replant_support_ui_8502(tree: pathlib.Path) -> None:
    """Put the pre-fix 8502 default back in every copy support owns."""
    for name in ("compose.yaml", "compose.test.yaml"):
        path = tree / "support" / name
        text = path.read_text().replace(
            "${VERISIM_SUPPORT_UI_PORT:-8503}", "${VERISIM_SUPPORT_UI_PORT:-8502}")
        assert "${VERISIM_SUPPORT_UI_PORT:-8502}" in text, (
            f"{name} must carry support's UI default for the plant to land")
        path.write_text(text)

    switch = tree / "switch.sh"
    switch.write_text(_switch_support_ui_default(switch.read_text(), "8502"))


def test_dev_ui_host_ports_are_distinct_and_agree_with_switch_sh():
    """Every industry writes its dev UI port three times; all three must agree.

    support defaulted its dev UI to 8502 — the port gas-station's dev UI already
    publishes — so `./switch.sh dev gas-station` then `./switch.sh dev support`
    died with `Bind for 0.0.0.0:8502 failed`, which reads like a broken stack.
    The defect was a default nobody compared, so this gate compares them:
    grocery 8501, gas-station 8502, support 8503.
    """
    check = _load("check_dev_ports")
    assert check.main(REPO) == 0, "the dev ui port gate failed on a clean checkout"


def test_dev_ui_port_gate_names_the_industry_order():
    """The clean run must report the three measured defaults, not just `OK`."""
    check = _load("check_dev_ports")
    assert check.main(REPO) == 0
    _, defaults = check.check(REPO)
    assert defaults == {"grocery": 8501, "gas-station": 8502, "support": 8503}, (
        defaults)


def test_dev_ui_port_gate_catches_the_replanted_8502(tmp_path, capsys):
    """RED: re-plant support's 8502 and the distinctness check must fail.

    That is the exact pre-fix state: all three copies of support's default say
    8502, so the per-industry agreement rules pass and only the cross-industry
    comparison can catch it.
    """
    check = _load("check_dev_ports")
    tree = _mini_tree(tmp_path, "repo_support_ui_8502")
    assert check.main(tree) == 0, "the unmutated copy must pass"
    capsys.readouterr()                      # drop the clean run's output

    _replant_support_ui_8502(tree)

    assert check.main(tree) == 1, (
        "support and gas-station both claiming 8502 must fail the gate — that is "
        "the collision this card exists for")
    out = capsys.readouterr().out
    assert "dev ui host port 8502 is claimed by gas-station and support" in out, out
    assert "Bind for 0.0.0.0:8502 failed" in out, out


def test_dev_ui_port_gate_catches_switch_sh_drift(tmp_path, capsys):
    """RED: switch.sh's copy of the default must match the compose files.

    The script prints a URL from UI_PORT_DEFAULT and exports it into compose, so
    a stale value is either a URL nobody serves or an override the stack honours
    under a name the port checker never sees.
    """
    check = _load("check_dev_ports")
    tree = _mini_tree(tmp_path, "repo_support_switch_drift")
    assert check.main(tree) == 0, "the unmutated copy must pass"
    capsys.readouterr()

    switch = tree / "switch.sh"
    switch.write_text(_switch_support_ui_default(switch.read_text(), "8502"))

    assert check.main(tree) == 1, "a switch.sh/compose drift must fail the gate"
    out = capsys.readouterr().out
    assert ("switch.sh UI_PORT_DEFAULT=8502 disagrees with support/compose.yaml's "
            "UI default 8503") in out, out


# ── the build-and-push usage header (t_c563d2e1) ────────────────────────────

BUILD_PUSH = REPO / "build-and-push.sh"


def _build_push_case_arms(script_text):
    """The industries the script actually publishes, read from its case block."""
    block = re.search(r'case "\$INDUSTRY" in\n(.*?)\nesac', script_text, re.S)
    assert block, "build-and-push.sh has no INDUSTRY case block"
    arms = re.findall(r"^  ([a-z][a-z-]*)\)$", block.group(1), re.M)
    assert arms, "the INDUSTRY case block names no industries"
    return arms


def _build_push_usage_header(script_text):
    """The industries the usage header tells a reader it can publish."""
    header = re.search(r"^# Usage:\n(.*?)^# ==", script_text, re.S | re.M)
    assert header, "build-and-push.sh has no usage header"
    return re.findall(r"^#   bash build-and-push\.sh ([a-z][a-z-]*)",
                      header.group(1), re.M)


def _undocumented_industries(script_text):
    documented = set(_build_push_usage_header(script_text))
    return [i for i in _build_push_case_arms(script_text) if i not in documented]


def test_build_push_usage_header_offers_every_publishable_industry():
    """The header is the only place a reader learns what this script publishes.

    support was a live case arm (smiti/verisim-support, support/standalone) from
    the initial import while the header listed two industries — so a developer
    reading it concluded support is not publishable.
    """
    script = BUILD_PUSH.read_text()
    arms = _build_push_case_arms(script)
    assert "support" in arms, "support is no longer a case arm — update this test"
    assert _undocumented_industries(script) == [], (
        "build-and-push.sh publishes these industries with no usage line: "
        f"{_undocumented_industries(script)}")


def test_build_push_usage_check_catches_a_dropped_industry():
    """RED: the pre-fix header — support publishable, support undocumented — fails."""
    script = BUILD_PUSH.read_text()
    support_lines = re.findall(r"^#   bash build-and-push\.sh support.*\n", script, re.M)
    assert len(support_lines) == 2, support_lines
    pre_fix = script.replace("".join(support_lines), "")

    assert _undocumented_industries(pre_fix) == ["support"], (
        "the comparison must catch the exact header this card fixed")


# ── the push prompt must read EOF as a decline (t_43ecdd41) ────────────────
#
# The script ends with `read -r -p "Push to Docker Hub? [y/N]" confirm`. `read`
# returns 1 at end-of-input, and under `set -e` that killed the script with
# status 1 *after* `docker build` and `docker tag` had succeeded and without the
# "Skipped push" line — so a caller with a non-tty stdin saw a green build as a
# failed run. EOF is a decline; only y/Y pushes.

FIXED_READ = 'read -r -p "Push to Docker Hub? [y/N] " confirm || confirm=n'
PRE_FIX_READ = 'read -r -p "Push to Docker Hub? [y/N] " confirm'


def _stub_docker(tmp_path):
    """PATH prefix with docker + sleep stubs: no image builds, no poll waits.

    `docker run -d` must answer a container id and the health probe (`... curl`)
    must answer 200, or the script exits at the smoke test before the prompt.
    The log records every call, so a test can tell a push from a skip.
    """
    bindir = tmp_path / "stub-bin"
    bindir.mkdir()
    log = tmp_path / "docker.log"
    docker = bindir / "docker"
    docker.write_text(
        "#!/bin/sh\n"
        f'printf \'%s\\n\' "$*" >> "{log}"\n'
        'case "$*" in\n'
        "  *curl*) printf '200' ;;\n"
        "  *'run -d'*) printf 'fake_container_id\\n' ;;\n"
        "esac\n"
        "exit 0\n")
    docker.chmod(0o755)
    sleep = bindir / "sleep"
    sleep.write_text("#!/bin/sh\nexit 0\n")
    sleep.chmod(0o755)
    return bindir, log


def _run_build_push(script, bindir, stdin_text=None):
    """Run the script against the stubs; stdin_text=None means /dev/null (EOF)."""
    argv = ["bash", str(script), "support", "1.3.4"]
    env = {**os.environ, "PATH": f"{bindir}:{os.environ['PATH']}"}
    if stdin_text is None:
        return subprocess.run(argv, stdin=subprocess.DEVNULL,
                              capture_output=True, text=True, env=env)
    return subprocess.run(argv, input=stdin_text,
                          capture_output=True, text=True, env=env)


def test_build_push_eof_at_the_push_prompt_declines_and_exits_zero(tmp_path):
    """RED on the pre-fix script: rc=1, no "Skipped push", after a green build."""
    bindir, log = _stub_docker(tmp_path)
    result = _run_build_push(BUILD_PUSH, bindir)  # stdin=DEVNULL → read hits EOF

    assert result.returncode == 0, (
        "an empty stdin must mean 'skip', not a failed run:\n"
        + result.stdout + result.stderr)
    assert ("Skipped push. Image available locally as "
            "smiti/verisim-support:1.3.4") in result.stdout, result.stdout
    assert "-f support/standalone/Dockerfile" in log.read_text()
    assert "-t smiti/verisim-support:1.3.4" in log.read_text()
    assert "tag smiti/verisim-support:1.3.4 smiti/verisim-support:latest" in log.read_text()
    assert "push " not in log.read_text(), "EOF must never push"


@pytest.mark.parametrize("answer", ["y\n", "Y\n"])
def test_build_push_pushes_only_on_y(tmp_path, answer):
    bindir, log = _stub_docker(tmp_path)
    result = _run_build_push(BUILD_PUSH, bindir, answer)

    assert result.returncode == 0, result.stdout + result.stderr
    calls = log.read_text()
    assert "push smiti/verisim-support:1.3.4" in calls, calls
    assert "push smiti/verisim-support:latest" in calls, calls
    assert "Pushed smiti/verisim-support:1.3.4 and smiti/verisim-support:latest" in result.stdout


@pytest.mark.parametrize("answer", ["\n", "n\n", "N\n", "no\n", "yes\n"])
def test_build_push_skips_on_anything_other_than_y(tmp_path, answer):
    """Only y/Y pushes. (`read` strips leading whitespace, so " y" is a y.)"""
    bindir, log = _stub_docker(tmp_path)
    result = _run_build_push(BUILD_PUSH, bindir, answer)

    assert result.returncode == 0, result.stdout + result.stderr
    assert "Skipped push. Image available locally as smiti/verisim-support:1.3.4" in result.stdout
    assert "push " not in log.read_text(), f"{answer!r} must not push"


def test_build_push_teeth_the_unhandled_read_still_fails(tmp_path):
    """The fix is the `|| confirm=n`: the same script without it exits 1 at EOF."""
    bindir, _ = _stub_docker(tmp_path)
    text = BUILD_PUSH.read_text()
    assert FIXED_READ in text, "the EOF-handling read is gone — update this test"

    pre_fix = tmp_path / "build-and-push-prefix.sh"
    pre_fix.write_text(text.replace(FIXED_READ, PRE_FIX_READ))
    result = _run_build_push(pre_fix, bindir)

    assert result.returncode == 1, (
        "the pre-fix `read` must still fail at EOF, or this test proves nothing:\n"
        + result.stdout + result.stderr)
    assert "Skipped push" not in result.stdout


# ── one publish script, and every arm's Dockerfile must resolve (t_92afdd95) ─
#
# `grocery/build-and-push.sh` was a stale second copy of the root script. It kept
# its own `cd "$SCRIPT_DIR/.."` and its own `-f verisim-grocery/standalone/
# Dockerfile` — a path that only exists under the /opt/stacks layout no host has
# (measured on the brain host and the dev slot, 2026-11-29). From where the file
# was committed that resolves to <repo>/verisim-grocery/…, which does not exist,
# so `docker build` failed before building anything and bash exited 1; and it
# never received the EOF fix the root script did (t_6f4fa895). Nothing in the
# repo called it, so it was deleted rather than repaired. These cases keep it
# deleted and keep the surviving script's arm→Dockerfile mapping resolvable from
# the build context — the defect class, not one path.

def _publish_scripts(root):
    """Every build-and-push.sh in a checkout, ignoring VCS/worktree dirs."""
    ignore = {".git", ".worktrees", "__pycache__"}
    found = []
    for path in root.rglob("build-and-push.sh"):
        rel = path.relative_to(root)
        if not ignore & set(rel.parts):
            found.append(rel)
    return sorted(found)


def test_the_repo_has_exactly_one_build_push_script():
    """One publish script. A per-industry copy is drift by construction."""
    assert _publish_scripts(REPO) == [pathlib.Path("build-and-push.sh")], (
        "a second build-and-push.sh has reappeared — the root script publishes "
        "every industry, so wire yours into its case block instead of copying it")


def test_build_push_script_scan_catches_a_reintroduced_sibling(tmp_path):
    """RED: the scan must find the exact file this card deleted."""
    root = tmp_path / "repo"
    (root / "grocery").mkdir(parents=True)
    (root / "build-and-push.sh").write_text("#!/bin/bash\n")
    assert _publish_scripts(root) == [pathlib.Path("build-and-push.sh")]

    (root / "grocery" / "build-and-push.sh").write_text("#!/bin/bash\n")
    assert pathlib.Path("grocery/build-and-push.sh") in _publish_scripts(root)

    hooks = root / ".git" / "hooks"
    hooks.mkdir(parents=True)
    (hooks / "build-and-push.sh").write_text("#!/bin/bash\n")
    assert pathlib.Path(".git/hooks/build-and-push.sh") not in _publish_scripts(root)


def _dockerfile_arms(script_text):
    """(industry, image, dockerfile) for every case arm that builds an image."""
    arms = re.findall(r"^  ([a-z][a-z-]*)\)\n    IMAGE=(\S+)\n    DOCKERFILE=(\S+)$",
                      script_text, re.M)
    assert arms, "build-and-push.sh has no IMAGE/DOCKERFILE case arm"
    return arms


def _bad_dockerfile_arms(root, arms):
    """Arms whose Dockerfile is absent from the build context, or belongs to another industry."""
    bad = []
    for industry, _image, dockerfile in arms:
        if not (root / dockerfile).is_file():
            bad.append(f"{industry} -> {dockerfile} (no such file)")
        elif dockerfile.split("/")[0] != industry:
            bad.append(f"{industry} -> {dockerfile} (outside {industry}/)")
    return bad


def test_every_publishable_arm_names_a_dockerfile_that_resolves():
    arms = _dockerfile_arms(BUILD_PUSH.read_text())
    assert {i for i, _, _ in arms} >= {"grocery", "gas-station", "support"}, arms
    assert _bad_dockerfile_arms(REPO, arms) == [], (
        "these case arms name a Dockerfile the repo-root build context cannot "
        f"resolve: {_bad_dockerfile_arms(REPO, arms)}")


def test_dockerfile_arm_check_catches_the_legacy_stacks_path():
    """RED: the deleted sibling's `-f verisim-grocery/standalone/Dockerfile`."""
    legacy = [("grocery", "smiti/verisim-grocery",
               "verisim-grocery/standalone/Dockerfile")]
    assert _bad_dockerfile_arms(REPO, legacy) == [
        "grocery -> verisim-grocery/standalone/Dockerfile (no such file)"]
    assert _bad_dockerfile_arms(REPO, _dockerfile_arms(BUILD_PUSH.read_text())) == []


# ── deploy-slot-snapshot.sh: where the snapshot root comes from (t_2511b438) ──
# The root used to be a literal in the script, so a host directory travelled in a
# tree bound for the public mirror and every publish needed a human to re-accept
# it. It now comes from the deployment. These cases pin both halves: the file
# names no host path, and the three ways a deployment may state one all work.

SNAPSHOT = REPO / "scripts" / "deploy-slot-snapshot.sh"

# ── the disclosure guard: the FILE, not the help text (t_90ed67ab) ────────────
# The scanner that gates the public mirror (`mirror-scan.sh` in the deploy repo;
# its own comment says "THE TABLE IS THE POLICY") reports `review` for the LAN
# addresses, internal paths and internal host names an estate leaks into a tree
# it publishes. This is a copy of the parts of that table these two files can
# carry, kept here so the rule is enforced at commit time rather than at publish
# time — a disclosure has to be scrubbed before it ships, not accepted.
#
# It is built from pieces on purpose. This test file lives in the tree the
# scanner reads, so a literal LAN address or `<internal product root>` in a
# fixture would be a fresh finding of exactly the shape the guard exists to
# catch. A regex whose dots are character classes matches the same text without
# ever spelling it. Keep the same discipline in anything you add here.
_OCTET = r"[0-9]{1,3}"
_LAN_IP = re.compile(
    r"(?:^|[^0-9.])("
    + r"192[.]168[.]" + _OCTET + r"[.]" + _OCTET
    + r"|172[.](?:1[6-9]|2[0-9]|3[01])[.]" + _OCTET + r"[.]" + _OCTET
    # Carrier-grade NAT (RFC 6598) is the fourth `lan-ip` alternative in the
    # scanner's table; a tailnet address is the same disclosure as a private
    # one, so porting only three arms left a hole a CGNAT address could pass
    # through (t_90ed67ab review round 1). No network literal here — this file
    # ships in the tree the scanner reads.
    + r"|100[.](?:6[4-9]|[7-9][0-9]|1[01][0-9]|12[0-7])[.]" + _OCTET + r"[.]" + _OCTET
    + r"|10[.]" + _OCTET + r"[.]" + _OCTET + r"[.]" + _OCTET
    + r")(?:[^0-9]|$)"
)
_INTERNAL_PATH = re.compile(
    r"/opt/(?:data-lab|verisim|tradelab|project-data-dock)"
    + r"|/home/" + "smitimus"
    + r"|~/" + r"deploy/mirror"
    + r"|[.]hermes/(?:profiles|skills|memories|cron|scripts)"
)
_INTERNAL_HOST = re.compile(
    r"[a-z0-9-]+[.](?:afastbox[.]com|lan|local|internal|home[.]arpa|corp|intranet)\b",
    re.IGNORECASE,
)
_DOCKER_HOST_ALIAS = re.compile(r"host[.]docker[.]internal", re.IGNORECASE)

_DISCLOSURE_TABLE = (
    ("lan-ip", _LAN_IP),
    ("internal-path", _INTERNAL_PATH),
    ("internal-host", _INTERNAL_HOST),
    ("docker-host-alias", _DOCKER_HOST_ALIAS),
)

# The scanner reads every added line of the whole tree; these are the two files
# that carried this class of finding, and the ones a future edit puts it back
# into. `--help` is not a proxy for either of them.
DISCLOSURE_GUARDED_FILES = (
    pathlib.Path("scripts") / "deploy-slot-snapshot.sh",
    pathlib.Path(".github") / "workflows" / "verisim-support.yml",
)


def _disclosure_findings(path, root):
    """`<file>:<line>: <class>: <text>` for each disclosure shape in one file."""
    rel = path.relative_to(root).as_posix()
    findings = []
    for lineno, line in enumerate(path.read_text().splitlines(), 1):
        for name, pattern in _DISCLOSURE_TABLE:
            if pattern.search(line):
                findings.append(f"{rel}:{lineno}: {name}: {line.strip()[:120]}")
    return findings


def _run_snapshot(args, env_extra, cwd):
    env = {k: v for k, v in os.environ.items()
           if k not in ("VERISIM_SNAPSHOT_ROOT", "VERISIM_SLOTS_CONF")}
    env.update(env_extra)
    return subprocess.run(["bash", str(SNAPSHOT), *args],
                          capture_output=True, text=True, env=env, cwd=str(cwd))


def _snapshot_dry_run(tmp_path, env_extra):
    return _run_snapshot(["local", "HEAD", "--dry-run", "--repo", str(REPO)],
                         env_extra, tmp_path)


def test_snapshot_usage_documents_no_host_directory(tmp_path):
    """`--help` must not print a default root: the default is the deployment's.

    The help text alone is not this assertion. The body that shipped printed no
    root in `--help` while carrying a host path in `DEST_DEFAULT` and a LAN
    address in a comment, so a help-only case was green over exactly the shape
    the file was scrubbed for (t_90ed67ab). Read the file too.
    """
    result = _run_snapshot(["--help"], {}, tmp_path)
    assert result.returncode == 0, result.stderr
    assert "/opt/" not in result.stdout, (
        "--help names a host directory; the root comes from --dest, "
        "VERISIM_SNAPSHOT_ROOT or slots.conf, never from this file:\n" + result.stdout)
    findings = _disclosure_findings(SNAPSHOT, REPO)
    assert findings == [], (
        "the script names a host directory or address even though --help does "
        "not print one; the scanner reads the file, not its help text:\n  "
        + "\n  ".join(findings))


def test_published_sources_carry_no_scanner_disclosure():
    """The two files this class of finding shipped in are clean, line by line."""
    findings = []
    for rel in DISCLOSURE_GUARDED_FILES:
        path = REPO / rel
        assert path.is_file(), f"{rel} is gone; this guard is stale"
        findings += _disclosure_findings(path, REPO)
    assert findings == [], (
        "these files are bound for the public mirror and match the scanner's "
        "disclosure table; a `--help` assertion cannot see a comment or a "
        "shipped default:\n  " + "\n  ".join(findings))


def test_disclosure_guard_fails_on_the_pre_fix_body(tmp_path):
    """RED CONTROL: a copy of the body that shipped must be named `file:line`.

    Assembled here rather than committed, and not the author's fixture: the
    four shapes below are the pre-fix body's own lines (a host-root default, a
    LAN address, a CGNAT address and a docker host alias), so a guard that
    passes this copy is the defect, not the fix.
    """
    host_default = "/opt/" + "verisim" + "-support-src"
    lan_address = ".".join(("192", "168", "3", "6"))
    # The scanner's lan-ip row also covers the CGNAT range (RFC 6598); a guard
    # that ports only the RFC1918 arms is green over a tailnet address
    # (t_90ed67ab).
    cgnat_address = ".".join(("100", "64", "12", "7"))
    docker_alias = ".".join(("host", "docker", "internal"))
    body = "\n".join([
        "#!/usr/bin/env bash",
        "set -euo pipefail",
        "DEST_DEFAULT=" + host_default,
        "#   <slot>   ssh target (`dev`, `106`, `root@" + lan_address + "`), or `local`",
        "#   cgnat    " + cgnat_address + " (carrier-grade NAT)",
        'CANDIDATE_URLS="http://' + docker_alias + ':8010"',
        "",
    ])
    victim = tmp_path / DISCLOSURE_GUARDED_FILES[0]
    victim.parent.mkdir(parents=True)
    victim.write_text(body)
    findings = _disclosure_findings(victim, tmp_path)
    assert findings, "the guard is green over the pre-fix body — that is the defect"
    named = {f.split(": ")[0] for f in findings}
    assert "scripts/deploy-slot-snapshot.sh:3" in named, findings  # the default root
    assert "scripts/deploy-slot-snapshot.sh:4" in named, findings  # the LAN address
    assert "scripts/deploy-slot-snapshot.sh:5" in named, findings  # the CGNAT address
    assert "scripts/deploy-slot-snapshot.sh:6" in named, findings  # the docker alias


def test_snapshot_refuses_when_the_deployment_names_no_root(tmp_path):
    """No --dest, no env, an empty registry -> stop before staging anything."""
    conf = tmp_path / "slots.conf"
    conf.write_text("# slot  snapshot-root\n")
    result = _snapshot_dry_run(tmp_path, {"VERISIM_SLOTS_CONF": str(conf)})
    assert result.returncode == 1, result.stdout + result.stderr
    assert "--dest" in result.stderr and "slots.conf" in result.stderr, result.stderr
    assert "dry run" not in result.stdout, (
        "it planned a deploy with no root — the refusal must come first:\n"
        + result.stdout)


def test_snapshot_takes_its_root_from_the_slot_registry(tmp_path):
    dest = tmp_path / "snapshot"
    conf = tmp_path / "slots.conf"
    conf.write_text(f"# slot  snapshot-root\nlocal  {dest}\n")
    result = _snapshot_dry_run(tmp_path, {"VERISIM_SLOTS_CONF": str(conf)})
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"local:{dest}" in result.stdout, result.stdout
    assert "dry run — nothing was written" in result.stdout, result.stdout


def test_snapshot_takes_its_root_from_the_environment(tmp_path):
    dest = tmp_path / "from-env"
    result = _snapshot_dry_run(tmp_path, {
        "VERISIM_SNAPSHOT_ROOT": str(dest),
        "VERISIM_SLOTS_CONF": str(tmp_path / "absent.conf"),
    })
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"local:{dest}" in result.stdout, result.stdout


def test_snapshot_dest_still_wins_over_the_registry(tmp_path):
    conf = tmp_path / "slots.conf"
    conf.write_text(f"local  {tmp_path / 'from-registry'}\n")
    dest = tmp_path / "explicit"
    result = _run_snapshot(["local", "HEAD", "--dry-run", "--repo", str(REPO),
                            "--dest", str(dest)],
                           {"VERISIM_SLOTS_CONF": str(conf),
                            "VERISIM_SNAPSHOT_ROOT": str(tmp_path / "from-env")},
                           tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"local:{dest}" in result.stdout, result.stdout


# ── the postgres initdb directory (t_66c4819b) ──────────────────────────────

def test_initdb_check_passes_on_the_repo():
    """base/db applies grocery's schema only to `grocery`.

    The entrypoint applies every TOP-LEVEL *.sql in /docker-entrypoint-initdb.d
    to $POSTGRES_DB and does not recurse, so the grocery schema has to live in a
    subdirectory that 02_grocery.sh names.
    """
    check = _load("check_postgres_initdb")
    assert check.main(REPO) == 0, "the initdb guard failed on a clean checkout"


def test_initdb_guard_catches_the_grocery_schema_applied_to_gas_station(tmp_path, capsys):
    """RED: the pre-fix layout, exactly as it shipped.

    `03_grocery_schema.sql` sat next to `init.sql`, so the entrypoint applied
    grocery's schema to gas_station; init.sql then died on its first
    `CREATE TABLE hr.locations` ("relation already exists"), `restart: always`
    came back onto a non-empty data dir and printed "Skipping initialization".
    The volume stays wrong forever and /health still says healthy.
    """
    check = _load("check_postgres_initdb")
    tree = _mini_tree(tmp_path, "repo_initdb_prefix")
    assert check.main(tree) == 0, "the unmutated copy must pass"

    db = tree / "base" / "db"
    (db / "grocery" / "03_grocery_schema.sql").rename(db / "03_grocery_schema.sql")
    script = db / "02_grocery.sh"
    original = script.read_text()
    mutated = original.replace(
        "/docker-entrypoint-initdb.d/grocery/03_grocery_schema.sql",
        "/docker-entrypoint-initdb.d/03_grocery_schema.sql")
    assert mutated != original, "the plant must move the script's path too"
    script.write_text(mutated)

    assert check.main(tree) == 1, (
        "the pre-fix layout must fail the guard — it is the t_66c4819b defect")
    out = capsys.readouterr().out
    assert "ALSO sits at the top level" in out, out
    assert "declares `Database: grocery`" in out, out
    assert "of the same tables" in out and "hr.locations" in out, out


def test_initdb_guard_catches_a_top_level_schema_for_another_database(tmp_path, capsys):
    """RED (rule 2 alone): a top-level .sql that names a different database.

    Nothing references this file and it collides with nothing, so only the
    declared-database rule can catch it — the entrypoint would apply it to
    $POSTGRES_DB all the same.
    """
    check = _load("check_postgres_initdb")
    tree = _mini_tree(tmp_path, "repo_initdb_other_db")
    assert check.main(tree) == 0

    (tree / "base" / "db" / "extra.sql").write_text(
        "-- Database: grocery\nCREATE SCHEMA IF NOT EXISTS extra;\n")

    assert check.main(tree) == 1, "a top-level schema for another database must fail"
    out = capsys.readouterr().out
    assert "declares `Database: grocery`" in out, out
    assert "$POSTGRES_DB (gas_station)" in out, out


def test_initdb_guard_catches_two_top_level_schemas_creating_one_table(tmp_path, capsys):
    """RED (rule 3 alone): the headers agree, the tables do not.

    A second file declaring `Database: gas_station` would be applied to the right
    database and still collide — this is the rule that catches the abort whatever
    the headers say.
    """
    check = _load("check_postgres_initdb")
    tree = _mini_tree(tmp_path, "repo_initdb_collision")
    assert check.main(tree) == 0

    (tree / "base" / "db" / "second.sql").write_text(
        "-- Database: gas_station\nCREATE TABLE hr.locations (x int);\n")

    assert check.main(tree) == 1, "two top-level schemas creating one table must fail"
    out = capsys.readouterr().out
    assert "of the same tables" in out, out
    assert "hr.locations" in out, out
    assert "declares `Database:`" not in out, out


def test_initdb_guard_catches_a_script_applying_a_file_it_does_not_have(tmp_path, capsys):
    """RED (rule 1's other half): the move still has to land on a real file.

    A schema moved into a subdirectory that 02_grocery.sh does not name (or names
    wrongly) leaves `grocery` empty — the same class of silent wrongness, one
    step later.
    """
    check = _load("check_postgres_initdb")
    tree = _mini_tree(tmp_path, "repo_initdb_missing_file")
    assert check.main(tree) == 0

    script = tree / "base" / "db" / "02_grocery.sh"
    original = script.read_text()
    mutated = original.replace("grocery/03_grocery_schema.sql",
                               "grocery/04_grocery_schema.sql")
    assert mutated != original, "the plant must rename the applied path"
    script.write_text(mutated)

    assert check.main(tree) == 1, "a script applying an absent file must fail"
    assert "has no such file" in capsys.readouterr().out


def test_initdb_guard_is_not_vacuous(tmp_path, capsys):
    """RED: no initdb mount, or no top-level *.sql, fails instead of passing.

    The rule is about what the entrypoint does with top-level *.sql; if either
    half disappears the check would return 0 having read nothing.
    """
    check = _load("check_postgres_initdb")

    no_mount = _mini_tree(tmp_path, "repo_initdb_no_mount")
    compose = no_mount / "base" / "compose.yaml"
    doc = yaml.safe_load(compose.read_text())
    volumes = doc["services"]["verisim-base-postgres"]["volumes"]
    doc["services"]["verisim-base-postgres"]["volumes"] = [
        v for v in volumes if "docker-entrypoint-initdb.d" not in v]
    assert doc["services"]["verisim-base-postgres"]["volumes"] != volumes
    compose.write_text(yaml.safe_dump(doc, sort_keys=False))

    assert check.main(no_mount) == 1, "an initdb mount that vanished must fail"
    assert "no compose service mounts a directory" in capsys.readouterr().out

    no_sql = _mini_tree(tmp_path, "repo_initdb_no_sql")
    (no_sql / "base" / "db" / "init.sql").unlink()
    assert check.main(no_sql) == 1, "no top-level *.sql must fail, not pass quietly"
    assert "no top-level *.sql" in capsys.readouterr().out


# ── image size: nothing unread ships (t_1440eff1) ────────────────────────────
#
# Measured on grocery 1.3.8 before this gate existed: the published image was
# 1451 MB and 345 MB of it was bytes no runtime path reads — pip-compiled .pyc
# (194 MB), each dependency's own test suite (51 MB), gcc + libpq-dev installed
# for a psycopg2-binary wheel that compiles nothing (187 MB in the split api
# images, which never removed them), and the 39 MB PostgreSQL cluster apt creates
# that entrypoint.sh never uses — it initdb's into /var/lib/postgresql/data.
#
# Textual gates on purpose, for the same reason test_boot_gate_wiring.py is
# textual: a Dockerfile has no unit test, and this regression is invisible until
# somebody measures the image again. Every case below has teeth — each one
# mutates real Dockerfile text and asserts the detector names the offence.

def _dockerfiles(root=None):
    """Every Dockerfile in the checkout, as (relative path, text)."""
    root = pathlib.Path(root or REPO)
    files = sorted(root.glob("*/*/Dockerfile"))
    assert len(files) >= 9, f"found only {len(files)} Dockerfiles — the glob is wrong"
    return [(f.relative_to(root).as_posix(), f.read_text()) for f in files]


def _code_only(text):
    """The Dockerfile without its comment lines.

    Scanning prose too would let a comment that MENTIONS --no-compile keep the
    gate green after the flag itself was dropped, and would let the word "gcc" in
    an explanation of this very change read as a toolchain install.
    """
    return "\n".join(ln for ln in text.splitlines() if not ln.lstrip().startswith("#"))


def _image_size_offences(text):
    """Deletions this Dockerfile is missing, as short reasons. Empty = clean."""
    code = _code_only(text)
    bad = []
    if "pip install" in code and "--no-compile" not in code:
        bad.append("pip install without --no-compile (pip writes .pyc for a stack "
                   "that loads a fraction of it once per boot)")
    # A toolchain is only needed when something compiles. psycopg2-binary ships
    # its own libpq, so gcc/libpq-dev here is 187 MB of unused compiler.
    if re.search(r"apt-get\s+install[\s\S]{0,400}?(libpq-dev|\bgcc\b)", code):
        bad.append("installs gcc/libpq-dev (psycopg2-binary compiles nothing at "
                   "build time)")
    return bad


def _standalone_offences(text):
    """The deletions a published image needs, as reasons when one is absent."""
    code = _code_only(text)
    required = (
        ("--no-compile", "the venv installs bytecode nothing reads"),
        ("-name '__pycache__'", "pip's .pyc is never deleted"),
        ("apt-get purge -y gnupg gnupg-l10n curl",
         "the PGDG key tools (gnupg/curl) stay in the runtime layer"),
        ("/var/lib/postgresql/18",
         "apt's unused PostgreSQL cluster stays in the image"),
        ("/usr/share/i18n", "locale source data stays after locale-gen"),
    )
    return [why for needle, why in required if needle not in code]


def _control_panel_offences(root):
    """Owner decision (Chris, 2026-12-07): the Streamlit control panel is product
    surface, not dead weight. An image without it is a separate headless build,
    never a size win — so a prune that deletes it has to fail here first."""
    bad = []
    for rel, text in _dockerfiles(root):
        if not rel.endswith("/standalone/Dockerfile"):
            continue
        product = rel.split("/")[0]
        requirements = (pathlib.Path(root) / product / "standalone" / "requirements.txt").read_text()
        conf = (pathlib.Path(root) / product / "standalone" / "supervisord.conf").read_text()
        if "streamlit" not in requirements:
            bad.append(f"{product}: streamlit dropped from the image requirements")
        if "COPY base/ui/app.py /app/ui/app.py" not in _code_only(text):
            bad.append(f"{product}: the UI app is no longer copied into the image")
        if "[program:ui]" not in conf:
            bad.append(f"{product}: supervisord no longer runs the UI")
    return bad


def test_no_dockerfile_ships_unread_bytes():
    offences = {rel: bad for rel, text in _dockerfiles() if (bad := _image_size_offences(text))}
    assert not offences, offences


def test_standalone_images_delete_what_apt_and_pip_leave_behind():
    standalone = [(rel, t) for rel, t in _dockerfiles() if rel.endswith("/standalone/Dockerfile")]
    assert [rel for rel, _ in standalone] == [
        "gas-station/standalone/Dockerfile",
        "grocery/standalone/Dockerfile",
        "support/standalone/Dockerfile",
    ], standalone
    offences = {rel: bad for rel, text in standalone if (bad := _standalone_offences(text))}
    assert not offences, offences


def test_standalone_images_still_ship_the_control_panel():
    assert _control_panel_offences(REPO) == []


@pytest.mark.parametrize("needle, why", [
    ("--no-compile ", "a deps install without --no-compile"),
    ("-name '__pycache__'", "the .pyc prune"),
    ("apt-get purge -y gnupg gnupg-l10n curl", "the PGDG tool purge"),
    ("/var/lib/postgresql/18", "the unused-cluster deletion"),
    ("/usr/share/i18n", "the i18n deletion"),
])
def test_standalone_size_detector_has_teeth(needle, why):
    text = (REPO / "grocery" / "standalone" / "Dockerfile").read_text()
    assert needle in text, f"fixture drift: {why} is not in the Dockerfile to remove"
    # Remove EVERY occurrence: a mention in a comment must not keep the gate green
    # once the real line is gone, and most of these needles are documented too.
    mutated = text.replace(needle, "")
    assert mutated != text
    assert _standalone_offences(mutated), f"{why} must be detected, not waved through"
    assert _standalone_offences(text) == [], "the real file must be clean"


def test_toolchain_detector_has_teeth():
    """Re-adding the apt toolchain to an api image must fail the gate."""
    text = (REPO / "grocery" / "api" / "Dockerfile").read_text()
    assert _image_size_offences(text) == []
    # Rebuild the block this change deleted, as real Dockerfile text. chr(92) is
    # the line-continuation backslash, written this way to keep the fixture honest
    # about what it contains.
    bs = chr(92)
    toolchain = "\n".join([
        "RUN apt-get update && apt-get install -y --no-install-recommends " + bs,
        "    gcc " + bs,
        "    libpq-dev " + bs,
        "    && rm -rf /var/lib/apt/lists/*",
        "",
        "WORKDIR /app",
    ])
    mutated = text.replace("WORKDIR /app", toolchain, 1)
    assert mutated != text
    assert "installs gcc/libpq-dev" in " ".join(_image_size_offences(mutated))


def test_no_compile_detector_has_teeth():
    text = (REPO / "base" / "ui" / "Dockerfile").read_text()
    assert _image_size_offences(text) == []
    mutated = text.replace("--no-compile ", "", 1)
    assert mutated != text
    assert "without --no-compile" in " ".join(_image_size_offences(mutated))


def test_control_panel_detector_has_teeth(tmp_path):
    """A prune that removes the UI must fail, not pass as a size win."""
    tree = _mini_tree(tmp_path, "repo_no_ui")
    requirements = tree / "grocery" / "standalone" / "requirements.txt"
    requirements.write_text(
        "\n".join(ln for ln in requirements.read_text().splitlines() if "streamlit" not in ln) + "\n"
    )
    felt = _control_panel_offences(tree)
    assert any("streamlit" in reason for reason in felt), felt
