"""Tests for scripts/deploy-slot-snapshot.sh (t_bdcd20ae).

The dev slot's support tree is a snapshot with no refresh path: `base/` and
`support/` are copied in by hand, `_conf/` beside them is the live PostgreSQL
data dir, and a plain `docker compose up` there resolves `${CONF:-./_conf}`
relative to `support/` — so the one mistake this tool exists to prevent boots a
second, EMPTY database while the real one sits untouched. "Nothing was lost" is
what makes it silent, so each guard gets a case that must refuse and one that
must land.

Nothing here talks to Docker or ssh: `docker` is a stub on PATH that logs its
argv and answers `config` from the real compose file's port default, so the
script's own parsing is exercised rather than mocked away.
"""
import os
import pathlib
import stat
import subprocess
import textwrap

import pytest

REPO = pathlib.Path(__file__).resolve().parents[3]
SCRIPT = REPO / "scripts" / "deploy-slot-snapshot.sh"

COMPOSE = """\
# synthetic support dev stack (same shape the script parses)
services:
  verisim-support-dev-postgres:
    container_name: verisim-support-dev-postgres
    image: postgres:18
    environment:
      POSTGRES_USER: ${{VERISIM_POSTGRES_USER:-verisim}}
      POSTGRES_DB: ${{VERISIM_SUPPORT_DB:-support}}
    volumes:
      - ${{CONF:-./_conf}}/verisim-support-dev:/var/lib/postgresql
    ports:
      - "${{VERISIM_SUPPORT_POSTGRES_PORT:-5501}}:5432"
  verisim-support-dev-api:
    container_name: verisim-support-dev-api
    build:
      context: ../
      dockerfile: support/api/Dockerfile
  verisim-support-dev-ui:
    container_name: verisim-support-dev-ui
    build:
      context: ../base/ui
    ports:
      - "${{VERISIM_SUPPORT_UI_PORT:-{ui_port}}}:8501"
"""

DOCKER_STUB = r"""#!/usr/bin/env bash
# Stub docker: logs argv, never touches a daemon.
set -u
printf '%s\n' "$*" >> "$STUB_DIR/calls.log"
cmd=${1:-}
shift || true
case "$cmd" in
  info) exit 0 ;;

  exec)
    # docker exec <name> psql ... -tAc '<sql>'
    if [ -f "$STUB_DIR/rows" ]; then
      head -1 "$STUB_DIR/rows"
      tail -n +2 "$STUB_DIR/rows" > "$STUB_DIR/rows.tmp" && mv "$STUB_DIR/rows.tmp" "$STUB_DIR/rows"
    else
      echo 0
    fi
    ;;

  inspect)
    fmt=""
    while [ $# -gt 0 ]; do
      case "$1" in
        -f) fmt=${2:-}; shift 2 ;;
        *) shift ;;
      esac
    done
    [ -f "$STUB_DIR/container" ] || exit 1
    case "$fmt" in
      *Mounts*)        cat "$STUB_DIR/mount" ;;
      *State.Health*)  echo healthy ;;
      *Name*)          echo "/verisim-support-dev-postgres" ;;
      *)               echo "" ;;
    esac
    ;;

  compose)
    envf=""; file=""; sub=""
    while [ $# -gt 0 ]; do
      case "$1" in
        --env-file)          envf=${2:-}; shift 2 ;;
        -f)                  file=${2:-}; shift 2 ;;
        --project-directory) shift 2 ;;
        -*)                  shift ;;
        *)                   sub=$1; shift; break ;;
      esac
    done
    case "$sub" in
      config)
        conf=$(grep '^CONF=' "$envf" | cut -d= -f2-)
        root=$(dirname "$conf")
        port=$(grep -o 'VERISIM_SUPPORT_UI_PORT:-[0-9]*' "$file" | head -1 | sed 's/.*:-//')
        printf 'services:\n  verisim-support-dev-postgres:\n    volumes:\n      - type: bind\n'
        printf '        source: %s/verisim-support-dev\n        target: /var/lib/postgresql\n' "$conf"
        printf '    ports:\n      - published: "%s"\n' "${port:-8503}"
        printf '  verisim-support-dev-generator:\n    volumes:\n      - type: bind\n'
        printf '        source: %s/support/config.yaml\n        target: /config/config.yaml\n' "$root"
        ;;
      up)
        [ -f "$STUB_DIR/fail_up" ] && exit 1
        exit 0 ;;
      ps)
        if [ "${1:-}" = "-q" ]; then echo stub-container-id; else echo "verisim-support-dev-postgres  Up (healthy)"; fi ;;
      *) exit 0 ;;
    esac
    ;;

  *) exit 0 ;;
esac
"""


# ── fixtures ────────────────────────────────────────────────────────────────

def _git(repo, *args):
    return subprocess.run(["git", "-C", str(repo), *args], check=True,
                          capture_output=True, text=True)


def _commit(repo, files, msg):
    for rel, content in files.items():
        path = repo / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    _git(repo, "add", "-A")
    _git(repo, "-c", "user.email=t@example.com", "-c", "user.name=t",
         "commit", "-qm", msg)
    return _git(repo, "rev-parse", "HEAD").stdout.strip()


@pytest.fixture
def repo(tmp_path):
    """A tiny verisim checkout with two commits, `v1` and `v2`."""
    root = tmp_path / "repo"
    root.mkdir()
    _git(root, "init", "-q")
    v1 = _commit(root, {
        "base/api/main.py": "OLD\n",
        "base/ui/app.py": "ui\n",
        "support/compose.yaml": COMPOSE.format(ui_port=8503),
        "support/config.yaml": "version: 1\n",
        "support/generator/main.py": "gen\n",
    }, "v1")
    v2 = _commit(root, {
        "base/api/main.py": "NEW\n",
        "base/api/csv_export.py": "CSV\n",
        "support/config.yaml": "version: 2\n",
        "support/generator/dev_healthcheck.py": "probe\n",
    }, "v2")
    return type("Repo", (), {"path": root, "v1": v1, "v2": v2})()


@pytest.fixture
def stub(tmp_path):
    """The docker stub on PATH, plus the knobs the tests flip."""
    d = tmp_path / "stub"
    d.mkdir()
    docker = d / "docker"
    docker.write_text(DOCKER_STUB)
    docker.chmod(docker.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    (d / "calls.log").write_text("")
    return d


@pytest.fixture
def slot(tmp_path, repo, stub):
    """A deployed slot: old tree, a live data dir, a `.env` and a container."""
    dest = tmp_path / "slot"
    (dest / "base" / "api").mkdir(parents=True)
    (dest / "base" / "api" / "main.py").write_text("OLD\n")
    (dest / "base" / "ui").mkdir()
    (dest / "base" / "ui" / "app.py").write_text("ui\n")
    (dest / "support" / "generator").mkdir(parents=True)
    (dest / "support" / "generator" / "main.py").write_text("gen\n")
    (dest / "support" / "compose.yaml").write_text(COMPOSE.format(ui_port=8503))
    (dest / "support" / "config.yaml").write_text("version: 1\n")
    (dest / "support" / ".env").write_text("LOCAL_TUNING=1\n")
    (dest / "README.snapshot.md").write_text("# old readme\n")

    data = dest / "_conf" / "verisim-support-dev" / "18"
    data.mkdir(parents=True)
    (data / "PG_VERSION").write_text("18\n")
    (sidecar := data / "base").mkdir()
    (sidecar / "sentinel").write_text("do not touch\n")

    (dest / ".dockerignore").write_text("_conf/\n")

    (stub / "container").write_text("yes")
    (stub / "mount").write_text(str(dest / "_conf" / "verisim-support-dev"))
    (stub / "rows").write_text("10\n12\n")
    return dest


def _run(slot, repo, stub, *args, cwd=None):
    env = os.environ.copy()
    env["PATH"] = f"{stub}:{env['PATH']}"
    env["STUB_DIR"] = str(stub)
    env["TMPDIR"] = str(pathlib.Path(slot).parent / "tmp")
    pathlib.Path(env["TMPDIR"]).mkdir(exist_ok=True)
    return subprocess.run(
        ["bash", str(SCRIPT), "local", *args,
         "--dest", str(slot), "--repo", str(repo.path),
         "--backup-dir", str(pathlib.Path(slot).parent / "backups")],
        capture_output=True, text=True, env=env,
        cwd=str(cwd or pathlib.Path(slot).parent), timeout=180,
    )


def _calls(stub):
    return (stub / "calls.log").read_text()


# ── the happy path ──────────────────────────────────────────────────────────

def test_refresh_lands_the_commit_and_never_touches_the_data_dir(slot, repo, stub):
    """The deliverable: v2's tree in place, v1's gone, `_conf/` and `.env` intact."""
    proc = _run(slot, repo, stub, repo.v2, "--no-wait")
    assert proc.returncode == 0, proc.stdout + proc.stderr

    assert (slot / "base" / "api" / "main.py").read_text() == "NEW\n"
    assert (slot / "base" / "api" / "csv_export.py").read_text() == "CSV\n"
    assert (slot / "support" / "generator" / "dev_healthcheck.py").exists()
    assert (slot / "support" / "config.yaml").read_text() == "version: 2\n"

    # live data and deployment-local tuning survive the swap
    assert (slot / "_conf" / "verisim-support-dev" / "18" / "PG_VERSION").read_text() == "18\n"
    assert (slot / "_conf" / "verisim-support-dev" / "18" / "base" / "sentinel").exists()
    assert (slot / "support" / ".env").read_text() == "LOCAL_TUNING=1\n"

    provenance = (slot / "SNAPSHOT").read_text()
    assert f"commit={repo.v2}" in provenance
    assert "files=7" in provenance          # 4 files at v1, +3 at v2, one replaced
    assert "data_dir=" + str(slot / "_conf" / "verisim-support-dev") in provenance
    assert repo.v2 in (slot / "README.snapshot.md").read_text()

    calls = _calls(stub)
    assert "compose --env-file" in calls
    assert "up -d --build" in calls
    # The swap installs a new inode for every file, so a service that bind-mounts
    # one (the generator mounts support/config.yaml) must be recreated or it keeps
    # reading the deleted file. Only that service, never postgres.
    assert "up -d --build --force-recreate --no-deps verisim-support-dev-generator" in calls
    assert "postgres" not in calls.split("--force-recreate --no-deps", 1)[1].splitlines()[0]
    # CONF travelled through a file (sudo drops exported variables) and was
    # deleted afterwards; the run only reaches `up` because the rendered config
    # named this slot's own data dir.
    assert not (slot / ".deploy-slot-snapshot.env").exists(), \
        "the env file must not be left behind"


def test_no_build_still_stages_the_tree_and_leaves_the_stack_alone(slot, repo, stub):
    proc = _run(slot, repo, stub, repo.v2, "--no-build", "--no-wait")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert (slot / "base" / "api" / "main.py").read_text() == "NEW\n"
    assert "up -d --build" not in _calls(stub)


def test_dry_run_writes_nothing(slot, repo, stub):
    before = sorted(p.relative_to(slot) for p in slot.rglob("*"))
    proc = _run(slot, repo, stub, repo.v2, "--dry-run")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "dry run" in proc.stdout
    assert sorted(p.relative_to(slot) for p in slot.rglob("*")) == before
    assert "compose" not in _calls(stub)


# ── the three silent failures ───────────────────────────────────────────────

def test_refuses_when_the_container_mounts_a_different_data_dir(slot, repo, stub):
    """The CONF trap: a stack created without CONF binds support/_conf."""
    (stub / "mount").write_text(str(slot / "support" / "_conf" / "verisim-support-dev"))
    proc = _run(slot, repo, stub, repo.v2, "--no-wait")
    assert proc.returncode == 1
    assert "Refusing to start" in proc.stderr
    assert "second, empty database" in proc.stderr
    # the tree must not have been replaced either
    assert (slot / "base" / "api" / "main.py").read_text() == "OLD\n"
    assert "up -d --build" not in _calls(stub)


def test_refuses_a_non_empty_data_dir_without_pg_version(slot, repo, stub):
    (slot / "_conf" / "verisim-support-dev" / "18" / "PG_VERSION").unlink()
    proc = _run(slot, repo, stub, repo.v2, "--no-wait")
    assert proc.returncode == 1
    assert "no PG_VERSION" in proc.stderr
    assert "--allow-empty-db" in proc.stderr
    assert (slot / "base" / "api" / "main.py").read_text() == "OLD\n"


def test_allows_a_fresh_slot_with_no_data_dir(tmp_path, repo, stub):
    """A brand-new slot legitimately has no `_conf` yet."""
    dest = tmp_path / "fresh"
    dest.mkdir()
    (stub / "container").unlink(missing_ok=True)
    proc = _run(dest, repo, stub, repo.v2, "--no-wait")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "fresh slot" in proc.stdout
    assert (dest / "base" / "api" / "main.py").read_text() == "NEW\n"


def test_refuses_a_ui_port_of_8502(slot, repo, stub):
    """8502 is gas-station's dev UI; a slot that claims it cannot coexist."""
    (repo.path / "support" / "compose.yaml").write_text(COMPOSE.format(ui_port=8502))
    _git(repo.path, "add", "-A")
    _git(repo.path, "-c", "user.email=t@example.com", "-c", "user.name=t",
         "commit", "-qm", "ui on 8502")
    bad = _git(repo.path, "rev-parse", "HEAD").stdout.strip()

    proc = _run(slot, repo, stub, bad, "--no-wait")
    assert proc.returncode == 1
    assert "8502" in proc.stderr and "gas-station" in proc.stderr
    assert "up -d --build" not in _calls(stub)

    proc = _run(slot, repo, stub, bad, "--no-wait", "--allow-port-8502")
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_restores_the_previous_tree_when_the_build_fails(slot, repo, stub):
    (stub / "fail_up").write_text("1")
    proc = _run(slot, repo, stub, repo.v2, "--no-wait")
    assert proc.returncode == 1
    assert "rolling back" in proc.stderr
    assert (slot / "base" / "api" / "main.py").read_text() == "OLD\n"
    assert not (slot / "base" / "api" / "csv_export.py").exists()
    assert (slot / "support" / "config.yaml").read_text() == "version: 1\n"
    assert (slot / "support" / ".env").read_text() == "LOCAL_TUNING=1\n"
    assert not (slot / ".incoming").exists()
    backups = list((pathlib.Path(slot).parent / "backups").glob("*.tar.gz"))
    assert backups, "the pre-refresh tarball must exist even when the build fails"


def test_refuses_a_staged_tree_that_does_not_match_the_digest(slot, repo, stub):
    """A half-transferred tree must never be swapped in."""
    incoming = slot / ".incoming"
    (incoming / "base").mkdir(parents=True)
    (incoming / "base" / "api").mkdir()
    (incoming / "base" / "api" / "main.py").write_text("NEW\n")
    (incoming / "support").mkdir()
    (incoming / "support" / "compose.yaml").write_text(COMPOSE.format(ui_port=8503))
    env = os.environ.copy()
    env["PATH"] = f"{stub}:{env['PATH']}"
    env["STUB_DIR"] = str(stub)
    proc = subprocess.run(
        ["bash", str(SCRIPT), "--apply", "--dest", str(slot),
         "--incoming", str(incoming), "--commit", repo.v2,
         "--files", "2", "--digest", "0" * 64, "--source", "test", "--no-wait"],
        capture_output=True, text=True, env=env, timeout=60,
    )
    assert proc.returncode == 1
    assert "sha256" in proc.stderr
    assert (slot / "base" / "api" / "main.py").read_text() == "OLD\n"


def test_unknown_ref_names_the_fetch_command(slot, repo, stub):
    proc = _run(slot, repo, stub, "no-such-ref", "--no-wait")
    assert proc.returncode == 1
    assert "git -C" in proc.stderr and "fetch origin" in proc.stderr


def test_dockerignore_is_created_when_the_slot_has_none(slot, repo, stub):
    """Without it, `context: ../` would push the 5.5 GB data dir through the builder."""
    (slot / ".dockerignore").unlink()
    proc = _run(slot, repo, stub, repo.v2, "--no-build", "--no-wait")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    ignore = (slot / ".dockerignore").read_text()
    assert "_conf/" in ignore


def test_a_survey_count_that_falls_is_a_failure(slot, repo, stub):
    """The empty-database symptom, measured: rows went backwards."""
    (stub / "rows").write_text("100\n0\n")
    proc = _run(slot, repo, stub, repo.v2, "--no-wait")
    assert proc.returncode == 1
    assert "survey.surveys went from 100 to 0" in proc.stderr


def test_the_script_is_executable_and_documented():
    assert SCRIPT.exists(), "scripts/deploy-slot-snapshot.sh is missing"
    assert os.access(SCRIPT, os.X_OK), "the script must be executable"
    text = SCRIPT.read_text()
    for phrase in ("CONF is not optional", "_conf/ is live data", "partial tree"):
        assert phrase in text, f"the header must keep the failure mode: {phrase!r}"
