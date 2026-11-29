"""
The boot gate and the health probe are wired, in the right order (t_03d2f5c1).

grocery got both in t_59aff4a9; this asserts support got the SAME class of fix,
because every other test in the suite exercises Python and the defect lived in the
glue that decides whether the Python ever runs: the generator refused the volume
copy, supervisord called it FATAL after five retries, and the container kept
reporting `Up`. Nothing in the repo asserted that a rejected config could stop a
boot, and nothing asserted that a healthy container meant a generating one.

The checks are textual on purpose. A Dockerfile has no unit test, an entrypoint is
bash under `set -e`, and supervisord's config is only read at container start —
so the cheapest honest guard is "the line that makes this work is still in the
file, in the order it has to run".
"""
import os

import pytest


def _dirs():
    """(generator dir, product dir, repo root) — same resolution as
    test_support_config_validation.py, without assuming a depth."""
    here = os.path.dirname(os.path.abspath(__file__))
    gen_dir = os.path.abspath(os.path.join(here, '..'))
    product_dir = os.path.abspath(os.path.join(gen_dir, '..'))
    repo_root = os.path.abspath(os.path.join(product_dir, '..'))
    for d in (gen_dir, product_dir, repo_root):
        if not os.path.isdir(d):
            pytest.skip(f'{d} not present — running outside the repo tree')
    return gen_dir, product_dir, repo_root


def _read(*parts):
    path = os.path.join(*parts)
    if not os.path.exists(path):
        pytest.skip(f'{path} not present')
    with open(path) as f:
        return f.read()


# ---------------------------------------------------------------------------
# entrypoint.sh — the gate fails the BOOT
# ---------------------------------------------------------------------------

def test_entrypoint_runs_the_config_gate():
    """A rejected /config volume must fail the boot by name. Without this line
    the only signal is `generator entered FATAL state` in a log nobody reads."""
    _g, product, _r = _dirs()
    entry = _read(product, 'standalone', 'entrypoint.sh')

    assert '--check-config' in entry
    # Inside `if !` so `set -e` cannot abort the script before the operator is
    # told WHICH file is wrong and how to get back in.
    assert 'if ! ' in entry and '/app/generator/main.py --check-config' in entry
    assert 'VERISIM_CONFIG_GATE' in entry
    assert 'exit 1' in entry


def test_entrypoint_gates_after_seeding_and_before_supervisord():
    """Order is the whole point: the gate must read the file that RUNS (seeded by
    the `cp` above it) and must be able to stop supervisord from starting."""
    _g, product, _r = _dirs()
    entry = _read(product, 'standalone', 'entrypoint.sh')

    seed = entry.index('cp /app/config.yaml /config/config.yaml')
    gate = entry.index('--check-config')
    exec_supervisord = entry.index('exec supervisord')

    assert seed < gate < exec_supervisord


def test_entrypoint_gates_before_it_touches_the_data_dir():
    """A config this image refuses must not be able to initdb, apply schema.sql
    or run a migration first: failing after those has already half-set-up the
    slot the operator is about to repair."""
    _g, product, _r = _dirs()
    entry = _read(product, 'standalone', 'entrypoint.sh')

    gate = entry.index('--check-config')
    for later in ('chown -R postgres:postgres "$PG_DATA"',
                  '"$INITDB -D $PG_DATA',
                  '-f /app/generator/schema.sql',
                  'start_pg /tmp/pg_setup.log'):
        assert gate < entry.index(later), f'gate must run before {later}'


def test_entrypoint_says_the_volume_copy_is_the_live_one():
    """Asserted rather than trusted: the misleading 'mounted read-only' framing
    was part of how this stayed hidden (it is a writable, persisted volume)."""
    _g, product, _r = _dirs()
    entry = _read(product, 'standalone', 'entrypoint.sh')
    config_yaml = _read(product, 'config.yaml')

    for blob in (entry, config_yaml):
        assert 'volume' in blob.lower()
    assert 'never overwritten' in entry
    assert 'not the one in the image' in entry
    assert 'read-only' not in config_yaml.split('=====', 2)[1]


# ---------------------------------------------------------------------------
# Dockerfile + healthcheck.sh — a plain `docker run` has a health signal
# ---------------------------------------------------------------------------

def test_dockerfile_ships_the_healthcheck():
    _g, product, _r = _dirs()
    dockerfile = _read(product, 'standalone', 'Dockerfile')

    assert 'healthcheck.sh' in dockerfile
    assert 'HEALTHCHECK' in dockerfile
    assert '/usr/local/bin/verisim-healthcheck' in dockerfile
    # The window must be configurable: the probe's whole value is that it stays
    # several ticks wide if tick_interval_seconds is ever raised.
    assert 'VERISIM_HEALTH_MAX_STALE_SECONDS' in dockerfile


def test_healthcheck_asks_about_the_generator_not_just_postgres():
    """`pg_isready` is what lied. The probe must ask whether data is flowing and
    whether supervisor gave up."""
    _g, product, _r = _dirs()
    probe = _read(product, 'standalone', 'healthcheck.sh')

    assert 'control.generation_stats' in probe
    assert 'pg_isready' in probe
    assert 'FATAL' in probe
    assert 'VERISIM_HEALTH_MAX_STALE_SECONDS' in probe
    # A probe that exits 0 on the way through is worse than none: every branch
    # that decides "unhealthy" must go through fail()/exit.
    assert 'exit 1' in probe


def test_healthcheck_defaults_to_this_products_database():
    """The probe's step-1/step-2 queries name a database; a copy-paste from
    another industry that kept ITS default would read the wrong DB (or none)."""
    _g, product, _r = _dirs()
    probe = _read(product, 'standalone', 'healthcheck.sh')

    assert 'POSTGRES_DB:-support' in probe
    assert 'grocery' not in probe.split('set -u', 1)[1]
    assert 'gas_station' not in probe.split('set -u', 1)[1]


def test_healthcheck_is_readable_in_the_repo():
    """COPY preserves the mode and the Dockerfile also chmods it, but a
    non-executable script in the repo is the kind of thing that only shows up as
    `permission denied` inside a container."""
    _g, product, _r = _dirs()
    path = os.path.join(product, 'standalone', 'healthcheck.sh')
    if not os.path.exists(path):
        pytest.skip('healthcheck.sh not present')
    assert os.access(path, os.R_OK)


# ---------------------------------------------------------------------------
# supervisord.conf — supervisorctl has to work at all
# ---------------------------------------------------------------------------

def test_supervisord_exposes_a_control_socket():
    """`supervisorctl status generator` answered `unix:///var/run/supervisor.sock
    no such file`, so the only way to learn which process died was the raw log.
    The probe's step 3 needs this socket too."""
    _g, product, _r = _dirs()
    conf = _read(product, 'standalone', 'supervisord.conf')

    assert '[unix_http_server]' in conf
    assert 'file=/var/run/supervisor.sock' in conf
    assert '[rpcinterface:supervisor]' in conf
    assert 'make_main_rpcinterface' in conf
    assert '[supervisorctl]' in conf
    assert 'serverurl=unix:///var/run/supervisor.sock' in conf
    # The four programs the probe and the operator ask about must still be
    # declared: a probe that greps for `generator` proves nothing if the program
    # was renamed.
    for program in ('postgres', 'generator', 'api', 'ui'):
        assert f'[program:{program}]' in conf
