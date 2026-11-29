"""The dev-stack generator probe answers the generator question (t_68838050).

WHY THIS FILE EXISTS
    In dev mode the generator service had no probe at all, so a generator that
    crashed on a config it refused — or wedged on a failing tick — printed `Up`
    with no health annotation while nothing was generated. The postgres service in
    the same stack *was* probed, which made the stack look covered; it covered the
    wrong process. `<industry>/generator/dev_healthcheck.py` closes that, and this
    file pins the two things that make it worth having:

      1. it asks about `control.generation_stats` (data flowing), not `pg_isready`
         (socket open), against the same POSTGRES_* environment the generator reads;
      2. every failure path returns a NAMED unhealthy — a probe that raises a
         traceback or exits 0 on the way through says less than no probe at all.

    The three copies are byte-identical (the database name comes from the
    environment), so the behaviour cases run against all three: a fix applied to
    one industry's copy and not another is a defect this suite can see.
"""
import importlib.util
import pathlib

import pytest

REPO = pathlib.Path(__file__).resolve().parents[3]
INDUSTRIES = ("grocery", "gas-station", "support")

pytestmark = pytest.mark.skipif(
    not (REPO / "grocery" / "generator" / "dev_healthcheck.py").is_file(),
    reason="dev_healthcheck.py not present — running outside the repo tree",
)


def _probe_paths():
    return [(i, REPO / i / "generator" / "dev_healthcheck.py") for i in INDUSTRIES]


def _load(name, path):
    spec = importlib.util.spec_from_file_location(f"_dev_probe_{name}", path)
    assert spec is not None and spec.loader is not None, f"cannot load {path}"
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _Cursor:
    def __init__(self, row=None, raises=None):
        self.row = row
        self.raises = raises
        self.executed = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if self.raises is not None:
            raise self.raises

    def fetchone(self):
        return self.row


class _Conn:
    def __init__(self, cursor):
        self._cursor = cursor
        self.closed = False

    def cursor(self, *args, **kwargs):
        return self._cursor

    def close(self):
        self.closed = True


class _Connect:
    """A psycopg2.connect stand-in that records the kwargs it was handed."""

    def __init__(self, *, row=(1,), cursor_raises=None, connect_raises=None):
        self.calls = []
        self.conn = _Conn(_Cursor(row=row, raises=cursor_raises))
        self._connect_raises = connect_raises

    def __call__(self, **kwargs):
        self.calls.append(kwargs)
        if self._connect_raises is not None:
            raise self._connect_raises
        return self.conn


def _connect(*, row=(1,), cursor_raises=None, connect_raises=None):
    return _Connect(row=row, cursor_raises=cursor_raises,
                    connect_raises=connect_raises)


ENV = {
    "POSTGRES_HOST": "verisim-grocery-dev-postgres",
    "POSTGRES_PORT": "5432",
    "POSTGRES_USER": "verisim",
    "POSTGRES_PASSWORD": "secret",
    "POSTGRES_DB": "grocery",
}


# ---------------------------------------------------------------------------
# The question, in the source the image runs
# ---------------------------------------------------------------------------

def test_the_three_copies_are_byte_identical():
    """Nothing in the probe is industry-specific: the DB name comes from the env.

    tools/check_compose_health_probe.py asserts this too, at build time. It is
    repeated here because a probe that forked is invisible until one industry's
    stack reads healthy while another's does not.
    """
    blobs = {i: path.read_bytes() for i, path in _probe_paths() if path.is_file()}
    assert len(blobs) == len(INDUSTRIES), f"a probe is missing: {sorted(blobs)}"
    assert len(set(blobs.values())) == 1, "the dev probes have drifted apart"


@pytest.mark.parametrize("name,path", _probe_paths())
def test_asks_about_generation_stats_not_just_postgres(name, path):
    probe = _load(name, path)
    assert "control.generation_stats" in probe.STALE_SQL
    assert "pg_isready" not in probe.STALE_SQL
    # The window is a parameter, not string-formatted SQL, so a bad value cannot
    # become an injection and the number stays testable.
    assert "%s seconds" in probe.STALE_SQL


@pytest.mark.parametrize("name,path", _probe_paths())
def test_window_defaults_to_ten_ticks(name, path):
    probe = _load(name, path)
    assert probe.max_stale_seconds({}) == 300
    assert probe.max_stale_seconds({"VERISIM_HEALTH_MAX_STALE_SECONDS": "90"}) == 90


@pytest.mark.parametrize("name,path", _probe_paths())
def test_a_junk_window_is_a_named_unhealthy(name, path):
    """Silently falling back to 300 s would be a probe nobody can reason about."""
    probe = _load(name, path)
    ok, message = probe.check(_connect(), dict(ENV, VERISIM_HEALTH_MAX_STALE_SECONDS="soon"))
    assert ok is False
    assert "VERISIM_HEALTH_MAX_STALE_SECONDS" in message


# ---------------------------------------------------------------------------
# PSYCOPG2 is the generator's driver: the probe must ask with the same env
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("name,path", _probe_paths())
def test_connects_with_the_generators_own_environment(name, path):
    probe = _load(name, path)
    connect = _connect()
    ok, message = probe.check(connect, ENV)

    assert ok is True, message
    assert connect.calls == [{
        "host": "verisim-grocery-dev-postgres",
        "port": 5432,
        "user": "verisim",
        "dbname": "grocery",
        "password": "secret",
        "connect_timeout": 5,
    }]
    assert "1 tick(s) in the last 300s" in message


@pytest.mark.parametrize("name,path", _probe_paths())
def test_a_tick_inside_the_window_is_healthy(name, path):
    probe = _load(name, path)
    ok, message = probe.check(_connect(row=(7,)), dict(ENV, VERISIM_HEALTH_MAX_STALE_SECONDS="60"))
    assert ok is True
    assert "7 tick(s) in the last 60s" in message


@pytest.mark.parametrize("name,path", _probe_paths())
def test_no_tick_in_the_window_is_unhealthy(name, path):
    """THE REGRESSION: the generator is up, postgres accepts connections, and
    nothing is being generated. This is the state the old dev stack reported as
    `Up` with no annotation."""
    probe = _load(name, path)
    ok, message = probe.check(_connect(row=(0,)), ENV)

    assert ok is False
    assert "not generating" in message
    assert "300s" in message


@pytest.mark.parametrize("name,path", _probe_paths())
def test_an_absent_row_is_unhealthy_rather_than_a_crash(name, path):
    """fetchone() returning None (no row at all) must not raise."""
    probe = _load(name, path)
    ok, message = probe.check(_connect(row=None), ENV)
    assert ok is False
    assert "not generating" in message


@pytest.mark.parametrize("name,path", _probe_paths())
def test_an_unreachable_postgres_is_unhealthy_and_says_where(name, path):
    probe = _load(name, path)
    ok, message = probe.check(
        _connect(connect_raises=OSError("connection refused")), ENV)

    assert ok is False
    assert "not reachable" in message
    assert "verisim-grocery-dev-postgres:5432/grocery" in message
    assert "connection refused" in message


@pytest.mark.parametrize("name,path", _probe_paths())
def test_a_missing_table_is_unhealthy_with_the_schema_hint(name, path):
    """On a fresh slot the generator bootstraps the schema itself, so "no table
    yet" is a real state — reported, not raised."""
    probe = _load(name, path)
    ok, message = probe.check(
        _connect(cursor_raises=RuntimeError('relation "control.generation_stats" does not exist')),
        ENV)

    assert ok is False
    assert "control.generation_stats" in message
    assert "schema not up yet" in message


@pytest.mark.parametrize("name,path", _probe_paths())
def test_a_missing_database_name_is_refused_rather_than_guessed(name, path):
    """psycopg2 with no dbname connects to a database named after the user, which
    would answer for the wrong slot."""
    probe = _load(name, path)
    env = dict(ENV)
    env.pop("POSTGRES_DB")
    ok, message = probe.check(_connect(), env)

    assert ok is False
    assert "POSTGRES_DB" in message


@pytest.mark.parametrize("name,path", _probe_paths())
def test_the_connection_is_closed_even_when_the_query_fails(name, path):
    probe = _load(name, path)
    connect = _connect(cursor_raises=RuntimeError("boom"))
    probe.check(connect, ENV)
    assert connect.conn.closed is True


# ---------------------------------------------------------------------------
# main(): the exit code IS the answer, and docker keeps the stderr text
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("name,path", _probe_paths())
def test_main_exits_zero_and_prints_healthy(name, path, capsys, monkeypatch):
    for key, value in ENV.items():
        monkeypatch.setenv(key, value)
    probe = _load(name, path)
    assert probe.main(connect=_connect(row=(3,))) == 0
    assert capsys.readouterr().out.startswith("healthy: ")


@pytest.mark.parametrize("name,path", _probe_paths())
def test_main_exits_one_and_prints_the_reason_to_stderr(name, path, capsys, monkeypatch):
    for key, value in ENV.items():
        monkeypatch.setenv(key, value)
    probe = _load(name, path)
    assert probe.main(connect=_connect(row=(0,))) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.startswith("unhealthy: ")
    assert "not generating" in captured.err
