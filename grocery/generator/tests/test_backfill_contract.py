"""The backfill window contract (t_6bd8199e).

These pin the two things source-DB retention depends on:

* the generator's oldest writable day is a CONFIGURED floor, not "whatever day
  somebody asked for" — the boot gap scan cannot reach below it and neither can
  an explicit backfill request;
* the ordering rule published for data-lab is strict — `min_source_retention_days`
  is window + 1, because the retention cutoff is an instant and this floor is
  midnight.

The DB half (publish/read through `control.generator_contract`) skips without a
live grocery database, the same way `test_cross_schema_integrity.py` does.
"""
import os
import re
from datetime import date, timedelta
from unittest.mock import patch

import pytest

from grocery.generator import contract
from grocery.generator.config import load_config


# --------------------------------------------------------------------------- #
# The rules, arithmetically
# --------------------------------------------------------------------------- #
def test_default_window_is_thirty_days():
    assert contract.DEFAULT_BACKFILL_WINDOW_DAYS == 30
    cfg = load_config()
    assert contract.window_days(cfg) == 30


def test_window_comes_from_the_config_field():
    class _Gen:
        backfill_window_days = 12

    class _Cfg:
        generator = _Gen()

    assert contract.window_days(_Cfg()) == 12


@pytest.mark.parametrize('value', [0, -5, None, 'not a number'])
def test_an_unusable_window_falls_back_to_the_default(value):
    """Widening or collapsing the window is the unsafe direction both ways.

    A config that lost the key must not silently mean "unbounded", and must not
    mean "one day" either: both break the ordering with retention, so the default
    (the published value on every shipped config) is the only safe answer.
    """
    class _Gen:
        pass

    _Gen.backfill_window_days = value

    class _Cfg:
        generator = _Gen()

    assert contract.window_days(_Cfg()) == contract.DEFAULT_BACKFILL_WINDOW_DAYS


def test_floor_is_today_minus_the_window():
    today = date(2026, 11, 15)
    assert contract.backfill_floor(today, 30) == date(2026, 10, 16)
    assert contract.backfill_floor(today, 1) == date(2026, 11, 14)

    class _Gen:
        backfill_window_days = 7

    class _Cfg:
        generator = _Gen()

    assert contract.oldest_writable_day(_Cfg(), today) == date(2026, 11, 8)


def test_min_source_retention_is_strictly_greater_than_the_window():
    """The whole ordering rule, in one assertion.

    A retention window is a cutoff INSTANT (`now() - N days`); the backfill floor
    is a DATE (`today - window`, midnight). Equal windows delete the morning of
    the floor day — the one day the generator may still write — which is the race
    the retention policy doc refuses. Hence window + 1, not window.
    """
    for window in (1, 7, 30, 90):
        minimum = contract.min_source_retention_days(window)
        assert minimum == window + 1
        assert minimum > window

    # Concretely, at a mid-day run: the cutoff of a window+1 delete lands on the
    # day BEFORE the floor, i.e. strictly below every day the generator may write.
    today = date(2026, 11, 15)
    window = 30
    floor = contract.backfill_floor(today, window)
    cutoff_day = today - timedelta(days=contract.min_source_retention_days(window))
    assert cutoff_day < floor


def test_clamp_start_only_ever_raises():
    floor = date(2026, 10, 16)
    assert contract.clamp_start(date(2020, 1, 1), floor) == floor
    assert contract.clamp_start(floor, floor) == floor
    assert contract.clamp_start(date(2026, 11, 1), floor) == date(2026, 11, 1)


def test_contract_values_publishes_the_four_keys():
    class _Gen:
        backfill_window_days = 30

    class _Cfg:
        generator = _Gen()

    values = contract.contract_values(_Cfg(), today=date(2026, 11, 15))

    assert set(values) == {contract.KEY_VERSION, contract.KEY_WINDOW,
                           contract.KEY_FLOOR, contract.KEY_MIN_RETENTION,
                           contract.KEY_REDERIVE}
    assert values[contract.KEY_VERSION]['value'] == contract.CONTRACT_VERSION
    assert values[contract.KEY_WINDOW]['value'] == '30'
    assert values[contract.KEY_FLOOR]['value'] == '2026-10-16'
    assert values[contract.KEY_MIN_RETENTION]['value'] == '31'
    # Every row must be non-empty text: the retention job reads these as strings.
    for row in values.values():
        assert row['value']
        assert row['detail']


def test_contract_names_the_loyalty_rederive_requirement():
    """t_fc63e4f3: a source delete of derived ledger rows needs a re-derive.

    The card's third acceptance line — "the contract names the requirement" —
    is pinned here rather than in prose: the KEY is what the pruning side reads,
    and the VALUE is the callable it must issue, so a rename on either side is
    the same defect the window keys already guard against.
    """
    class _Gen:
        backfill_window_days = 30

    class _Cfg:
        generator = _Gen()

    values = contract.contract_values(_Cfg(), today=date(2026, 11, 15))
    row = values[contract.KEY_REDERIVE]
    assert row['value'] == 'pos.rechain_loyalty_ledger(uuid[])'
    assert 'pos.loyalty_point_transactions' in row['detail']
    assert 'member' in row['detail']
    # The version stays 1: data-lab's live suite pins it exactly and treats the
    # key set as a subset, so an ADDITIVE key must not red a deployed reader.
    assert contract.CONTRACT_VERSION == '1'


# --------------------------------------------------------------------------- #
# Config plumbing: both key spellings, and the environment override
# --------------------------------------------------------------------------- #
def _cfg_with(generator_block):
    with patch('grocery.generator.config._load_yaml',
               return_value={'generator': generator_block}):
        return load_config()


def test_the_new_key_name_sets_the_window():
    cfg = _cfg_with({'backfill_window_days': 21})
    assert cfg.generator.backfill_window_days == 21


def test_the_pre_card_key_name_still_sets_the_window():
    """Every config.yaml shipped before t_6bd8199e uses `backfill_lookback_days`.

    A mounted legacy config must keep working — a rejected key would crash-loop
    the generator on an upgrade, and a silently ignored one would leave the
    published contract describing a window nothing enforces.
    """
    cfg = _cfg_with({'backfill_lookback_days': 45})
    assert cfg.generator.backfill_window_days == 45
    # And the old attribute still reads back, for external consumers.
    assert cfg.generator.backfill_lookback_days == 45


def test_the_environment_variable_wins_over_yaml(monkeypatch):
    monkeypatch.setenv(contract.ENV_WINDOW, '14')
    cfg = _cfg_with({'backfill_window_days': 30})
    assert cfg.generator.backfill_window_days == 14


def test_an_unusable_environment_value_is_ignored(monkeypatch):
    monkeypatch.setenv(contract.ENV_WINDOW, 'thirty')
    cfg = _cfg_with({'backfill_window_days': 30})
    assert cfg.generator.backfill_window_days == 30

    monkeypatch.setenv(contract.ENV_WINDOW, '0')
    cfg = _cfg_with({'backfill_window_days': 30})
    assert cfg.generator.backfill_window_days == 30


def test_both_spellings_in_one_file_are_one_value():
    """A document carrying both keys must say which one won, not pick silently.

    The alias table decides (canonical key wins, alias reported ignored), so this
    asserts that warning is returned — the old name on a volume is a cleanup
    task, not a second setting.
    """
    from config_schema import validate_and_apply
    from grocery.generator import config as gc

    cfg = gc.Config()
    warnings = validate_and_apply(
        cfg, {'generator': {'backfill_window_days': 21,
                            'backfill_lookback_days': 45}},
        gc.SCHEMA, unused=gc.KNOWN_UNUSED, aliases=gc.ALIASES)

    assert cfg.generator.backfill_window_days == 21
    assert any('ignored' in w for w in warnings), warnings


# --------------------------------------------------------------------------- #
# The boot gap scan cannot reach below the floor
# --------------------------------------------------------------------------- #
class _Cursor:
    """Records every statement + its params, then answers from a script."""

    def __init__(self, conn):
        self._conn = conn

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self._conn.closed_cursors += 1
        return False

    def execute(self, sql, params=None):
        self._conn.executed.append((' '.join(sql.split()), params))

    def fetchone(self):
        idx = self._conn.next_fetchone()
        return self._conn.script[idx] if idx < len(self._conn.script) else None

    def fetchall(self):
        idx = self._conn.next_fetchall()
        return self._conn.rows[idx] if idx < len(self._conn.rows) else []


class _Conn:
    def __init__(self, script, rows):
        self.script = script
        self.rows = rows
        self.executed = []
        self.closed_cursors = 0
        self._fetchone_i = 0
        self._fetchall_i = 0

    def cursor(self, *args, **kwargs):
        return _Cursor(self)

    def next_fetchone(self):
        self._fetchone_i += 1
        return self._fetchone_i - 1

    def next_fetchall(self):
        self._fetchall_i += 1
        return self._fetchall_i - 1

    def commit(self):
        pass

    def rollback(self):
        pass


def test_boot_gap_scan_starts_at_the_floor_not_at_the_oldest_row():
    """The measured defect: the scan window WIDENED with whatever history existed.

    Before t_6bd8199e `effective_start = min(oldest_txn, today - lookback)`, so a
    database holding 100 days made the boot scan look 100 days back — and any day
    in that range with no POS rows (i.e. a day a retention run had just deleted)
    was re-created from hour 0 on the next restart. Retention against that writer
    is a delete the next boot undoes.
    """
    from grocery.generator import main as gen_main

    today = date.today()
    floor = today - timedelta(days=30)

    class _Gen:
        backfill_window_days = 30

    class _Cfg:
        generator = _Gen()

    # 1st fetchone: (oldest txn, row count) -> 100 days of history. The day series
    # then comes back for whatever range the code asked for; the stub answers with
    # the two days inside it that POS has none of.
    conn = _Conn(script=[(today - timedelta(days=100), 500000)],
                 rows=[[], [(floor,), (today - timedelta(days=2),)]])

    gen_main.auto_backfill_if_fresh(conn, _Cfg())

    series_calls = [e for e in conn.executed if 'generate_series' in e[0]]
    assert series_calls, "the gap scan did not run"
    _sql, params = series_calls[0]
    assert params == (floor, today), (
        "the gap scan must be bounded by the contract floor; got "
        f"{params!r}, expected {(floor, today)!r}")

    # And the configured range it hands the backfill starts at the floor, never at
    # the deleted day the stub's (unrealistic) history would have implied.
    updates = [e for e in conn.executed if 'backfill_start_date' in e[0]]
    assert updates, "no backfill range was configured"
    assert updates[-1][1][0] == floor


def test_a_young_database_is_not_stretched_back_to_the_floor():
    """The floor is a ceiling on how far back, not a quota to fill.

    A slot whose data starts five days ago must scan from five days ago: filling
    the rest of the window at boot would invent history nobody asked for.
    """
    from grocery.generator import main as gen_main

    today = date.today()
    oldest = today - timedelta(days=5)

    class _Gen:
        backfill_window_days = 30

    class _Cfg:
        generator = _Gen()

    conn = _Conn(script=[(oldest, 1000)], rows=[[], [(oldest,)]])

    gen_main.auto_backfill_if_fresh(conn, _Cfg())

    series_calls = [e for e in conn.executed if 'generate_series' in e[0]]
    assert series_calls
    _sql, params = series_calls[0]
    assert params == (oldest, today)


# --------------------------------------------------------------------------- #
# The published table, against a live database
# --------------------------------------------------------------------------- #
def _live_conn():
    import psycopg2

    dsn = os.environ.get('GROCERY_TEST_DB')
    if dsn:
        try:
            return psycopg2.connect(dsn, connect_timeout=5)
        except Exception:
            return None
    host = os.environ.get('POSTGRES_HOST', '127.0.0.1')
    port = os.environ.get('POSTGRES_PORT', '5499')
    try:
        return psycopg2.connect(host=host, port=port,
                               user=os.environ.get('POSTGRES_USER', 'verisim'),
                               password=os.environ.get('POSTGRES_PASSWORD', 'verisim'),
                               dbname=os.environ.get('POSTGRES_DB', 'grocery'),
                               connect_timeout=3)
    except Exception:
        return None


@pytest.fixture
def live_conn():
    conn = _live_conn()
    if conn is None:
        pytest.skip("No reachable grocery database (set GROCERY_TEST_DB to enable)")
    conn.autocommit = False
    yield conn
    try:
        conn.rollback()
    finally:
        conn.close()


def test_publish_round_trips_through_the_table(live_conn):
    class _Gen:
        backfill_window_days = 30

    class _Cfg:
        generator = _Gen()

    written = contract.publish(live_conn, _Cfg())
    read_back = contract.read(live_conn)

    assert read_back.get(contract.KEY_WINDOW) == written[contract.KEY_WINDOW]['value']
    assert read_back.get(contract.KEY_FLOOR) == written[contract.KEY_FLOOR]['value']
    assert contract.read_min_retention_days(live_conn) == 31
    # The published floor is the date rule, not something the DB computed.
    assert read_back[contract.KEY_FLOOR] == contract.backfill_floor(
        date.today(), 30).isoformat()


def test_reading_a_missing_table_is_empty_not_an_error():
    """`read()` must fail soft: the API and the retention job both call it.

    A failed statement aborts the psycopg2 transaction, so `read` rolls back —
    without that, the next caller on that pooled connection inherits
    "current transaction is aborted" (the t_f963eeb1 shape).
    """
    class _Cur:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, *a, **k):
            raise RuntimeError('relation "control.generator_contract" does not exist')

    class _Conn:
        def __init__(self):
            self.rolled_back = False

        def cursor(self, *a, **k):
            return _Cur()

        def rollback(self):
            self.rolled_back = True

    conn = _Conn()
    assert contract.read(conn) == {}
    assert conn.rolled_back
    assert contract.read_min_retention_days(conn) is None


# --------------------------------------------------------------------------- #
# Three copies of one DDL, and the image is the one that runs
# --------------------------------------------------------------------------- #
# `control.generator_contract` is declared in THREE places and only one of them
# reaches an existing data dir:
#
#   schema.sql                                   first run only (PG_VERSION absent)
#   standalone/migrations/004_generator_contract.sql   every boot, as `postgres`
#   contract.CREATE_TABLE_SQL                    the generator's own fallback
#
# They are the same table, so they must be the same columns — a column added to
# one and not the others is the t_b17da778 shape (fresh volumes right, every
# existing one wrong, and nothing says so). And the migration has to be
# IDEMPOTENT, because it runs on every boot of every volume, including one this
# image just created.
_HERE = os.path.dirname(os.path.abspath(__file__))
_GENERATOR_DIR = os.path.dirname(_HERE)
_MIGRATION = os.path.join(_GENERATOR_DIR, '..', 'standalone', 'migrations',
                          '004_generator_contract.sql')
_SCHEMA_SQL = os.path.join(_GENERATOR_DIR, 'schema.sql')

_CONTRACT_COLUMNS = {'contract_key', 'contract_value', 'detail', 'updated_at'}


def _ddl_columns(text, table='control.generator_contract'):
    """The (name, type) pairs a CREATE TABLE for `table` declares."""
    match = re.search(
        r'CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?' + re.escape(table) +
        r'\s*\((.*?)\n\)', text, re.S | re.I)
    assert match, f'{table} is not declared in this script'
    columns = []
    for line in match.group(1).splitlines():
        line = line.strip().rstrip(',')
        if not line or line.startswith('--'):
            continue
        parts = line.split()
        columns.append((parts[0].lower(), ' '.join(parts[1:]).upper()))
    return columns


def test_the_three_declarations_of_the_contract_table_agree():
    with open(_SCHEMA_SQL, encoding='utf-8') as f:
        schema_columns = _ddl_columns(f.read())
    with open(_MIGRATION, encoding='utf-8') as f:
        migration_sql = f.read()
    migration_columns = _ddl_columns(migration_sql)
    code_columns = _ddl_columns(contract.CREATE_TABLE_SQL)

    assert {name for name, _type in schema_columns} == _CONTRACT_COLUMNS
    assert schema_columns == migration_columns, (
        'schema.sql and 004_generator_contract.sql declare different shapes; '
        'a fresh volume and an existing one would disagree')
    assert schema_columns == code_columns, (
        'contract.CREATE_TABLE_SQL has drifted from schema.sql')


def test_the_boot_migration_is_idempotent():
    """It runs on EVERY boot of every volume, so a bare CREATE TABLE would fail
    the boot of an install that already has the table."""
    with open(_MIGRATION, encoding='utf-8') as f:
        sql = f.read()

    assert re.search(r'CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS', sql, re.I), \
        '004 must be CREATE TABLE IF NOT EXISTS'
    assert 'ALTER TABLE' not in sql or 'ADD COLUMN IF NOT EXISTS' in sql, (
        '004 may only add a column idempotently')

