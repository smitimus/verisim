"""The published source-side loyalty re-derive — t_fc63e4f3.

`pos.loyalty_point_transactions.balance_after` (HARD-42) and
`pos.loyalty_members.points_balance` (HARD-43) are DERIVED from a member's whole
chain, and until this card only the generator's batch writer
(`settle_loyalty_ledger`, via `_record_loyalty_points`) could re-derive them —
for the members a batch happened to write. An EXTERNAL prune of the ledger
therefore could not be repaired at all: deleting a member's OLDEST row leaves
every survivor wrong by that row's net, and because the survivors are a
legitimate PREFIX they stay pairwise-perfect and no step/chain-suffix assertion
sees it. data-lab measured exactly that (dev/106, 2026-12-07: one 42-point row →
HARD-42 = 76 offenders on one member, HARD-43 = 1 member) and responded by
holding the relation at the source (`SOURCE_HELD`, data-lab 6e55c7d).

`pos.rechain_loyalty_ledger(member_ids uuid[])` is the missing entry point. This
file pins it in two halves:

1. **DB-free** (always runs, CI included): the three copies of the DDL body —
   `models/pos.py`'s `LOYALTY_RECHAIN_DDL`, `schema.sql`, and
   `standalone/migrations/009_loyalty_rechain.sql` — are the SAME text, and the
   Python wrapper sends the call the function publishes.
2. **Live** (skips without a database): against a schema-prefix sandbox built
   from the real `schema.sql`, reproduce the prefix delete, prove HARD-40/42/43
   go from red to 0 in one call, that a second call writes nothing, that the
   call is scoped to the named members, and that the row-less member is zeroed.

WHICH DATABASE — the same sandbox `test_loyalty_repair_script.py` uses:
`schema.sql` applied under a unique schema PREFIX (`pos.` -> `loy_rechain_*_pos.`)
and dropped afterwards. A scratch DATABASE is not available: the generator's
role has no CREATEDB. The DDL is byte-identical apart from the schema names, and
HARD-40/42/43 are run from the SHIPPED harness specs (`ASSERTIONS`), prefixed —
not re-typed here — so this test cannot drift from what the sweep checks.

    # The DSN carries no password on purpose: a literal `user:password@` is a
    # `conn-string` block for the public-mirror scan (`scripts/mirror-scan.sh`).
    export PGPASSWORD="${PGPASSWORD:-verisim}"
    GROCERY_TEST_DB=postgresql://verisim@127.0.0.1:5499/grocery \\
        pytest grocery/generator/tests/test_loyalty_rechain.py -v
"""
import io
import os
import uuid

import pytest

from .cross_schema_integrity import ASSERTIONS
from .test_supplier_schema import GENERATOR_SCHEMAS, _prefixed

HERE = os.path.dirname(__file__)
GEN = os.path.abspath(os.path.join(HERE, '..'))
SCHEMA_PATH = os.path.join(GEN, 'schema.sql')
POS_PATH = os.path.join(GEN, 'models', 'pos.py')
MIGRATION_PATH = os.path.join(GEN, '..', 'standalone', 'migrations',
                              '009_loyalty_rechain.sql')

FUNCTION_HEAD = 'CREATE OR REPLACE FUNCTION pos.rechain_loyalty_ledger'
FUNCTION_TAIL = '$rechain$;'

# The ids are fixed so the ledger's canonical order (instant, pt_id) IS this
# text order: every row here names no transaction, so its instant is -infinity
# and `pt_id` decides.
MEMBER_PREFIX = uuid.UUID('aaaaaaaa-0000-0000-0000-000000000001')
MEMBER_CLAMP = uuid.UUID('aaaaaaaa-0000-0000-0000-000000000002')
MEMBER_EMPTY = uuid.UUID('aaaaaaaa-0000-0000-0000-000000000003')
MEMBER_SPARE = uuid.UUID('aaaaaaaa-0000-0000-0000-000000000004')


# --------------------------------------------------------------------------- #
# DB-free half
# --------------------------------------------------------------------------- #
def _ddl_body(text):
    """The function text, from CREATE to `$rechain$;`, from any of the copies."""
    start = text.index(FUNCTION_HEAD)
    end = text.index(FUNCTION_TAIL, start) + len(FUNCTION_TAIL)
    return text[start:end]


def test_the_three_ddl_copies_are_one_body():
    """pos.py, schema.sql and migration 009 must carry the SAME function text.

    Three delivery paths, one body (a fresh bootstrap, every boot of the
    shipped image as `postgres`, and a dev-stack volume that predates the card).
    A change to one that misses the others is a deployment that quietly runs an
    old function — the failure this gate exists to make loud.
    """
    bodies = {
        'models/pos.py': _ddl_body(io.open(POS_PATH, encoding='utf-8').read()),
        'schema.sql': _ddl_body(io.open(SCHEMA_PATH, encoding='utf-8').read()),
        '009_loyalty_rechain.sql': _ddl_body(
            io.open(MIGRATION_PATH, encoding='utf-8').read()),
    }
    assert len(set(bodies.values())) == 1, {
        name: len(text) for name, text in bodies.items()}


def test_the_function_publishes_the_parts_the_docs_promise():
    """Name, argument, and the telemetry the caller reads back."""
    body = _ddl_body(io.open(SCHEMA_PATH, encoding='utf-8').read())
    assert 'pos.rechain_loyalty_ledger(member_ids uuid[] DEFAULT NULL)' in body
    assert ('RETURNS TABLE (rows_rechained integer, redemptions_reduced integer, '
            'members_rebalanced integer)') in body
    # NULL = every member; '{}' = no-op (both branches stated in the body).
    assert 'member_ids IS NULL' in body
    # The clamp and the idempotency guard are the two properties the card names.
    assert 'GREATEST(0, MAX(earned - running)' in body
    assert 'lpt.balance_after <> fixed.balance_after' in body
    assert 'm.points_balance <> totals.total' in body


class _Cur:
    def __init__(self, row=(3, 1, 2)):
        self.row = row
        self.sql = None
        self.params = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.sql = sql
        self.params = params

    def fetchone(self):
        return self.row


class _Conn:
    def __init__(self, row=(3, 1, 2)):
        self.cur = _Cur(row)
        self.commits = 0

    def cursor(self):
        return self.cur

    def commit(self):
        self.commits += 1


def test_the_wrapper_sends_the_published_call():
    from grocery.generator.models import pos  # noqa: PLC0415

    conn = _Conn()
    stats = pos.rechain_loyalty_ledger(conn, [str(MEMBER_CLAMP), str(MEMBER_PREFIX),
                                              str(MEMBER_PREFIX)])

    assert 'pos.rechain_loyalty_ledger(%(members)s::uuid[])' in conn.cur.sql
    # De-duplicated and sorted: the call is scoped, not a set the caller controls.
    assert conn.cur.params == {'members': [str(MEMBER_PREFIX), str(MEMBER_CLAMP)]}
    assert stats == {'rows_rechained': 3, 'redemptions_reduced': 1,
                     'members_rebalanced': 2}
    assert conn.commits == 1


def test_the_wrapper_does_not_call_the_database_for_an_empty_list():
    from grocery.generator.models import pos  # noqa: PLC0415

    conn = _Conn()
    assert pos.rechain_loyalty_ledger(conn, []) == {
        'rows_rechained': 0, 'redemptions_reduced': 0, 'members_rebalanced': 0}
    assert conn.cur.sql is None, 'an empty member list is a no-op, not a scan'
    assert conn.commits == 0


def test_the_wrapper_passes_null_for_every_member():
    from grocery.generator.models import pos  # noqa: PLC0415

    conn = _Conn()
    pos.rechain_loyalty_ledger(conn, None)
    assert conn.cur.params == {'members': None}, (
        'None must reach the function as a NULL array (every member), not []')


# --------------------------------------------------------------------------- #
# Live half — a schema-prefix sandbox built from the real schema.sql
# --------------------------------------------------------------------------- #
def _probe_connection():
    """A live psycopg2 connection, or None (no database available)."""
    try:
        import psycopg2
    except ImportError:
        return None
    dsn = os.environ.get('GROCERY_TEST_DB')
    if dsn:
        try:
            return psycopg2.connect(dsn, connect_timeout=5)
        except Exception:
            return None
    for host, port in (('127.0.0.1', 5499), ('127.0.0.1', 5432)):
        try:
            return psycopg2.connect(
                host=host, port=port,
                user=os.environ.get('PGUSER', 'verisim'),
                password=os.environ.get('PGPASSWORD', 'verisim'),
                dbname=os.environ.get('PGDATABASE', 'grocery'),
                connect_timeout=3,
            )
        except Exception:
            continue
    return None


@pytest.fixture(scope='module')
def sandbox():
    """Apply schema.sql under renamed schemas; yield the prefix; always drop it."""
    conn = _probe_connection()
    if conn is None:
        pytest.skip('No reachable grocery database (set GROCERY_TEST_DB)')

    prefix = 'loyrechain%s_' % uuid.uuid4().hex[:8]
    rewritten = _prefixed(io.open(SCHEMA_PATH, encoding='utf-8').read(), prefix)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(rewritten)
    except Exception as exc:
        conn.close()
        pytest.fail(f'schema.sql did not apply under {prefix}: {exc}')
    conn.autocommit = False

    try:
        yield prefix
    finally:
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                for schema in GENERATOR_SCHEMAS:
                    cur.execute(
                        f'DROP SCHEMA IF EXISTS "{prefix}{schema}" CASCADE')
        except Exception:
            pass
        conn.close()


def _insert_member(cur, prefix, member_id, email, points_balance, tier='bronze'):
    cur.execute(f"""
        INSERT INTO {prefix}pos.loyalty_members
            (member_id, first_name, last_name, email, signup_date,
             points_balance, tier)
        VALUES (%s, 'Test', 'Member', %s, CURRENT_DATE - 60, %s, %s)
    """, (str(member_id), email, points_balance, tier))


def _insert_row(cur, prefix, member_id, pt_id, earned, redeemed, reason, balance):
    cur.execute(f"""
        INSERT INTO {prefix}pos.loyalty_point_transactions
            (pt_id, member_id, transaction_id, points_earned, points_redeemed,
             reason, balance_after)
        VALUES (%s, %s, NULL, %s, %s, %s, %s)
    """, (str(pt_id), str(member_id), earned, redeemed, reason, balance))


@pytest.fixture
def seeded(sandbox):
    """Three members after a hand-made PREFIX delete, plus one untouched spare.

    * MEMBER_PREFIX — 4 rows, its opening `bonus` deleted: every survivor is
      wrong by the same 100 points (the card's shape, one row shorter);
    * MEMBER_CLAMP — 2 rows survive and one redemption can no longer be funded
      by the shortened chain, so the clamp has to fire;
    * MEMBER_EMPTY — no ledger row at all and a stale balance: derived to 0;
    * MEMBER_SPARE — deliberately broken and NOT in the member list, so the
      scope assertion has teeth.
    """
    conn = _probe_connection()
    assert conn is not None, 'the sandbox fixture had a connection; this must too'
    p = sandbox
    with conn.cursor() as cur:
        cur.execute(f'DELETE FROM {p}pos.loyalty_point_transactions')
        cur.execute(f'DELETE FROM {p}pos.loyalty_members')

        _insert_member(cur, p, MEMBER_PREFIX, 'prefix@example.test', 140)
        _insert_row(cur, p, MEMBER_PREFIX,
                    uuid.UUID('bbbbbbbb-0000-0000-0000-000000000001'),
                    100, 0, 'bonus', 100)          # <- the row the prefix drop takes
        _insert_row(cur, p, MEMBER_PREFIX,
                    uuid.UUID('bbbbbbbb-0000-0000-0000-000000000002'),
                    50, 0, 'purchase', 150)
        _insert_row(cur, p, MEMBER_PREFIX,
                    uuid.UUID('bbbbbbbb-0000-0000-0000-000000000003'),
                    0, 30, 'redemption', 120)
        _insert_row(cur, p, MEMBER_PREFIX,
                    uuid.UUID('bbbbbbbb-0000-0000-0000-000000000004'),
                    20, 0, 'purchase', 140)

        _insert_member(cur, p, MEMBER_CLAMP, 'clamp@example.test', 0)
        _insert_row(cur, p, MEMBER_CLAMP,
                    uuid.UUID('bbbbbbbb-0000-0000-0000-000000000011'),
                    5, 0, 'bonus', 5)             # <- deleted with the prefix
        _insert_row(cur, p, MEMBER_CLAMP,
                    uuid.UUID('bbbbbbbb-0000-0000-0000-000000000012'),
                    3, 0, 'purchase', 8)
        _insert_row(cur, p, MEMBER_CLAMP,
                    uuid.UUID('bbbbbbbb-0000-0000-0000-000000000013'),
                    0, 8, 'redemption', 0)

        _insert_member(cur, p, MEMBER_EMPTY, 'empty@example.test', 42)

        _insert_member(cur, p, MEMBER_SPARE, 'spare@example.test', 15)
        _insert_row(cur, p, MEMBER_SPARE,
                    uuid.UUID('bbbbbbbb-0000-0000-0000-000000000021'),
                    10, 0, 'bonus', 10)
        _insert_row(cur, p, MEMBER_SPARE,
                    uuid.UUID('bbbbbbbb-0000-0000-0000-000000000022'),
                    5, 0, 'purchase', 999)        # deliberately wrong

        # The hand-made prefix delete: each member's OLDEST row, the way a
        # source-side retention window takes them.
        cur.execute(f"""
            DELETE FROM {p}pos.loyalty_point_transactions
            WHERE pt_id IN (%s, %s)
        """, (str(uuid.UUID('bbbbbbbb-0000-0000-0000-000000000001')),
              str(uuid.UUID('bbbbbbbb-0000-0000-0000-000000000011'))))
    conn.commit()
    try:
        yield conn, p
    finally:
        conn.close()


ASSERTIONS_BY_ID = {spec.id: spec for spec in ASSERTIONS}


def _offenders(conn, prefix, assertion_id):
    """Rows the SHIPPED assertion returns, in the sandbox."""
    sql = _prefixed(ASSERTIONS_BY_ID[assertion_id].sql, prefix)
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def _call(conn, prefix, members):
    with conn.cursor() as cur:
        cur.execute(
            f'SELECT rows_rechained, redemptions_reduced, members_rebalanced'
            f'  FROM {prefix}pos.rechain_loyalty_ledger(%s::uuid[])',
            (None if members is None else [str(m) for m in members],))
        return dict(zip(('rows_rechained', 'redemptions_reduced',
                         'members_rebalanced'), cur.fetchone()))


def _call_raw(conn, prefix, array_sql):
    """The call with an explicit SQL array — the only way to send `'{}'`."""
    with conn.cursor() as cur:
        cur.execute(
            f'SELECT rows_rechained, redemptions_reduced, members_rebalanced'
            f'  FROM {prefix}pos.rechain_loyalty_ledger({array_sql}::uuid[])')
        return dict(zip(('rows_rechained', 'redemptions_reduced',
                         'members_rebalanced'), cur.fetchone()))


def _ledger(conn, prefix, member_id):
    with conn.cursor() as cur:
        cur.execute(f"""
            SELECT points_earned, points_redeemed, balance_after
            FROM {prefix}pos.loyalty_point_transactions
            WHERE member_id = %s
            ORDER BY pt_id
        """, (str(member_id),))
        return [(int(e), int(r), int(b)) for e, r, b in cur.fetchall()]


def _member(conn, prefix, member_id):
    with conn.cursor() as cur:
        cur.execute(f"""
            SELECT points_balance, tier, updated_at
            FROM {prefix}pos.loyalty_members WHERE member_id = %s
        """, (str(member_id),))
        return cur.fetchone()


def test_the_prefix_delete_reproduces_the_card(seeded):
    """Baseline: the delete alone leaves HARD-42/43 red — no coincidence."""
    conn, p = seeded
    hard42 = _offenders(conn, p, 'HARD-42')
    hard43 = _offenders(conn, p, 'HARD-43')

    # MEMBER_PREFIX's three survivors, MEMBER_CLAMP's two, and MEMBER_SPARE's
    # deliberately wrong row: every survivor of a deleted prefix is off by the
    # same constant, which is exactly what a step assertion cannot see.
    assert len(hard42) == 6, hard42
    assert {str(row[1]) for row in hard42} == {
        str(MEMBER_PREFIX), str(MEMBER_CLAMP), str(MEMBER_SPARE)}
    # The stale row-less member, and the two members whose balance no longer
    # matches their (shortened) ledger.
    assert {str(row[0]) for row in hard43} == {
        str(MEMBER_EMPTY), str(MEMBER_PREFIX), str(MEMBER_CLAMP)}
    assert _offenders(conn, p, 'HARD-40') == [], (
        'the delete itself must not create a sign/negative violation — only the '
        'absolute drift HARD-42/43 are for')
    # ... but re-chaining WITHOUT the clamp would: the chain over CLAMP's
    # survivors is 3 - 8 = -5, so the 8-point redemption has to be cut back.
    assert {int(row[3]) for row in hard42
            if str(row[1]) == str(MEMBER_CLAMP)} == {3, -5}


def test_one_call_restores_hard_40_42_43(seeded):
    """The acceptance line: after the re-derive, the shipped checks are green."""
    conn, p = seeded

    stats = _call(conn, p, [MEMBER_PREFIX, MEMBER_CLAMP, MEMBER_EMPTY])
    conn.commit()

    # 3 re-chained rows on MEMBER_PREFIX, 2 on MEMBER_CLAMP (one of them only
    # the clamped redemption amount).
    assert stats['rows_rechained'] == 5, stats
    assert stats['redemptions_reduced'] == 1, stats
    assert stats['members_rebalanced'] == 2, stats   # PREFIX 140->40, EMPTY 42->0

    # MEMBER_PREFIX's chain from zero over what remains: 50, then 50-30=20,
    # then 40. MEMBER_CLAMP: 3, then an 8-point redemption cut to the 3 it has.
    assert _ledger(conn, p, MEMBER_PREFIX) == [(50, 0, 50), (0, 30, 20),
                                               (20, 0, 40)]
    assert _ledger(conn, p, MEMBER_CLAMP) == [(3, 0, 3), (0, 3, 0)]

    assert _member(conn, p, MEMBER_PREFIX)[0] == 40
    assert _member(conn, p, MEMBER_EMPTY)[0] == 0, (
        'a member whose ledger rows are all gone is derived to 0, not skipped')

    # The spare member was NOT named, so it is still broken (scope), and the
    # three named members are clean.
    assert [str(row[1]) for row in _offenders(conn, p, 'HARD-42')] == [str(MEMBER_SPARE)]
    assert _offenders(conn, p, 'HARD-40') == []
    assert _offenders(conn, p, 'HARD-43') == []


def test_a_second_call_writes_nothing(seeded):
    """Idempotent — the card's 'a second call writes nothing'."""
    conn, p = seeded
    _call(conn, p, [MEMBER_PREFIX, MEMBER_CLAMP, MEMBER_EMPTY])
    conn.commit()
    before = (_member(conn, p, MEMBER_PREFIX),
              _ledger(conn, p, MEMBER_PREFIX))

    second = _call(conn, p, [MEMBER_PREFIX, MEMBER_CLAMP, MEMBER_EMPTY])
    conn.commit()

    assert second == {'rows_rechained': 0, 'redemptions_reduced': 0,
                      'members_rebalanced': 0}, second
    assert (_member(conn, p, MEMBER_PREFIX),
            _ledger(conn, p, MEMBER_PREFIX)) == before, (
        'a second call must not even bump updated_at')


def test_every_member_and_an_empty_list(seeded):
    """`NULL` = whole ledger (repairs the spare too); `'{}'` = no-op."""
    conn, p = seeded

    assert _call_raw(conn, p, "'{}'") == {'rows_rechained': 0,
                                          'redemptions_reduced': 0,
                                          'members_rebalanced': 0}
    conn.commit()
    assert len(_offenders(conn, p, 'HARD-42')) == 6, 'an empty list must write nothing'

    stats = _call(conn, p, None)
    conn.commit()
    assert stats['rows_rechained'] == 6, stats   # the 5 named + MEMBER_SPARE's row
    assert _offenders(conn, p, 'HARD-40') == []
    assert _offenders(conn, p, 'HARD-42') == []
    assert _offenders(conn, p, 'HARD-43') == []


def test_tier_is_never_lowered(seeded):
    """A delete lowers a balance; the tier rule is raise-only, so `tier` holds."""
    conn, p = seeded
    with conn.cursor() as cur:
        cur.execute(f"""
            UPDATE {p}pos.loyalty_members SET tier = 'platinum'
            WHERE member_id = %s
        """, (str(MEMBER_PREFIX),))
    conn.commit()

    _call(conn, p, [MEMBER_PREFIX])
    conn.commit()

    assert _member(conn, p, MEMBER_PREFIX)[1] == 'platinum'
