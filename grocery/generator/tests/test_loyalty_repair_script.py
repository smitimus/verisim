"""
The one-off loyalty repair script's MEMBER population — t_455b61bd.

`pos.loyalty_members.points_balance` is DERIVED from the ledger, so a member
with no ledger row is derived to 0. `settle_loyalty_ledger` does that
(`_LOYALTY_MEMBER_SQL` drives from `pos.loyalty_members` with a LEFT JOIN and
`COALESCE(..., 0)`). The one-off repair
`grocery/scripts/fix_loyalty_balance_after_source.sql` did not: its step 2
grouped the TRANSACTIONS, so a member whose ledger rows had all been deleted by
a forced backfill (`_clear_date_range`) and never re-drawn was absent from the
UPDATE — and the script's own step-3 HARD-43 check then reported it. Re-running
the script could never clear it, because the WHERE never matched.

Measured on dev/106 on 2026-11-16, before the fix:

    no_ledger_members | with_nonzero_balance | sum_nonzero
    ------------------+----------------------+------------
                 5417 |                  213 |       94747

... and the merged script, applied verbatim, left exactly those 213 red.

WHAT THIS FILE PINS
-------------------
1. the shipped script, run ONCE, zeroes the row-less members and leaves
   HARD-40/43 green — the population, not just the arithmetic;
2. it is idempotent: a second run updates 0 rows in both steps;
3. teeth — the pre-fix step 2, run on the same seeded rows, still leaves the
   213 offenders and their 94,747 points, so a regression cannot pass quietly.

The DB-free half of the same pin is in `test_loyalty_chain.py` §5 (the settle's
population, plus a source check on the script's step 2).

WHICH DATABASE
--------------
The script is SQL against `pos.*`, so this needs a real Postgres. The sandbox
is the same one `test_supplier_schema.py` uses: `schema.sql` applied under a
unique schema PREFIX (`pos.` -> `loyfix_ab12cd34_pos.`) and dropped afterwards,
because the generator's role has no CREATEDB. The script under test is the
shipped file, byte for byte — only the schema names are rewritten.

The whole module SKIPS when no database is reachable, exactly as
`test_supplier_schema.py` does (CI's generator job has no Postgres):

    # The DSN carries no password on purpose: a literal `user:password@` is a
    # `conn-string` block for the public-mirror scan (`scripts/mirror-scan.sh`),
    # which refuses the Gitea -> GitHub sync. libpq reads the password from
    # PGPASSWORD — the 5499 stack's VERISIM_POSTGRES_PASSWORD, default `verisim`
    # (see grocery/.env.example).
    export PGPASSWORD="${PGPASSWORD:-verisim}"
    GROCERY_TEST_DB=postgresql://verisim@127.0.0.1:5499/grocery \
        pytest grocery/generator/tests/test_loyalty_repair_script.py -v
"""
import os
import uuid

import pytest

from .test_supplier_schema import GENERATOR_SCHEMAS, _prefixed

HERE = os.path.dirname(__file__)
SCHEMA_PATH = os.path.join(HERE, '..', 'schema.sql')
SCRIPT_PATH = os.path.join(HERE, '..', '..', 'scripts',
                           'fix_loyalty_balance_after_source.sql')

# The population the card measured: 5,417 members, 213 of them row-less and
# holding 94,747 points between them (445 x 175 + 444 x 38 = 94,747).
ROWLESS_MEMBERS = 213
ROWLESS_POINTS = 94747
LEDGER_MEMBERS = 5204
STALE_LEDGER_MEMBERS = 5       # stored balance disagrees with their own ledger
LEDGER_TOTAL = 100

# The pre-fix step 2, verbatim (merged as 5849c64). Teeth, not history.
OLD_STEP2 = """
WITH totals AS (
    SELECT member_id,
           SUM(points_earned - points_redeemed)::INT AS total
    FROM pos.loyalty_point_transactions
    GROUP BY member_id
)
UPDATE pos.loyalty_members m
SET points_balance = totals.total, updated_at = NOW()
FROM totals
WHERE m.member_id = totals.member_id
  AND m.points_balance <> totals.total;
"""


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

    prefix = 'loyfix%s_' % uuid.uuid4().hex[:8]
    rewritten = _prefixed(open(SCHEMA_PATH, encoding='utf-8').read(), prefix)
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


@pytest.fixture
def seeded(sandbox):
    """A fresh copy of the measured population, in the sandbox."""
    conn = _probe_connection()
    assert conn is not None, 'the sandbox fixture had a connection; this must too'
    p = sandbox
    with conn.cursor() as cur:
        cur.execute(f'DELETE FROM {p}pos.loyalty_point_transactions')
        cur.execute(f'DELETE FROM {p}pos.loyalty_members')
        # The 213: a member row whose ledger rows a forced backfill deleted and
        # never re-drew, still holding its pre-clear balance.
        cur.execute(f"""
            INSERT INTO {p}pos.loyalty_members
                (first_name, last_name, email, signup_date, points_balance)
            SELECT 'Rowless', 'Member',
                   'rowless' || i || '@example.test', CURRENT_DATE - 30,
                   444 + CASE WHEN i <= 175 THEN 1 ELSE 0 END
            FROM generate_series(1, {ROWLESS_MEMBERS}) AS i
        """)
        # The 5,204: one ledger row each, balance already correct ...
        cur.execute(f"""
            INSERT INTO {p}pos.loyalty_members
                (first_name, last_name, email, signup_date, points_balance)
            SELECT 'Ledger', 'Member',
                   'ledger' || i || '@example.test', CURRENT_DATE - 30,
                   {LEDGER_TOTAL}
            FROM generate_series(1, {LEDGER_MEMBERS}) AS i
        """)
        cur.execute(f"""
            INSERT INTO {p}pos.loyalty_point_transactions
                (member_id, points_earned, points_redeemed, reason, balance_after)
            SELECT member_id, {LEDGER_TOTAL}, 0, 'bonus', {LEDGER_TOTAL}
            FROM {p}pos.loyalty_members
            WHERE email LIKE 'ledger%'
        """)
        # ... except a handful, whose stored column the repair must re-derive.
        cur.execute(f"""
            UPDATE {p}pos.loyalty_members
            SET points_balance = 999
            WHERE split_part(email, '@', 1) IN
                  ('ledger1', 'ledger2', 'ledger3', 'ledger4', 'ledger5')
        """)
    conn.commit()
    try:
        yield conn, p
    finally:
        conn.close()


def _statements(sql):
    """The script's statements, with `--` comments stripped first.

    A comment line may contain a `;` (this script's does), so splitting the raw
    text would hand the driver a fragment.
    """
    stripped = '\n'.join(line.split('--', 1)[0] for line in sql.splitlines())
    return [s.strip() for s in stripped.split(';') if s.strip()]


def _script_statements():
    return _statements(open(SCRIPT_PATH, encoding='utf-8').read())


def _run(conn, prefix, statements):
    """Run statements in the sandbox; return (update rowcounts, step-3 checks)."""
    counts = []
    checks = {}
    with conn.cursor() as cur:
        for statement in statements:
            cur.execute(_prefixed(statement, prefix))
            if statement.lstrip().upper().startswith(('UPDATE', 'WITH')):
                counts.append(cur.rowcount)
            else:
                for name, rows in cur.fetchall():
                    checks[name] = int(rows)
    conn.commit()
    return counts, checks


def _rowless_state(conn, prefix):
    """(row-less members, those holding a nonzero balance, their points sum)."""
    with conn.cursor() as cur:
        cur.execute(f"""
            SELECT count(*),
                   count(*) FILTER (WHERE m.points_balance <> 0),
                   COALESCE(SUM(m.points_balance), 0)
            FROM {prefix}pos.loyalty_members m
            WHERE NOT EXISTS (
                SELECT 1 FROM {prefix}pos.loyalty_point_transactions l
                WHERE l.member_id = m.member_id)
        """)
        return cur.fetchone()


def test_one_run_zeroes_the_members_with_no_ledger_row(seeded):
    """The shipped script, one pass: the row-less 213 are derived to 0."""
    conn, prefix = seeded
    rowless, nonzero, points = _rowless_state(conn, prefix)
    assert (rowless, nonzero, points) == (ROWLESS_MEMBERS, ROWLESS_MEMBERS,
                                          ROWLESS_POINTS), (
        'the seed no longer reproduces the population the card measured')

    counts, checks = _run(conn, prefix, _script_statements())

    # Step 1 (the chain) has nothing to do on this fixture; step 2 re-derives
    # every row-less member (213) plus the 5 whose stored balance was stale.
    assert counts == [0, ROWLESS_MEMBERS + STALE_LEDGER_MEMBERS], counts
    assert checks == {'HARD-40 offenders': 0, 'HARD-43 offenders': 0}, checks
    assert _rowless_state(conn, prefix) == (ROWLESS_MEMBERS, 0, 0)

    # The stale-but-has-a-ledger members are re-derived to their ledger total.
    with conn.cursor() as cur:
        cur.execute(f"""
            SELECT DISTINCT points_balance FROM {prefix}pos.loyalty_members
            WHERE email LIKE 'ledger%'
        """)
        assert [r[0] for r in cur.fetchall()] == [LEDGER_TOTAL]


def test_a_second_run_updates_nothing(seeded):
    """Idempotent: the second pass must report UPDATE 0 in both steps."""
    conn, prefix = seeded
    _run(conn, prefix, _script_statements())

    counts, checks = _run(conn, prefix, _script_statements())

    assert counts == [0, 0], counts
    assert checks == {'HARD-40 offenders': 0, 'HARD-43 offenders': 0}, checks


def test_the_old_population_never_reaches_the_rowless_members(seeded):
    """Teeth: the pre-fix step 2 leaves exactly the defect this card measured."""
    conn, prefix = seeded
    chain, _totals, check = _script_statements()

    counts, checks = _run(conn, prefix, [chain, OLD_STEP2, check])

    # Only the members that HAVE a ledger row are in the old update's source.
    assert counts == [0, STALE_LEDGER_MEMBERS], counts
    assert checks == {'HARD-40 offenders': 0,
                      'HARD-43 offenders': ROWLESS_MEMBERS}, checks
    assert _rowless_state(conn, prefix) == (ROWLESS_MEMBERS, ROWLESS_MEMBERS,
                                            ROWLESS_POINTS)
