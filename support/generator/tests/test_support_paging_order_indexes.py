"""
The remaining five OFFSET-paged /support routes have an index matching their
ORDER BY (t_33de9c51; follows t_1002fa38's ticket_comments/ticket_actions pair).

`/support/surveys`, `/support/training/assignments`, `/support/tickets`,
`/support/voice/calls` and `/support/chat/sessions` all page by OFFSET over a
table ordered newest-first:

    ORDER BY <dt> DESC, <id> DESC LIMIT %s OFFSET %s

No index keyed in that order existed. On the test/107 support DB (2026-12-27)
the two worst planned as `Limit -> Sort -> Seq Scan` —
`/support/surveys` at OFFSET 50000 over 59,283 rows (29,202 seq_scan /
1,556,823,101 seq_tup_read), `/support/training/assignments` at OFFSET 1000 —
and tickets / calls / sessions had only single-column date indexes with no
tiebreaker id.

What is pinned here (source-level; CI's blocking support test job has no
postgres and no fastapi):

1. `support/generator/schema.sql` declares an index whose key is exactly
   `<dt> DESC, <id> DESC` on each of the five tables — order matters, and a
   bare `<dt>` index cannot serve the sort without an incremental sort;
2. an ALREADY-INITIALISED data dir gets all five through the standalone
   migration path, idempotently (`CREATE INDEX IF NOT EXISTS`) — `schema.sql`
   is applied on a first run only, so a fresh volume alone would leave every
   running slot full-scanning and sorting;
3. all five routes keep their limit/offset contract (option A): the ORDER BY is
   unchanged, `limit`/`offset` are still the paging parameters with the same
   defaults, and no keyset/cursor parameter has been introduced here — that is
   the data-lab follow-up's contract to name.
"""
import ast
import os
import re

_HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(_HERE, '..', '..', '..'))
SCHEMA = os.path.join(ROOT, 'support', 'generator', 'schema.sql')
API = os.path.join(ROOT, 'base', 'api', 'main.py')
MIGRATIONS = os.path.join(ROOT, 'support', 'standalone', 'migrations')

def _read(path):
    with open(path) as fh:
        return fh.read()


def _route_node(path):
    source = _read(API)
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for decorator in node.decorator_list:
            if not isinstance(decorator, ast.Call) or not decorator.args:
                continue
            target = decorator.args[0]
            if isinstance(target, ast.Constant) and target.value == path:
                return source, node
    raise AssertionError(f'route {path} not found in base/api/main.py')


def _route_source(path):
    source, node = _route_node(path)
    return ast.get_source_segment(source, node)


def _route_params(path):
    source, node = _route_node(path)
    args = node.args.args[-len(node.args.defaults):] if node.args.defaults else []
    return {arg.arg: ast.unparse(default)
            for arg, default in zip(args, node.args.defaults)}


def _paging_migration_files():
    return sorted(f for f in os.listdir(MIGRATIONS)
                  if f.endswith('.sql') and 'paging_order_indexes' in f)


def _schema_index(name, table, key):
    pattern = (rf'CREATE INDEX {re.escape(name)}\s+ON {re.escape(table)}'
               rf'\s*\(\s*{key}\s*\);')
    assert re.search(pattern, _read(SCHEMA)), \
        f'schema.sql does not declare {name} on {table} ({key})'


def _migration_index(name, table, key):
    files = _paging_migration_files()
    assert len(files) == 1, f'expected one paging_order_indexes migration, got {files}'
    pattern = (rf'CREATE INDEX IF NOT EXISTS\s+{re.escape(name)}\s+ON '
               rf'{re.escape(table)}\s*\(\s*{key}\s*\);')
    assert re.search(pattern, _read(os.path.join(MIGRATIONS, files[0]))), \
        f'{files[0]} does not idempotently create {name} on {table} ({key})'


# ── 1. the five indexes exist in schema.sql, matching each sort ─────────────

def test_schema_declares_the_survey_order_index():
    _schema_index('idx_srv_sent', 'survey.surveys',
                  'sent_dt DESC, survey_id DESC')


def test_schema_declares_the_assignment_order_index():
    _schema_index('idx_trn_assigned', 'training.assignments',
                  'assigned_dt DESC, assignment_id DESC')


def test_schema_declares_the_ticket_order_index():
    _schema_index('idx_ticket_created_id', 'support.tickets',
                  'created_dt DESC, ticket_id DESC')


def test_schema_declares_the_call_order_index():
    _schema_index('idx_call_offered_id', 'voice.calls',
                  'offered_dt DESC, call_id DESC')


def test_schema_declares_the_session_order_index():
    _schema_index('idx_chat_started_id', 'chat.sessions',
                  'started_dt DESC, session_id DESC')


def test_schema_no_longer_declares_the_superseded_single_column_indexes():
    schema = _read(SCHEMA)
    for name, table in (('idx_ticket_created', 'support.tickets'),
                        ('idx_call_offered', 'voice.calls'),
                        ('idx_chat_started', 'chat.sessions')):
        pattern = rf'CREATE INDEX {name}\s+ON {re.escape(table)}\s*\([^,)]*\);'
        assert not re.search(pattern, schema), \
            f'schema.sql still declares the superseded {name} on {table}'


# ── 2. an existing data dir gets them on boot, idempotently ─────────────────

def test_migration_creates_the_survey_order_index_if_not_exists():
    _migration_index('idx_srv_sent', 'survey.surveys',
                     'sent_dt DESC, survey_id DESC')


def test_migration_creates_the_assignment_order_index_if_not_exists():
    _migration_index('idx_trn_assigned', 'training.assignments',
                     'assigned_dt DESC, assignment_id DESC')


def test_migration_creates_the_ticket_order_index_if_not_exists():
    _migration_index('idx_ticket_created_id', 'support.tickets',
                     'created_dt DESC, ticket_id DESC')


def test_migration_creates_the_call_order_index_if_not_exists():
    _migration_index('idx_call_offered_id', 'voice.calls',
                     'offered_dt DESC, call_id DESC')


def test_migration_creates_the_session_order_index_if_not_exists():
    _migration_index('idx_chat_started_id', 'chat.sessions',
                     'started_dt DESC, session_id DESC')


def test_migration_is_not_concurrently():
    # entrypoint runs migrations before supervisord starts — no writers exist,
    # and CONCURRENTLY inside a transaction would fail the boot.
    files = _paging_migration_files()
    assert files
    body = _read(os.path.join(MIGRATIONS, files[0]))
    assert re.search(r'CREATE INDEX IF NOT EXISTS', body)
    assert not re.search(r'CREATE INDEX CONCURRENTLY', body, re.IGNORECASE)


def test_migration_drops_the_superseded_single_column_indexes():
    # idx_ticket_created / idx_call_offered / idx_chat_started are strict
    # prefixes of the new composites; while they existed the planner chose
    # `Index Scan Backward on idx_ticket_created + Incremental Sort` for
    # /support/tickets instead of the composite index.
    files = _paging_migration_files()
    assert files
    body = _read(os.path.join(MIGRATIONS, files[0]))
    for table, name in (('support', 'idx_ticket_created'),
                        ('voice', 'idx_call_offered'),
                        ('chat', 'idx_chat_started')):
        pattern = rf'DROP INDEX IF EXISTS\s+{table}\.{name}\s*;'
        assert re.search(pattern, body), f'{files[0]} does not drop {table}.{name}'


def test_migration_files_do_not_share_a_number():
    # entrypoint.sh applies /app/migrations/*.sql in name order; two files with
    # the same numeric prefix is a trap for the next reader.
    files = sorted(f for f in os.listdir(MIGRATIONS) if f.endswith('.sql'))
    numbers = [f.split('_', 1)[0] for f in files]
    assert len(numbers) == len(set(numbers)), f'duplicate migration numbers: {files}'
    assert '003' in numbers, f'expected a 003 migration, got {files}'


# ── 3. option A: every route keeps its limit/offset contract ────────────────

def test_surveys_route_order_and_contract_unchanged():
    src = _route_source('/support/surveys')
    assert 'ORDER BY sent_dt DESC, survey_id DESC LIMIT %s OFFSET %s' in src
    params = _route_params('/support/surveys')
    assert params['limit'] == 'Query(200, le=2000)', params['limit']
    assert params['offset'] == '0', params['offset']
    assert not (set(params) & {'cursor', 'before_id', 'after_id', 'last_id', 'keyset'})


def test_assignments_route_order_and_contract_unchanged():
    src = _route_source('/support/training/assignments')
    assert ('ORDER BY a.assigned_dt DESC, a.assignment_id DESC '
            'LIMIT %s OFFSET %s') in src
    params = _route_params('/support/training/assignments')
    assert params['limit'] == 'Query(200, le=2000)', params['limit']
    assert params['offset'] == '0', params['offset']
    assert not (set(params) & {'cursor', 'before_id', 'after_id', 'last_id', 'keyset'})


def test_tickets_route_order_and_contract_unchanged():
    src = _route_source('/support/tickets')
    assert 'ORDER BY t.created_dt DESC, t.ticket_id DESC LIMIT %s OFFSET %s' in src
    params = _route_params('/support/tickets')
    assert params['limit'] == 'Query(200, le=2000)', params['limit']
    assert params['offset'] == '0', params['offset']
    assert not (set(params) & {'cursor', 'before_id', 'after_id', 'last_id', 'keyset'})


def test_calls_route_order_and_contract_unchanged():
    src = _route_source('/support/voice/calls')
    assert 'ORDER BY c.offered_dt DESC, c.call_id DESC LIMIT %s OFFSET %s' in src
    params = _route_params('/support/voice/calls')
    assert params['limit'] == 'Query(200, le=2000)', params['limit']
    assert params['offset'] == '0', params['offset']
    assert not (set(params) & {'cursor', 'before_id', 'after_id', 'last_id', 'keyset'})


def test_chat_sessions_route_order_and_contract_unchanged():
    src = _route_source('/support/chat/sessions')
    assert 'ORDER BY s.started_dt DESC, s.session_id DESC LIMIT %s OFFSET %s' in src
    params = _route_params('/support/chat/sessions')
    assert params['limit'] == 'Query(200, le=2000)', params['limit']
    assert params['offset'] == '0', params['offset']
    assert not (set(params) & {'cursor', 'before_id', 'after_id', 'last_id', 'keyset'})
