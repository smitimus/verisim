"""
Both ticket-table routes' ORDER BY has an index (t_1002fa38).

`/support/ticket-comments` and `/support/ticket-actions` page by OFFSET over
~2.9M-row tables ordering by `created_dt DESC, <id> DESC`.  No index matched
that sort: every page was `Limit -> Gather Merge -> Sort -> Parallel Seq Scan`
over the whole table (2,061,615,431,680 B of query temp files written on the
support DB, 0 idx_scan on ticket_comments), which is the CT107 nightly IO storm
of t_04e20c16.

What is pinned here (source-level; CI's blocking support test job has no
postgres and no fastapi):

1. `support/generator/schema.sql` declares an index whose key is exactly
   `created_dt DESC` + the route's tiebreaker id (`comment_id` / `action_id`)
   on each table — the order matters, a bare `created_dt` index cannot serve
   `created_dt DESC, comment_id DESC` without an incremental sort;
2. an ALREADY-INITIALISED data dir gets both indexes through the standalone
   migration path, idempotently (`CREATE INDEX IF NOT EXISTS`) — `schema.sql`
   is applied on a first run only, so a fresh volume alone would leave every
   running slot full-scanning;
3. both routes keep their ORDER BY and their limit/offset defaults (`limit`
   is `Query(500, le=5000)`, `offset` is 0). The keyset cursor that was
   option B here — `created_before` + `created_before_id`, plus `count` — now
   sits beside them as its own optional branch (t_194a7be7); the OFFSET
   branch and the `{data, total, limit, offset}` envelope are unchanged for
   every existing consumer. The cursor contract itself is pinned in
   `test_support_ticket_keyset_paging.py`.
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


def _route_source(path):
    """Full source text of the route function serving `path`, parsed via ast."""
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
                return ast.get_source_segment(source, node)
    raise AssertionError(f'route {path} not found in base/api/main.py')


def _route_params(path):
    source = _read(API)
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for decorator in node.decorator_list:
            if not isinstance(decorator, ast.Call) or not decorator.args:
                continue
            target = decorator.args[0]
            if not (isinstance(target, ast.Constant) and target.value == path):
                continue
            args = node.args.args[-len(node.args.defaults):] if node.args.defaults else []
            return {arg.arg: ast.unparse(default)
                    for arg, default in zip(args, node.args.defaults)}
    raise AssertionError(f'route {path} not found in base/api/main.py')


def _schema_index(name, table, key):
    pattern = (rf'CREATE INDEX {re.escape(name)}\s+ON {re.escape(table)}'
               rf'\s*\(\s*{key}\s*\);')
    assert re.search(pattern, _read(SCHEMA)), \
        f'schema.sql does not declare {name} on {table} ({key})'


def _migration_index(name, table, key):
    files = sorted(f for f in os.listdir(MIGRATIONS)
                   if f.endswith('.sql') and 'ticket_order_indexes' in f)
    assert len(files) == 1, f'expected one ticket_order_indexes migration, got {files}'
    pattern = (rf'CREATE INDEX IF NOT EXISTS\s+{re.escape(name)}\s+ON '
               rf'{re.escape(table)}\s*\(\s*{key}\s*\);')
    assert re.search(pattern, _read(os.path.join(MIGRATIONS, files[0]))), \
        f'{files[0]} does not idempotently create {name} on {table} ({key})'


# ── 1. the indexes exist in schema.sql, matching the sort ───────────────────

def test_schema_declares_the_comment_order_index():
    _schema_index('idx_tcom_created', 'support.ticket_comments',
                  'created_dt DESC, comment_id DESC')


def test_schema_declares_the_action_order_index():
    _schema_index('idx_tact_created', 'support.ticket_actions',
                  'created_dt DESC, action_id DESC')


# ── 2. an existing data dir gets them on boot, idempotently ─────────────────

def test_migration_creates_the_comment_order_index_if_not_exists():
    _migration_index('idx_tcom_created', 'support.ticket_comments',
                     'created_dt DESC, comment_id DESC')


def test_migration_creates_the_action_order_index_if_not_exists():
    _migration_index('idx_tact_created', 'support.ticket_actions',
                     'created_dt DESC, action_id DESC')


def test_migration_is_not_concurrently():
    # entrypoint runs migrations before supervisord starts — no writers exist,
    # and CONCURRENTLY inside a transaction would fail the boot.
    files = sorted(f for f in os.listdir(MIGRATIONS)
                   if f.endswith('.sql') and 'ticket_order_indexes' in f)
    assert files
    body = _read(os.path.join(MIGRATIONS, files[0]))
    assert re.search(r'CREATE INDEX IF NOT EXISTS', body)
    assert not re.search(r'CREATE INDEX CONCURRENTLY', body, re.IGNORECASE)


# ── 3. option A: both routes keep their limit/offset contract ───────────────

def test_ticket_comments_route_order_and_contract_unchanged():
    src = _route_source('/support/ticket-comments')
    assert 'ORDER BY created_dt DESC, comment_id DESC LIMIT %s OFFSET %s' in src
    params = _route_params('/support/ticket-comments')
    assert params['limit'].startswith('Query(500, le=5000)'), params['limit']
    assert params['offset'] == '0', params['offset']
    # The keyset cursor is additive (t_194a7be7): the offset defaults above are
    # still the no-cursor path, and the cursor pair is optional on its own.
    assert params['created_before'] == 'None', params['created_before']
    assert params['created_before_id'] == 'None', params['created_before_id']
    assert params['count'] == 'True', params['count']


def test_ticket_actions_route_order_and_contract_unchanged():
    src = _route_source('/support/ticket-actions')
    assert 'ORDER BY created_dt DESC, action_id DESC LIMIT %s OFFSET %s' in src
    params = _route_params('/support/ticket-actions')
    assert params['limit'].startswith('Query(500, le=5000)'), params['limit']
    assert params['offset'] == '0', params['offset']
    assert params['created_before'] == 'None', params['created_before']
    assert params['created_before_id'] == 'None', params['created_before_id']
    assert params['count'] == 'True', params['count']
