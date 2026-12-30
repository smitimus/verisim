"""
The support contract data-lab consumes — insert clocks, state clocks, the sNPS
denominator, and an email that has a domain (t_d2f7dae5).

Everything here is a SOURCE-level assertion (no postgres, no fastapi): CI's
blocking `test` job installs pytest/psycopg2/faker/pyyaml and nothing else, so a
test that imported the app would fail there while passing on a dev box — the same
trap `tools/gen_api_docs.py` documents. What cannot be checked without a container
(the routes actually answering 200 with the new keys) lives in
`support/api/tests/test_endpoints.py`, which runs against the built image.

What is pinned, and why each one is here:

1. **`_seed_email` always produces an ``@domain``.** It used to start at
   ``f"{first}.{last}"`` and append ``@example.com`` only on a collision, so every
   non-colliding seed customer got a bare name: 2,456 of 40,454 addresses on the
   CT106 source had no ``@``, in a column declared ``NOT NULL UNIQUE``.
2. **Both mutated-in-place tables carry a state clock.** `survey.surveys` is
   answered in place and `training.assignments` is driven up its status ladder in
   place, and neither recorded when. Without `updated_at` an incremental consumer
   loads every survey as unanswered and never sees a completion or an overdue
   assignment — silently, because the row it already holds looks fine.
3. **Every writer that changes state bumps that clock in the same statement.**
   A column that exists and is never bumped is worse than no column: it reads as
   "nothing has changed".
4. **`resolved_dt` is the simulated instant, not `NOW()`.** A backfill stamped
   every resolution with the wall clock of the replay, which made the ticket
   survey selector (tickets resolved 1–2 days before the simulated instant) find
   nothing during a backfill — the ticket channel had ZERO surveys in a 14-day
   window — and inflated measured resolution time to 412 h for one month against
   46–58 h for the months written in realtime.
5. **The API's window parameters exist, with the defaults data-lab relies on.**
6. **The image can actually apply the schema change to an EXISTING data dir.**
   `schema.sql` reaches a first run only, so a new column needs a migration file
   that the entrypoint applies on every boot, and the Dockerfile must copy it.
"""
import ast
import os
import re
import sys

# Both industries ship same-named packages (config, main, models, scenarios); when
# the full multi-industry suite runs in one pytest process the earlier import wins
# the sys.modules cache. Purge + force this product's dir first.
_HERE = os.path.dirname(os.path.abspath(__file__))
_GEN = os.path.abspath(os.path.join(_HERE, '..'))
for _m in [k for k in sys.modules
           if k in ('config', 'main', 'models', 'scenarios')
           or k.startswith('models.') or k.startswith('scenarios.')]:
    sys.modules.pop(_m, None)
while _GEN in sys.path:
    sys.path.remove(_GEN)
sys.path.insert(0, _GEN)

from models.customers import _seed_email  # noqa: E402

ROOT = os.path.abspath(os.path.join(_HERE, '..', '..', '..'))
SCHEMA = os.path.join(ROOT, 'support', 'generator', 'schema.sql')
API = os.path.join(ROOT, 'base', 'api', 'main.py')
MIGRATIONS = os.path.join(ROOT, 'support', 'standalone', 'migrations')
ENTRYPOINT = os.path.join(ROOT, 'support', 'standalone', 'entrypoint.sh')
DOCKERFILE = os.path.join(ROOT, 'support', 'standalone', 'Dockerfile')


def _read(path):
    with open(path) as fh:
        return fh.read()


def _model(name):
    return _read(os.path.join(ROOT, 'support', 'generator', 'models', name))


# ── 1. seed emails ───────────────────────────────────────────────────────────

def test_seed_email_always_has_a_domain():
    taken = set()
    emails = [_seed_email('Sherry', 'Harrison', taken) for _ in range(2000)]
    missing = [e for e in emails if '@' not in e or e.startswith('@') or e.endswith('@')]
    assert not missing, f"{len(missing)} seed address(es) without a domain, e.g. {missing[:3]}"
    assert len(set(emails)) == len(emails), "seed addresses must be unique"


def test_seed_email_disambiguates_a_collision_with_a_suffix():
    taken = set()
    first = _seed_email('Sherry', 'Harrison', taken)
    second = _seed_email('Sherry', 'Harrison', taken)
    assert first == 'sherry.harrison@example.com'
    assert second == 'sherry.harrison1@example.com'


def test_seed_email_repeat_calls_keep_the_domain_through_many_collisions():
    taken = set()
    for _ in range(40):
        email = _seed_email('Ann', 'Lee', taken)
        assert email.endswith('@example.com'), email
        assert len(email) <= 255
    assert len(taken) == 40


# ── 2/3. the state clocks ───────────────────────────────────────────────────

def _table_block(schema_text, table):
    match = re.search(rf"CREATE TABLE {re.escape(table)}\s*\((.*?)\n\);",
                      schema_text, re.DOTALL)
    assert match, f"CREATE TABLE {table} not found in schema.sql"
    return match.group(1)


def _has_column(schema_text, table, column):
    return re.search(rf"^\s*{re.escape(column)}\s+", _table_block(schema_text, table),
                     re.MULTILINE) is not None


def test_schema_declares_the_state_clocks():
    schema = _read(SCHEMA)
    assert _has_column(schema, 'survey.surveys', 'updated_at')
    assert _has_column(schema, 'training.assignments', 'updated_at')
    # the insert clocks were already there and are what the delta windows use
    for table in ('survey.surveys', 'training.assignments',
                  'support.tickets', 'voice.calls', 'chat.sessions',
                  'chat.messages'):
        assert _has_column(schema, table, 'created_at'), table


def _bumps_updated_at(source, statement_fragment):
    """True when the statement containing `statement_fragment` sets updated_at."""
    start = source.find(statement_fragment)
    assert start != -1, f"statement not found: {statement_fragment!r}"
    end = source.find('"""', start)
    statement = source[start:end if end != -1 else len(source)]
    return re.search(r"updated_at\s*=\s*NOW\(\)", statement) is not None


def test_survey_response_pass_bumps_the_state_clock():
    assert _bumps_updated_at(_model('survey.py'), 'UPDATE survey.surveys AS s')


def test_training_ladder_bumps_the_state_clock():
    source = _model('training.py')
    assert _bumps_updated_at(source, "SET status = 'in_progress'")
    assert _bumps_updated_at(source, 'SET status = v.st, completed_dt = v.cd')
    assert _bumps_updated_at(source, "SET status = 'overdue'")


def test_tickets_resolution_is_the_simulated_instant():
    source = _model('tickets.py')
    start = source.index('UPDATE support.tickets AS t')
    statement = source[start:start + source[start:].index('"""')]
    assert 'THEN v.changed_dt ELSE t.resolved_dt END' in statement
    # the old form: a resolution stamped with the wall clock of the replay
    assert 'THEN NOW() ELSE t.resolved_dt END' not in source
    # sim_dt travels inside the tuple — `execute_values` owns the one %s
    # (`responded` travels beside it, last before changed_dt; t_529c17bb)
    assert 'AS v(agent, status, qid, touches, id, responded, changed_dt)' in statement
    assert re.search(r"\[u \+ \(sim_dt,\) for u in updates\]", source)


# ── 5. the API surface data-lab consumes ────────────────────────────────────

def _route_params(path):
    """Parameter names -> default literal (as source text) for one route.

    Parsed from the SOURCE with `ast` because the CI test job has no fastapi.
    """
    tree = ast.parse(_read(API))
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for decorator in node.decorator_list:
            if not isinstance(decorator, ast.Call):
                continue
            if not decorator.args:
                continue
            target = decorator.args[0]
            if not (isinstance(target, ast.Constant) and target.value == path):
                continue
            args = node.args.args[-len(node.args.defaults):] if node.args.defaults else []
            params = {}
            for arg, default in zip(args, node.args.defaults):
                params[arg.arg] = ast.unparse(default)
            return params
    raise AssertionError(f"route {path} not found in base/api/main.py")


CLOCK_PARAMS = ('created_after', 'created_before')


def test_the_six_interaction_routes_take_an_insert_clock():
    for path in ('/support/tickets', '/support/voice/calls', '/support/chat/sessions',
                 '/support/chat/messages', '/support/surveys',
                 '/support/training/assignments'):
        params = _route_params(path)
        for name in CLOCK_PARAMS:
            assert name in params, f"{path} has no {name}"
            assert params[name] == 'None', f"{path} {name} must default to None"


def test_the_mutated_in_place_routes_take_a_state_clock():
    for path in ('/support/tickets', '/support/surveys',
                 '/support/training/assignments'):
        params = _route_params(path)
        for name in ('updated_after', 'updated_before'):
            assert name in params, f"{path} has no {name}"


def test_surveys_keeps_its_historical_default_and_can_lift_it():
    # default True: an existing caller keeps the respondent population, and
    # `is_complete=false` is the only way to reach the non-respondents.
    default = _route_params('/support/surveys')['is_complete']
    assert default.startswith('Query(True'), default
    assert 'never answered' in default, default


def test_courses_can_see_a_retired_course():
    # absent -> live only (the old behaviour); false -> retired
    default = _route_params('/support/training/courses')['is_active']
    assert default.startswith('Query(None'), default


# ── 6. the schema change can reach an existing data dir ─────────────────────

def test_migration_exists_and_is_idempotent():
    files = sorted(f for f in os.listdir(MIGRATIONS) if f.endswith('.sql'))
    assert files, f"no migration files in {MIGRATIONS}"
    body = _read(os.path.join(MIGRATIONS, files[0]))
    for table in ('survey.surveys', 'training.assignments'):
        assert re.search(rf"ALTER TABLE {re.escape(table)}\s+ADD COLUMN IF NOT EXISTS "
                         rf"updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW\(\);", body), table


def test_entrypoint_applies_migrations_on_every_boot():
    entry = _read(ENTRYPOINT)
    assert 'MIGRATIONS_DIR=/app/migrations' in entry
    # applied OUTSIDE the first-run block: an existing volume is the whole point
    first_run_block = entry[entry.index('if [ "$FIRST_RUN" = "1" ]; then'):
                            entry.index('shopt -s nullglob')]
    assert 'migrations' not in first_run_block
    assert 'for migration in "${migrations[@]}"' in entry
    assert 'ON_ERROR_STOP=1' in entry


def test_dockerfile_ships_the_migrations():
    assert 'COPY support/standalone/migrations/ /app/migrations/' in _read(DOCKERFILE)
