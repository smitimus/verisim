"""
Training lifecycle invariants — mandatory obligations for every target
department, and a scoring ladder that records attempts and failed completions.

Background (data-lab t_21eeeb5f, verisim t_9c9d0639): the training-compliance
mart derives its obligation set from `training.courses.target_departments`, but
the generator only assigned mandatory courses to `department = 'agent'`, and the
scoring ladder only incremented `attempts` at completion, so every completed row
was completed-on-first-attempt and 37 team_lead/management obligations had no
assignment at all.

What these tests pin:

1. mandatory-assignment matching uses the same comma-split target list the mart
   uses (`string_to_array(replace(...,' ',''), ',')`), skips an empty target list,
   and selects every active department — not only `agent`;
2. the seed sweep backdates across the configured history window (respecting
   hire_date) and the daily sweep dates new obligations at sim_dt;
3. mandatory courses carry a trigger reason that varies by category
   (onboarding -> onboarding, other mandatory -> scheduled) with the matching due window;
4. the progress ladder scales its per-day hazards to a tick's simulated seconds,
   so hourly backfill ticks and 30-second realtime ticks compose to one daily rate;
5. every scoring attempt increments `attempts`, a below-pass attempt is recorded
   and stays open until `max_attempts`, and the terminal failed attempt completes
   the assignment with a below-pass score (a failed completion);
6. overdue assignments remain eligible for late completion, and every ladder
   writer bumps `updated_at` in the same statement;
7. (live DB half, skips unless `SUPPORT_TEST_DB` names an EMPTY scratch DB) a
   simulated 30-day backfill from a seeded roster leaves the obligation set fully
   assigned, all target departments represented, both trigger reasons, and the
   training state columns with non-constant, non-zero distributions.
"""
import os
import random
import re
import sys
import types
from datetime import datetime, timedelta

import pytest

# Both industries ship same-named packages (config, main, models, scenarios);
# when the full multi-industry suite runs in one pytest process the earlier
# import wins the sys.modules cache. Purge + force this product's dir first.
_HERE = os.path.dirname(os.path.abspath(__file__))
_GEN = os.path.abspath(os.path.join(_HERE, '..'))
for _m in [k for k in sys.modules
           if k in ('config', 'main', 'models', 'scenarios')
           or k.startswith('models.') or k.startswith('scenarios.')]:
    sys.modules.pop(_m, None)
while _GEN in sys.path:
    sys.path.remove(_GEN)
sys.path.insert(0, _GEN)

from config import Config  # noqa: E402
from models import training  # noqa: E402

ROOT = os.path.abspath(os.path.join(_HERE, '..', '..', '..'))
SCHEMA = os.path.join(ROOT, 'support', 'generator', 'schema.sql')
TRAINING_SRC = os.path.join(ROOT, 'support', 'generator', 'models', 'training.py')
MAIN_SRC = os.path.join(ROOT, 'support', 'generator', 'main.py')
CONFIG_SRC = os.path.join(ROOT, 'support', 'generator', 'config.py')
SHIPPED_YAML = os.path.join(ROOT, 'support', 'config.yaml')

NOW = datetime(2026, 12, 29, 16, 0, 0)


def _read(path):
    with open(path) as fh:
        return fh.read()


def _bumps_updated_at(source, statement_fragment):
    """True when the statement containing `statement_fragment` sets updated_at."""
    start = source.find(statement_fragment)
    assert start != -1, f"statement not found: {statement_fragment!r}"
    end = source.find('"""', start)
    statement = source[start:end if end != -1 else len(source)]
    return re.search(r"updated_at\s*=\s*NOW\(\)", statement) is not None


# ── 1. pure helpers: hazard scaling, target matching, trigger/due, dating ────

def test_tick_probability_composes_to_the_same_daily_rate_at_both_cadences():
    p_hour = training._tick_probability(0.35, 3600)
    p_tick = training._tick_probability(0.35, 30)
    daily_from_hours = 1.0 - (1.0 - p_hour) ** 24
    daily_from_ticks = 1.0 - (1.0 - p_tick) ** 2880
    assert daily_from_hours == pytest.approx(0.35, rel=1e-9)
    assert daily_from_ticks == pytest.approx(0.35, rel=1e-9)
    assert daily_from_ticks == pytest.approx(daily_from_hours, rel=1e-9)


def test_tick_probability_bounds():
    assert training._tick_probability(0.0, 3600) == 0.0
    assert training._tick_probability(0.4, 0) == 0.0
    assert training._tick_probability(1.0, 30) == 1.0


def test_target_departments_are_trimmed_and_empty_list_is_nobody():
    assert training._target_departments({'targets': ['agent', ' team_lead']}) == {
        'agent', 'team_lead'}
    assert training._target_departments({'targets': 'agent,management'}) == {
        'agent', 'management'}
    assert training._target_departments({'targets': []}) == set()
    assert training._target_departments({'targets': None}) == set()


def test_employees_for_course_targets_every_named_department():
    agents = [
        {'employee_id': '1', 'department': 'agent'},
        {'employee_id': '2', 'department': 'team_lead'},
        {'employee_id': '3', 'department': 'management'},
        {'employee_id': '4', 'department': 'qa'},
    ]
    course = {'targets': ['agent', 'team_lead']}
    assert {a['employee_id'] for a in training._employees_for_course(course, agents)} == {
        '1', '2'}
    assert training._employees_for_course({'targets': ['management']}, agents) == [
        agents[2]]


def test_mandatory_trigger_and_due_window_follow_the_course_category():
    cfg = Config()
    assert training._mandatory_trigger('onboarding') == 'onboarding'
    assert training._mandatory_trigger('compliance') == 'scheduled'
    assert training._due_hours('onboarding', cfg) == cfg.training.onboarding_within_days * 24
    assert training._due_hours('scheduled', cfg) == training.TRIGGER_DUE_HOURS['scheduled']


def test_assignment_time_backdates_within_the_history_and_respects_hire_date(monkeypatch):
    assert training._assignment_time(NOW, None, 0) == NOW

    monkeypatch.setattr(training.random, 'uniform', lambda a, b: 10.0)
    assert training._assignment_time(NOW, None, 30) == NOW - timedelta(days=10)

    # hired 5 days ago: the backdated assignment is clamped to the hire date
    hired = NOW - timedelta(days=5)
    advance = training._assignment_time(NOW, hired.date(), 30)
    assert advance == datetime(hired.year, hired.month, hired.day)
    assert advance <= NOW


# ── 2. source invariants ─────────────────────────────────────────────────────

def test_mandatory_sweep_matches_target_departments_for_every_department():
    src = _read(TRAINING_SRC)
    assert "e.department = 'agent'" not in src, (
        "the mandatory sweep must not be restricted to department='agent'")
    assert "department == 'agent'" not in src, (
        "scenario-trigger pools must not be restricted to department='agent'")
    assert 'e.department = ANY(string_to_array(' in src
    assert "replace(coalesce(c.target_departments, ''), ' ', '')" in src
    assert "btrim(coalesce(c.target_departments, '')) <> ''" in src
    assert 'e.status = \'active\'' in src
    assert 'c.is_active' in src and 'c.is_mandatory' in src
    assert 'AND NOT EXISTS (' in src, "the mandatory sweep must be idempotent"


def test_sweep_is_wired_at_seed_with_history_and_daily_at_sim_time():
    main = _read(MAIN_SRC)
    assert 'assign_missing_onboarding' not in main
    assert 'training.assign_missing_mandatory(' in main
    assert 'backdate_days=cfg.training.mandatory_history_days' in main
    # daily realtime sweep dates obligations at sim_dt (no backdating)
    assert re.search(r'training\.assign_missing_mandatory\(conn, cfg, sim_dt\)', main)


def test_progress_ladder_records_every_attempt_and_allows_failed_completion():
    src = _read(TRAINING_SRC)
    assert "a.status IN ('assigned','in_progress','overdue')" in src, (
        "overdue assignments must stay eligible to be scored/completed late")
    assert 'random() < 0.20' not in src, (
        "progress must use the simulated-second hazard, not a per-tick coin flip")
    assert 'attempts_new = attempts + 1' in src
    assert 'attempts_new >= max_attempts' in src
    assert 'SET score_pct = v.sc, attempts = v.at' in src, (
        "a below-pass attempt must be recorded (score + attempt) while staying open")
    assert "AND a.status IN ('in_progress','overdue')" in src
    assert 'elif attempts + 1 >= 3' not in src
    assert 'simulated_seconds' in _read(MAIN_SRC), (
        "generate_for_dt must pass its simulated_seconds into generate_training")


def test_every_training_ladder_writer_bumps_updated_at():
    src = _read(TRAINING_SRC)
    for fragment in ("SET status = 'in_progress'",
                     'SET score_pct = v.sc, attempts = v.at',
                     'SET status = v.st, completed_dt = v.cd',
                     "SET status = 'overdue'"):
        assert _bumps_updated_at(src, fragment), fragment


def test_new_training_knobs_are_in_the_dataclass_schema_and_shipped_yaml():
    src = _read(CONFIG_SRC)
    yaml = _read(SHIPPED_YAML)
    for key in ('mandatory_history_days', 'study_start_rate_per_day',
                'attempt_rate_per_day', 'max_attempts'):
        assert re.search(rf'\b{key}\s*:\s*(int|float)\s*=', src), key
        assert f"'{key}'" in src, f"{key} missing from SCHEMA"
        assert re.search(rf'^\s+{key}\s*:', yaml, re.MULTILINE), (
            f"{key} missing from support/config.yaml")


# ── 3. live DB half: a simulated backfill over a seeded roster ───────────────

def _dsn():
    return os.environ.get('SUPPORT_TEST_DB')


@pytest.fixture(scope='module')
def scratch_conn():
    dsn = _dsn()
    if not dsn:
        pytest.skip(
            "SUPPORT_TEST_DB not set — the training lifecycle test needs an EMPTY "
            "scratch Postgres database (it applies support/generator/schema.sql "
            "and drops the schemas at teardown)")
    psycopg2 = pytest.importorskip('psycopg2')
    try:
        conn = psycopg2.connect(dsn, connect_timeout=5)
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f'SUPPORT_TEST_DB is not reachable: {exc}')
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('training.assignments')")
        existing = cur.fetchone()[0]
        if existing is not None:
            conn.close()
            pytest.skip(
                'SUPPORT_TEST_DB already has training.assignments — this fixture '
                'applies schema.sql and drops the schemas at teardown, so it refuses '
                'any database that is not empty')
        cur.execute(_read(SCHEMA))
    try:
        yield conn
    finally:
        with conn.cursor() as cur:
            for schema in ('hr', 'support', 'voice', 'chat', 'survey',
                           'training', 'control'):
                cur.execute(f'DROP SCHEMA IF EXISTS {schema} CASCADE')
        conn.close()


def _seed_roster(conn):
    """A contact-centre roster covering every department (no Faker, no randomness)."""
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO hr.locations (location_id, name, address, city, state, "
            "zip, opened_date, location_type) VALUES (gen_random_uuid(), "
            "'Training Test Center', '1 Test Way', 'Austin', 'TX', '78701', "
            "DATE '2020-01-01', 'contact_center') RETURNING location_id")
        location_id = cur.fetchone()[0]
        counts = [('agent', 40), ('team_lead', 12), ('management', 8),
                  ('qa', 2), ('training', 2)]
        seq = 0
        for dept, n in counts:
            for _ in range(n):
                seq += 1
                cur.execute(
                    "INSERT INTO hr.employees (location_id, first_name, last_name, "
                    "email, hire_date, department, job_title, hourly_rate, status) "
                    "VALUES (%s, %s, %s, %s, DATE '2020-01-01', %s, %s, 20.00, "
                    "'active')",
                    (location_id, f'Emp{seq}', dept, f'emp{seq}@example.com',
                     dept, dept.title()))
    return conn


def _obligation_missing_count(conn):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT COUNT(*) FROM (
                SELECT e.employee_id, c.course_id
                FROM hr.employees e
                JOIN training.courses c
                  ON c.is_active AND c.is_mandatory
                 AND btrim(coalesce(c.target_departments, '')) <> ''
                 AND e.department = ANY(string_to_array(
                         replace(coalesce(c.target_departments, ''), ' ', ''), ','))
                WHERE e.status = 'active'
            ) o
            LEFT JOIN training.assignments a
                   ON a.agent_id = o.employee_id AND a.course_id = o.course_id
            WHERE a.assignment_id IS NULL
        """)
        return cur.fetchone()[0]


def _one(conn, sql, params=()):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchone()[0]


def test_mandatory_obligations_are_assigned_for_every_target_department(scratch_conn):
    conn = scratch_conn
    cfg = Config()
    _seed_roster(conn)
    courses = training.seed_courses(conn, cfg)

    inserted = training.assign_missing_mandatory(
        conn, cfg, NOW, backdate_days=cfg.training.mandatory_history_days)
    assert inserted == 40 * 4 + 12 * 2 + 8 * 1, (
        f'expected agent/tl/mgmt obligations, got {inserted}')
    assert _obligation_missing_count(conn) == 0, (
        'an active employee / mandatory target course pair has no assignment')

    # idempotent second pass
    assert training.assign_missing_mandatory(
        conn, cfg, NOW, backdate_days=cfg.training.mandatory_history_days) == 0

    # qa/training are named by no mandatory course's targets
    assert _one(conn, """
        SELECT COUNT(*) FROM training.assignments a
        JOIN hr.employees e ON e.employee_id = a.agent_id
        WHERE e.department IN ('qa', 'training')
    """) == 0

    # trigger reason follows the course category, and the due window matches it
    onboarding = _one(conn, """
        SELECT COUNT(*) FROM training.assignments
        WHERE trigger_reason = 'onboarding'
    """)
    scheduled = _one(conn, """
        SELECT COUNT(*) FROM training.assignments
        WHERE trigger_reason = 'scheduled'
    """)
    assert onboarding > 0 and scheduled > 0, (onboarding, scheduled)
    assert _one(conn, """
        SELECT COUNT(*) FROM training.assignments
        WHERE trigger_reason = 'onboarding'
          AND due_dt <> assigned_dt + (%s * INTERVAL '1 day')
    """, (cfg.training.onboarding_within_days,)) == 0
    assert _one(conn, """
        SELECT COUNT(*) FROM training.assignments
        WHERE trigger_reason = 'scheduled'
          AND due_dt <> assigned_dt + INTERVAL '21 days'
    """) == 0

    # seed backdating spreads obligations across the history (not one instant)
    spread_days = _one(conn, """
        SELECT EXTRACT(EPOCH FROM (MAX(assigned_dt) - MIN(assigned_dt))) / 86400
        FROM training.assignments
    """)
    assert spread_days > 20, f'assignments were not backdated: spread {spread_days} days'

    # run a simulated 30-day backfill at hourly cadence
    random.seed(9001)
    sim = NOW - timedelta(days=cfg.training.mandatory_history_days)
    agents = _fetch_agents(conn)
    ctx = types.SimpleNamespace(scenario_tag='normal')
    while sim <= NOW:
        training.generate_training(conn, cfg, sim, ctx, courses, agents, [], 3600)
        sim += timedelta(hours=1)

    statuses = dict(_rows(conn, 'SELECT status, COUNT(*) FROM training.assignments GROUP BY status'))
    assert statuses.get('completed', 0) > 0, statuses
    assert any(statuses.get(s, 0) > 0 for s in ('assigned', 'in_progress', 'overdue')), (
        f'the lifecycle ended with no open assignment: {statuses}')

    max_attempts = _one(conn, 'SELECT MAX(attempts) FROM training.assignments')
    assert max_attempts >= 2, 'no multi-attempt row was recorded'
    assert _one(conn, 'SELECT COUNT(*) FROM training.assignments WHERE attempts >= 2') > 0

    assert _one(conn, """
        SELECT COUNT(*) FROM training.assignments a
        JOIN training.courses c ON c.course_id = a.course_id
        WHERE a.status = 'completed' AND a.score_pct < c.pass_score
    """) > 0, 'no failed completion was recorded'
    assert _one(conn, """
        SELECT COUNT(*) FROM training.assignments a
        JOIN training.courses c ON c.course_id = a.course_id
        WHERE a.status = 'completed' AND a.score_pct >= c.pass_score
    """) > 0, 'no passing completion was recorded'
    assert _one(conn, """
        SELECT COUNT(*) FROM training.assignments
        WHERE status = 'completed' AND completed_dt > due_dt
    """) > 0, 'no late completion was recorded'
    assert _one(conn, """
        SELECT COUNT(*) FROM training.assignments
        WHERE status = 'completed' AND completed_dt <= due_dt
    """) > 0, 'no on-time completion was recorded'
    assert _one(conn, """
        SELECT COUNT(DISTINCT EXTRACT(DAY FROM (completed_dt - assigned_dt)))
        FROM training.assignments WHERE completed_dt IS NOT NULL
    """) >= 2, 'days_to_complete is constant'
    assert _one(conn, """
        SELECT COUNT(*) FROM training.assignments
        WHERE completed_dt IS NULL AND due_dt < %s
    """, (NOW,)) > 0, 'no currently-overdue assignment'
    assert statuses.get('overdue', 0) > 0, 'no overdue-status row'
    assert _one(conn, "SELECT COUNT(*) FROM training.assignments WHERE status = 'overdue'") > 0
    assert _one(conn, """
        SELECT COUNT(*) FROM training.assignments WHERE status = 'assigned'
    """) > 0, 'no not-started assignment'
    assert _one(conn, """
        SELECT COUNT(DISTINCT trigger_reason) FROM training.assignments
    """) == 2

    # every writer bumped updated_at past created_at (a state clock that never moves
    # is the t_d2f7dae5 defect)
    assert _one(conn, """
        SELECT COUNT(*) FROM training.assignments
        WHERE updated_at < created_at
    """) == 0


def _fetch_agents(conn):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT employee_id, location_id, department, skill_groups, aht_factor, status
            FROM hr.employees WHERE status = 'active'
        """)
        return [
            {'employee_id': str(r[0]), 'location_id': str(r[1]), 'department': r[2],
             'skill_groups': (r[3] or '').split(',') if r[3] else [],
             'aht_factor': float(r[4]), 'status': r[5]}
            for r in cur.fetchall()
        ]


def _rows(conn, sql, params=()):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()
