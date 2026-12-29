"""
Training model — courses, assignments, completions.

Mandatory obligations
---------------------
Every ACTIVE employee is assigned every ACTIVE MANDATORY course whose
`target_departments` names their department — not only `department = 'agent'`.
That is the same obligation set data-lab's mart_support_training_compliance
derives from `training.courses.target_departments`, so the match uses the same
comma split and skips an empty target list (a mandatory course aimed at nobody is
an obligation for nobody, not for everybody).

The seeded roster's mandatory assignments are dated across
`training.mandatory_history_days` (the fresh-boot backfill lookback) so the
lifecycle has a realistic past rather than every obligation being stamped at one
instant; employees picked up by the daily sweep are dated at the sweep instant.
Trigger reason follows the course category:
  * `onboarding`  -> 'onboarding', due after `training.onboarding_within_days`
  * other mandatory courses -> 'scheduled', due after TRIGGER_DUE_HOURS['scheduled']

Optional/remedial assignments keep their original triggers:
  * they accumulate detractor surveys (qa_finding)
  * scenario events fire (new_feature on product_launch, recall_event on outage)
  * a manager requests (scheduled sweep)

Progress ladder
---------------
Open statuses are `assigned`, `in_progress` and `overdue`:
  * `assigned` -> `in_progress` with hazard `training.study_start_rate_per_day`;
  * `in_progress` or `overdue` -> ONE SCORING ATTEMPT with hazard
    `training.attempt_rate_per_day`. EVERY attempt increments `attempts`; a
    below-pass attempt records score_pct + attempts and stays open, unless it
    reached `training.max_attempts`, which completes the assignment as a FAILED
    completion (status='completed' with score_pct below the course's pass_score);
  * the overdue sweep marks open assignments past due as status='overdue', and
    they stay eligible to be completed late (completed_dt > due_dt).

Hazards are stated PER SIMULATED DAY and converted to the tick's simulated
seconds, so a simulated day written by 24 hourly backfill ticks and one written by
2,880 30-second realtime ticks carry the same expected progression — the volume
law's argument applied to the training lifecycle.
"""
import random
import logging
from datetime import datetime, timedelta

from psycopg2.extras import execute_values

from config import Config

log = logging.getLogger(__name__)

SECONDS_PER_DAY = 86400
PROGRESS_BATCH_LIMIT = 500

COURSES = [
    ('ONB-101', 'CarePoint Onboarding: Systems & Tools', 'onboarding', 120, 85,
     True, 'agent,team_lead'),
    ('ONB-102', 'Onboarding: Empathy & Communication', 'onboarding', 90, 80,
     True, 'agent'),
    ('PRD-210', 'Product Deep-Dive: Billing Platform', 'product', 60, 80,
     False, 'agent'),
    ('PRD-215', 'Product Deep-Dive: Mobile Apps', 'product', 60, 80,
     False, 'agent'),
    ('CMP-301', 'Compliance: PCI-DSS Handling', 'compliance', 75, 90,
     True, 'agent,team_lead'),
    ('CMP-305', 'Compliance: Data Privacy (GDPR/CCPA)', 'compliance', 60, 90,
     True, 'agent,management'),
    ('SFT-410', 'De-escalating Angry Customers', 'soft_skills', 45, 75,
     False, 'agent'),
    ('SFT-420', 'Chat Conciseness & Multitasking', 'soft_skills', 40, 75,
     False, 'agent'),
    ('SYS-501', 'Ticket Queue Management', 'system', 50, 80,
     False, 'agent,team_lead'),
    ('SYS-505', 'ACD & Telephony Troubleshooting', 'system', 55, 80,
     False, 'agent,team_lead'),
]

TRIGGER_DUE_HOURS = {
    'onboarding': 7 * 24,
    'qa_finding': 5 * 24,
    'new_feature': 10 * 24,
    'recall_event': 3 * 24,
    'scheduled': 21 * 24,
    'manager_request': 14 * 24,
}


def _target_departments(course):
    """The parsed target list of a course dict (or of a targets string/list)."""
    raw = course.get('targets') if isinstance(course, dict) else course
    if isinstance(raw, str):
        raw = raw.split(',')
    return {str(d).strip() for d in (raw or []) if str(d).strip()}


def _employees_for_course(course, agents):
    """Active employees whose department is named by the course's targets."""
    targets = _target_departments(course)
    return [a for a in agents if a.get('department') in targets]


def _mandatory_trigger(category):
    """Trigger reason a mandatory assignment carries for its course category."""
    return 'onboarding' if category == 'onboarding' else 'scheduled'


def _due_hours(trigger, cfg: Config):
    """Hours from assignment to due date for a trigger."""
    if trigger == 'onboarding':
        return cfg.training.onboarding_within_days * 24
    return TRIGGER_DUE_HOURS[trigger]


def _tick_probability(rate_per_day, simulated_seconds):
    """One tick's probability from a per-SIMULATED-DAY hazard.

    Survival over a tick covering `simulated_seconds` is
    ``(1 - rate_per_day) ** (simulated_seconds / 86400)``: 24 hourly backfill
    ticks and 2,880 30-second realtime ticks compose to the same daily rate.
    """
    if rate_per_day <= 0 or simulated_seconds <= 0:
        return 0.0
    if rate_per_day >= 1:
        return 1.0
    return 1.0 - (1.0 - rate_per_day) ** (simulated_seconds / SECONDS_PER_DAY)


def _assignment_time(sim_dt, hire_date, backdate_days):
    """When a missing mandatory assignment is dated.

    Seeded obligations are spread across `backdate_days` of simulated history;
    an assignment never predates the employee's hire date.
    """
    when = sim_dt
    if backdate_days and backdate_days > 0:
        when = sim_dt - timedelta(days=random.uniform(0, backdate_days))
    if hire_date is not None:
        hire_dt = datetime(hire_date.year, hire_date.month, hire_date.day,
                           tzinfo=sim_dt.tzinfo)
        if when < hire_dt:
            when = hire_dt
    return when


def seed_courses(conn, cfg: Config):
    """Idempotent course catalog seed. Returns list of course dicts."""
    with conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO training.courses
                (code, name, category, duration_minutes, pass_score,
                 is_mandatory, target_departments)
            VALUES %s
            ON CONFLICT (code) DO NOTHING
        """, COURSES)
        conn.commit()
        cur.execute("""
            SELECT course_id::text, code, name, category, duration_minutes,
                   is_mandatory, target_departments
            FROM training.courses WHERE is_active = TRUE
        """)
        return [{'course_id': r[0], 'code': r[1], 'name': r[2], 'category': r[3],
                 'duration_minutes': r[4], 'is_mandatory': r[5],
                 'targets': (r[6] or '').split(',')} for r in cur.fetchall()]


def assign_missing_mandatory(conn, cfg: Config, sim_dt, backdate_days=0):
    """Give every active employee each active mandatory course targeting
    their department (idempotent, one assignment per employee/course pair).

    Covers both the seeded cohort and hires made by maybe_hire_employee.
    `backdate_days` spreads the seeded cohort's assignments across the simulated
    history; 0 (the daily sweep) dates every new obligation at sim_dt.
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT e.employee_id::text, e.hire_date,
                   c.course_id::text, c.category
            FROM hr.employees e
            JOIN training.courses c
              ON c.is_active
             AND c.is_mandatory
             AND btrim(coalesce(c.target_departments, '')) <> ''
             AND e.department = ANY(string_to_array(
                     replace(coalesce(c.target_departments, ''), ' ', ''), ','))
            WHERE e.status = 'active'
              AND NOT EXISTS (
                  SELECT 1 FROM training.assignments a
                  WHERE a.agent_id = e.employee_id
                    AND a.course_id = c.course_id)
            ORDER BY e.employee_id, c.course_id
        """)
        rows = cur.fetchall()
        ins = []
        for employee_id, hire_date, course_id, category in rows:
            trigger = _mandatory_trigger(category)
            assigned_at = _assignment_time(sim_dt, hire_date, backdate_days)
            due = assigned_at + timedelta(hours=_due_hours(trigger, cfg))
            ins.append((employee_id, course_id, assigned_at, due,
                        'assigned', trigger))
        if ins:
            execute_values(cur, """
                INSERT INTO training.assignments
                    (agent_id, course_id, assigned_dt, due_dt, status, trigger_reason)
                VALUES %s
            """, ins)
            conn.commit()
    return len(ins)


def generate_training(conn, cfg: Config, sim_dt, ctx, courses, agents,
                      detractor_agent_ids, simulated_seconds):
    """
    Daily-ish training model:
      * qa_finding assignments for detractor agents
      * scenario-triggered assignments (new_feature / recall_event) to the
        departments the chosen course targets
      * progress: assigned -> in_progress -> scored attempts -> completed;
        failed attempts are recorded, and a terminal failed attempt completes
        the assignment with a below-pass score
      * overdue detection (overdue assignments remain eligible for late scoring)
    Returns (assigned, completed).
    """
    assigned = 0
    completed = 0

    with conn.cursor() as cur:
        # 1) QA remedial: agents with detractor clusters get De-escalation
        deesc = next((c for c in courses if c['code'] == 'SFT-410'), None)
        if deesc and detractor_agent_ids and random.random() < cfg.training.qa_assignment_rate * 8:
            target = random.choice(detractor_agent_ids)
            due = sim_dt + timedelta(hours=TRIGGER_DUE_HOURS['qa_finding'])
            cur.execute("""
                INSERT INTO training.assignments
                    (agent_id, course_id, assigned_dt, due_dt, status, trigger_reason)
                SELECT %s, %s, %s, %s, 'assigned', 'qa_finding'
                WHERE NOT EXISTS (
                    SELECT 1 FROM training.assignments
                    WHERE agent_id = %s::uuid AND course_id = %s::uuid
                      AND status IN ('assigned','in_progress')
                )
            """, (target, deesc['course_id'], sim_dt, due, target, deesc['course_id']))
            assigned += cur.rowcount if cur.rowcount > 0 else 0

        # 2) Scenario triggers
        tag = ctx.scenario_tag or ''
        if 'launch' in tag and random.random() < 0.4:
            feats = [c for c in courses if c['category'] == 'product']
            if feats:
                feat = random.choice(feats)
                pool = _employees_for_course(feat, agents)
                if pool:
                    agent = random.choice(pool)
                    due = sim_dt + timedelta(hours=TRIGGER_DUE_HOURS['new_feature'])
                    cur.execute("""
                        INSERT INTO training.assignments
                            (agent_id, course_id, assigned_dt, due_dt, status, trigger_reason)
                        SELECT %s, %s, %s, %s, 'assigned', 'new_feature'
                        WHERE NOT EXISTS (
                            SELECT 1 FROM training.assignments
                            WHERE agent_id = %s::uuid AND course_id = %s::uuid
                              AND trigger_reason = 'new_feature'
                        )
                    """, (agent['employee_id'], feat['course_id'], sim_dt, due,
                          agent['employee_id'], feat['course_id']))
                    assigned += max(0, cur.rowcount)
        if 'outage' in tag and random.random() < 0.5:
            refreshers = [c for c in courses if c['category'] == 'system']
            if refreshers:
                refresher = random.choice(refreshers)
                pool = _employees_for_course(refresher, agents)
                for _ in range(random.randint(1, 3)):
                    if not pool:
                        break
                    agent = random.choice(pool)
                    due = sim_dt + timedelta(hours=TRIGGER_DUE_HOURS['recall_event'])
                    cur.execute("""
                        INSERT INTO training.assignments
                            (agent_id, course_id, assigned_dt, due_dt, status, trigger_reason)
                        SELECT %s, %s, %s, %s, 'assigned', 'recall_event'
                        WHERE NOT EXISTS (
                            SELECT 1 FROM training.assignments
                            WHERE agent_id = %s::uuid AND course_id = %s::uuid
                              AND status IN ('assigned','in_progress')
                        )
                    """, (agent['employee_id'], refresher['course_id'], sim_dt, due,
                          agent['employee_id'], refresher['course_id']))
                    assigned += max(0, cur.rowcount)

        # 3) Progress open assignments (only ones that exist as of sim_dt —
        #    seed-time mandatory assignments carry backdated timestamps)
        p_open = _tick_probability(cfg.training.study_start_rate_per_day,
                                   simulated_seconds)
        p_attempt = _tick_probability(cfg.training.attempt_rate_per_day,
                                      simulated_seconds)
        max_attempts = int(cfg.training.max_attempts)
        cur.execute("""
            SELECT a.assignment_id::text, a.status, a.attempts, c.pass_score
            FROM training.assignments a
            JOIN training.courses c ON c.course_id = a.course_id
            WHERE a.status IN ('assigned','in_progress','overdue')
              AND a.assigned_dt <= %s
            ORDER BY a.due_dt, a.assignment_id
            LIMIT %s
        """, (sim_dt, PROGRESS_BATCH_LIMIT))
        rows = cur.fetchall()
        start_ids, retry_rows, done_rows = [], [], []
        for aid, status, attempts, pass_score in rows:
            if status == 'assigned':
                if random.random() < p_open:
                    start_ids.append(aid)
                continue
            if random.random() >= p_attempt:
                continue
            attempts_new = attempts + 1
            study = random.gauss(0.8, 0.2)
            score = min(100, max(30, round(float(pass_score) * max(0.6, study)
                                           + random.uniform(-4, 14), 1)))
            if score >= float(pass_score) or attempts_new >= max_attempts:
                done_rows.append((aid, score, attempts_new, 'completed'))
            else:
                retry_rows.append((aid, score, attempts_new))
        if start_ids:
            execute_values(cur, """
                UPDATE training.assignments AS a
                SET status = 'in_progress', started_dt = v.st, updated_at = NOW()
                FROM (VALUES %s) AS v(id, st)
                WHERE a.assignment_id = v.id::uuid AND a.status = 'assigned'
            """, [(i, sim_dt) for i in start_ids])
        if retry_rows:
            execute_values(cur, """
                UPDATE training.assignments AS a
                SET score_pct = v.sc, attempts = v.at, updated_at = NOW()
                FROM (VALUES %s) AS v(id, sc, at)
                WHERE a.assignment_id = v.id::uuid
                  AND a.status IN ('in_progress','overdue')
            """, retry_rows)
        if done_rows:
            execute_values(cur, """
                UPDATE training.assignments AS a
                SET status = v.st, completed_dt = v.cd, score_pct = v.sc,
                    attempts = v.at, started_dt = COALESCE(a.started_dt, v.sd),
                    updated_at = NOW()
                FROM (VALUES %s) AS v(id, sc, at, st, cd, sd)
                WHERE a.assignment_id = v.id::uuid
            """, [(r[0], r[1], r[2], r[3], sim_dt, sim_dt) for r in done_rows])
            completed += len(done_rows)

        # 4) Overdue sweep
        cur.execute("""
            UPDATE training.assignments
            SET status = 'overdue', updated_at = NOW()
            WHERE status IN ('assigned','in_progress')
              AND assigned_dt <= %s
              AND due_dt < %s
        """, (sim_dt, sim_dt))
        conn.commit()
    return assigned, completed
