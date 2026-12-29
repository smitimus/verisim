"""
Contact routing includes active team_lead employees — verisim card t_4b597c40.

The source's own /support/agents/performance endpoint counts department in
('agent','team_lead') as an agent (base/api/main.py), and data-lab's
mart_support_agent_scorecard deliberately includes the same pair, stating
"team leads are counted as agents: they take contacts". But every routing path
in the generator pinned department = 'agent':

  * models/tickets.py `_pick_agent`      WHERE department = 'agent'
  * models/voice.py   active_agents      department == 'agent'
  * models/chat.py    active_agents      department == 'agent'

so the 11 active team_lead employees had zero interactions on every channel and
the scorecard's department column was constant 'agent'.

These tests pin the contract DB-free:

1. models.hr.CONTACT_DEPARTMENTS is exactly ('agent', 'team_lead') — the pair
   the API endpoint and the scorecard mart agree on;
2. voice and chat route contacts to team_leads with matching skills, alongside
   agents, and never to qa / management even when they carry the same skills;
3. tickets' `_pick_agent` sends the same two-department set to the database
   (the WHERE clause is parameterised, not pinned to one literal).
"""
import os
import random
import sys
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch

_HERE = os.path.dirname(os.path.abspath(__file__))
_GEN = os.path.abspath(os.path.join(_HERE, '..'))
for _m in [k for k in sys.modules
           if k in ('config', 'config_schema', 'models', 'scenarios')
           or k.startswith('models.') or k.startswith('scenarios.')]:
    sys.modules.pop(_m, None)
while _GEN in sys.path:
    sys.path.remove(_GEN)
sys.path.insert(0, _GEN)

from config import Config  # noqa: E402
from models import chat as chat_model, hr as hr_model, voice as voice_model, tickets as tickets_model  # noqa: E402


QUEUE_CODES = ('billing', 'technical', 'account', 'shipping',
               'returns', 'escalations')
QUEUES = [{'queue_id': f'q-{code}', 'code': code, 'name': code.title()}
          for code in QUEUE_CODES]
ALL_SKILLS = list(QUEUE_CODES)
# 2 agents + 2 team leads + non-contact departments that also carry every skill
# (hr.py seeds qa/management with the full skill list). Only the first four may
# be routed; if the filter regresses to 'agent' only, team_leads get 0 rows.
AGENTS = [
    {'employee_id': 'a-1', 'department': 'agent',
     'skill_groups': ALL_SKILLS, 'aht_factor': 1.0},
    {'employee_id': 'a-2', 'department': 'agent',
     'skill_groups': ALL_SKILLS, 'aht_factor': 1.0},
    {'employee_id': 'tl-1', 'department': 'team_lead',
     'skill_groups': ALL_SKILLS, 'aht_factor': 1.0},
    {'employee_id': 'tl-2', 'department': 'team_lead',
     'skill_groups': ALL_SKILLS, 'aht_factor': 1.0},
    {'employee_id': 'qa-1', 'department': 'qa',
     'skill_groups': ALL_SKILLS, 'aht_factor': 1.0},
    {'employee_id': 'mg-1', 'department': 'management',
     'skill_groups': ALL_SKILLS, 'aht_factor': 1.0},
    {'employee_id': 'tr-1', 'department': 'training',
     'skill_groups': [], 'aht_factor': 1.0},
]
CONTACT_IDS = {'a-1', 'a-2', 'tl-1', 'tl-2'}
TEAM_LEAD_IDS = {'tl-1', 'tl-2'}
NON_CONTACT_IDS = {'qa-1', 'mg-1', 'tr-1'}
CUSTOMERS = [{'customer_id': f'c-{i}'} for i in range(10)]
SIM_DT = datetime(2026, 12, 29, 14, 30, 0)


class _Cursor:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _Conn:
    def __init__(self, fetch_rows=None, fetchone_row=None):
        self.commits = 0
        self.calls = []
        self._fetch_rows = fetch_rows or []
        self._fetchone_row = fetchone_row
        self.last_sql = None
        self.last_params = None

    def cursor(self):
        conn = self

        class _Cur(_Cursor):
            def execute(self, sql, params=None):
                conn.last_sql = sql
                conn.last_params = params
                conn.calls.append((sql, params))

            def fetchone(self):
                return conn._fetchone_row

            def fetchall(self):
                return conn._fetch_rows

        return _Cur()

    def commit(self):
        self.commits += 1


def test_contact_departments_is_the_pair_the_api_and_scorecard_use():
    assert hr_model.CONTACT_DEPARTMENTS == ('agent', 'team_lead')


def test_voice_routes_calls_to_team_leads_and_not_other_departments():
    captured = []

    def fake_execute_values(cur, sql, rows, *args, **kwargs):
        captured.append(rows)

    cfg = Config()
    # callback_rate is a 1.3.18 knob (t_d7b54aac); pin it to 0 when present so
    # this test measures inbound routing only and stays independent of that
    # branch.
    if hasattr(cfg.queues, 'callback_rate'):
        cfg.queues.callback_rate = 0.0
    ctx = SimpleNamespace(scenario_tag=None, call_stress=1.0, talk_multiplier=1.0)
    random.seed(41)
    with patch.object(voice_model, 'execute_values', fake_execute_values):
        voice_model.generate_calls(_Conn(), cfg, SIM_DT, 800, ctx,
                                   QUEUES, CUSTOMERS, AGENTS)
    assert captured, "generate_calls wrote nothing"
    # Column order: queue_id(0), customer_id(1), agent_id(2), ...
    routed = {r[2] for r in captured[0] if r[2] is not None}
    assert routed <= CONTACT_IDS
    assert 'tl-1' in routed and 'tl-2' in routed, (
        "team_leads took no calls: " + repr(sorted(routed)))
    assert routed & {'a-1', 'a-2'}, "agents took no calls"
    assert not (routed & NON_CONTACT_IDS)


def test_chat_routes_sessions_to_team_leads_and_not_other_departments():
    captured = []

    def fake_execute_values(cur, sql, rows, *args, **kwargs):
        captured.append((sql, rows))
        if kwargs.get('fetch'):
            return [(f's-{i}',) for i in range(len(rows))]
        return None

    cfg = Config()
    ctx = SimpleNamespace(scenario_tag=None, call_stress=1.0)
    random.seed(43)
    with patch.object(chat_model, 'execute_values', fake_execute_values):
        chat_model.generate_chats(_Conn(), cfg, SIM_DT, 400, ctx,
                                  QUEUES, CUSTOMERS, AGENTS)
    assert captured, "generate_chats wrote nothing"
    sessions = captured[0][1]
    # Column order: queue_id(0), customer_id(1), agent_id(2), ...
    routed = {r[2] for r in sessions if r[2] is not None}
    assert routed <= CONTACT_IDS
    assert 'tl-1' in routed and 'tl-2' in routed, (
        "team_leads took no chats: " + repr(sorted(routed)))
    assert routed & {'a-1', 'a-2'}, "agents took no chats"
    assert not (routed & NON_CONTACT_IDS)


def test_tickets_pick_agent_queries_both_contact_departments():
    conn = _Conn(fetchone_row=('tl-7',))
    picked = tickets_model._pick_agent(conn, 'billing')
    assert picked == 'tl-7'
    sql, params = conn.calls[-1]
    assert "department = ANY(%s)" in sql
    assert params[0] == ['agent', 'team_lead']
    assert params[1] == 'billing'
    assert "department = 'agent'" not in sql
