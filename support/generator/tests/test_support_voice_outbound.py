"""
Voice direction — verisim card t_d7b54aac.

`voice.calls.direction` has always been CHECK (direction IN ('inbound',
'outbound')) and data-lab's mart_support_voice_service_level publishes
calls_inbound / calls_outbound, but models/voice.py hardcoded 'inbound' in all
three INSERT row tuples. That made calls_outbound structurally zero and
`direction` a constant column in raw_voice.calls, stg_support_voice_calls and
the mart.

These tests pin the new contract on the generator side, DB-free:

1. an outbound callback is emitted for an eligible inbound contact (abandoned,
   follow_up_ticket, voicemail) with a customer, at `queues.callback_rate`;
2. `callback_rate = 0` restores the old inbound-only output (the knob is wired);
3. every outbound row keeps the structural invariants the schema and the
   downstream tests rely on: agent-dialled (agent_id set), customer set, never
   abandoned, unanswered -> connect NULL + disposition 'voicemail' with zero
   talk/hold/ACW, answered -> non-negative timestamp ladder;
4. `callback_connect_rate` controls connected vs voicemail callbacks;
5. the single INSERT still carries all rows once, with `direction` in the
   column list, and a tick with no calls writes nothing.
"""
import os
import random
import sys
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import patch

import pytest

# Both industries ship same-named packages (config, models, scenarios); when
# the full multi-industry suite runs in one pytest process the earlier import
# wins the sys.modules cache. Purge + force this product's dir first.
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
from models import voice as voice_model  # noqa: E402


QUEUES = [{'queue_id': f'q-{code}', 'code': code}
          for code in ('billing', 'technical', 'account', 'shipping',
                       'returns', 'escalations')]
AGENTS = [{'employee_id': 'e-1', 'department': 'agent',
           'skill_groups': [q['code'] for q in QUEUES], 'aht_factor': 1.0},
          {'employee_id': 'e-2', 'department': 'agent',
           'skill_groups': [q['code'] for q in QUEUES], 'aht_factor': 1.0}]
CUSTOMERS = [{'customer_id': f'c-{i}'} for i in range(10)]
SIM_DT = datetime(2026, 12, 29, 14, 30, 0)


class _Cursor:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _Conn:
    def __init__(self):
        self.commits = 0

    def cursor(self):
        return _Cursor()

    def commit(self):
        self.commits += 1


def _run(n_calls=400, *, seed=11, callback_rate=0.35, callback_connect_rate=0.55,
         agents=None, queues=None, customers=None):
    """Call generate_calls against a fake connection, capturing the INSERT."""
    cfg = Config()
    cfg.queues.callback_rate = callback_rate
    cfg.queues.callback_connect_rate = callback_connect_rate
    ctx = SimpleNamespace(scenario_tag=None, call_stress=1.0, talk_multiplier=1.0)
    captured = []

    def fake_execute_values(cur, sql, rows, *args, **kwargs):
        captured.append((sql, rows))

    random.seed(seed)
    conn = _Conn()
    with patch.object(voice_model, 'execute_values', fake_execute_values):
        n, follow_ups = voice_model.generate_calls(
            conn, cfg, SIM_DT, n_calls, ctx,
            QUEUES if queues is None else queues,
            CUSTOMERS if customers is None else customers,
            AGENTS if agents is None else agents)
    rows = captured[0][1] if captured else []
    return {
        'n': n, 'follow_ups': follow_ups, 'rows': rows, 'sql': captured[0][0] if captured else None,
        'captured': captured, 'conn': conn,
    }


def _outbound(rows):
    return [r for r in rows if r[4] == 'outbound']


def _inbound(rows):
    return [r for r in rows if r[4] == 'inbound']


# Column order in the INSERT: queue_id(0), customer_id(1), agent_id(2),
# transferred_to_queue_id(3), direction(4), offered_dt(5), queued_dt(6),
# ring_dt(7), connect_dt(8), end_dt(9), wait_seconds(10), talk_seconds(11),
# hold_seconds(12), hold_count(13), after_call_work_seconds(14),
# abandoned(15), disposition(16), has_ticket(17), recording_url(18),
# scenario_tag(19).

def test_outbound_callbacks_are_emitted_for_inbound_contacts():
    out = _run(n_calls=1500, seed=7, callback_rate=0.35)
    rows = out['rows']
    assert len(_inbound(rows)) == 1500
    cbs = _outbound(rows)
    assert cbs, "callback_rate=0.35 produced no outbound calls at all"
    assert out['n'] == len(rows) == len(_inbound(rows)) + len(cbs)
    # Derived volume, not a replacement for the configured inbound budget.
    assert 0 < len(cbs) < 0.20 * len(rows)


def test_callback_rate_zero_keeps_inbound_only_output():
    out = _run(n_calls=400, seed=3, callback_rate=0.0)
    assert len(out['rows']) == 400
    assert {r[4] for r in out['rows']} == {'inbound'}
    assert _outbound(out['rows']) == []


def test_outbound_rows_keep_the_structural_invariants():
    out = _run(n_calls=1500, seed=5, callback_rate=1.0, callback_connect_rate=0.55)
    cbs = _outbound(out['rows'])
    assert len(cbs) > 20
    for r in cbs:
        (queue_id, cust, agent, _tr, direction, offered, queued, ring, connect,
         end, wait, talk, hold, holds, acw, abandoned, disp, has_ticket,
         recording, tag) = r
        assert direction == 'outbound'
        assert cust is not None, "outbound callback dialled a customerless contact"
        assert agent is not None, "outbound callback has no dialling agent"
        assert abandoned is False, "outbound call marked abandoned"
        assert has_ticket is False, "outbound callback seeded a ticket"
        assert offered <= SIM_DT, "callback offered outside the tick window"
        assert offered <= queued <= ring <= end
        assert wait == int((queued - offered).total_seconds())
        assert wait >= 2, "outbound dialer pacing missing"
        if connect is None:
            assert disp == 'voicemail'
            assert ring <= end
            assert talk == 0 and hold == 0 and holds == 0 and acw == 0
            assert recording is None
        else:
            assert disp in ('resolved', 'transferred')
            assert ring <= connect <= end
            assert talk >= 30
            if disp == 'transferred':
                assert _tr in {q['queue_id'] for q in QUEUES}


def test_callback_connect_rate_controls_answered_vs_voicemail():
    out = _run(n_calls=1000, seed=9, callback_rate=1.0, callback_connect_rate=0.0)
    cbs = _outbound(out['rows'])
    assert cbs
    assert all(r[8] is None and r[16] == 'voicemail' for r in cbs)

    out = _run(n_calls=1000, seed=9, callback_rate=1.0, callback_connect_rate=1.0)
    cbs = _outbound(out['rows'])
    assert cbs
    assert all(r[8] is not None and r[16] in ('resolved', 'transferred') for r in cbs)


def test_zero_calls_writes_nothing():
    out = _run(n_calls=0)
    assert out['n'] == 0
    assert out['captured'] == []
    assert out['conn'].commits == 0


def test_no_agents_still_writes_inbound_and_no_outbound():
    out = _run(n_calls=50, seed=2, callback_rate=1.0, agents=[])
    rows = out['rows']
    assert rows and _outbound(rows) == []
    # Every inbound row took the no-eligible-agent path: abandoned and unattributed.
    assert all(r[4] == 'inbound' and r[15] is True and r[2] is None for r in rows)


def test_one_insert_carries_direction_and_every_row():
    out = _run(n_calls=100, seed=4, callback_rate=1.0)
    assert len(out['captured']) == 1, "rows must go through one execute_values batch"
    sql, rows = out['captured'][0]
    assert 'INSERT INTO voice.calls' in sql
    assert 'direction' in sql
    assert all(len(r) == 20 for r in rows)
    assert {r[4] for r in rows} == {'inbound', 'outbound'}
    assert out['conn'].commits == 1


def test_shipped_config_accepts_and_exposes_the_callback_knobs():
    import yaml
    real = os.path.join(_GEN, '..', 'config.yaml')
    if not os.path.exists(real):
        pytest.skip('support config.yaml not found')
    with open(real) as fh:
        doc = yaml.safe_load(fh)
    assert doc['queues']['callback_rate'] == 0.35
    assert doc['queues']['callback_connect_rate'] == 0.55
    cfg = Config()
    assert cfg.queues.callback_rate == 0.35
    assert cfg.queues.callback_connect_rate == 0.55
