"""
The ticket first-response contract (t_529c17bb).

`mart_support_ticket_sla.tickets_unanswered` was structurally 0 (0 of 19,603 on
test/107) because the lifecycle UPDATE backfilled `first_response_dt` on every
touch:

    first_response_dt = COALESCE(t.first_response_dt,
                                 t.created_dt + (random() * interval '2 hours'))

so a queue move, an escalation handoff or a customer reply answered a ticket.
These tests pin the fixed contract at the source level (CI's blocking `test` job
has no postgres and no fastapi, so they cannot be SQL round-trips), plus one
behavioural test of `_create_tickets` against a fake cursor:

1. **The bulk UPDATE stamps first_response_dt only when a response happened.**
   No unconditional COALESCE, no `random() * interval` fallback; the stamp is
   `CASE WHEN v.responded AND t.first_response_dt IS NULL THEN v.changed_dt`.
2. **Only one statement in the model writes first_response_dt** — the UPDATE —
   so a reopen / auto-close cannot quietly erase or invent an answer.
3. **Creation only draws a response for `cfg.queues.first_response_rate` of
   agent-assigned tickets, and writes the acknowledgement comment at exactly
   first_response_dt** — a ticket with a NULL first_response_dt has no
   customer-visible agent comment, so "unanswered" is not contradicted by the
   comment stream.
4. **Both levers are real config keys** (QueueConfig + SCHEMA + the shipped
   config.yaml), so a future cleanup cannot hardcode them back.
"""
import os
import re
import sys
import types
from datetime import datetime

# Both industries ship same-named packages (config, models, scenarios); when
# the full suite runs in one pytest process the earlier import wins the
# sys.modules cache. Purge + force our own path first.
_HERE = os.path.dirname(os.path.abspath(__file__))
_GEN = os.path.abspath(os.path.join(_HERE, '..'))
for _m in [k for k in sys.modules
           if k in ('config', 'main', 'models', 'scenarios')
           or k.startswith('models.') or k.startswith('scenarios.')]:
    sys.modules.pop(_m, None)
while _GEN in sys.path:
    sys.path.remove(_GEN)
sys.path.insert(0, _GEN)

from config import Config, SCHEMA  # noqa: E402
from models import tickets  # noqa: E402

ROOT = os.path.abspath(os.path.join(_HERE, '..', '..', '..'))
TICKETS_SRC = os.path.join(ROOT, 'support', 'generator', 'models', 'tickets.py')
CONFIG_YAML = os.path.join(ROOT, 'support', 'config.yaml')


def _source():
    with open(TICKETS_SRC) as fh:
        return fh.read()


def _statements(source):
    """Every triple-quoted SQL literal in tickets.py, in file order."""
    return re.findall(r'"""(.*?)"""', source, re.DOTALL)


# ── 1/2. the lifecycle stamp is an event, not a backfill ─────────────────────

def test_no_unconditional_first_response_backfill():
    source = _source()
    assert 'COALESCE(t.first_response_dt' not in source, (
        'the unconditional first_response_dt COALESCE is back — every ticket the '
        'lifecycle ever touches would be "answered" again (t_529c17bb)')
    assert "random() * interval '2 hours'" not in source, (
        'a random interval fallback for first_response_dt is back')


def test_lifecycle_stamps_first_response_only_when_responded():
    statements = _statements(_source())
    upd = [s for s in statements if 'UPDATE support.tickets AS t' in s]
    assert upd, 'the lifecycle bulk UPDATE statement is gone'
    statement = max(upd, key=len)
    assert re.search(
        r'first_response_dt\s*=\s*CASE\s+WHEN\s+v\.responded\s+'
        r'AND\s+t\.first_response_dt\s+IS\s+NULL\s+'
        r'THEN\s+v\.changed_dt\s+ELSE\s+t\.first_response_dt\s+END', statement), \
        'the first_response_dt stamp is not gated on v.responded:\n' + statement
    # the per-update flag travels in the VALUES tuple beside sim_dt
    assert 'v(agent, status, qid, touches, id, responded, changed_dt)' in statement


def test_first_response_dt_has_exactly_one_writer():
    """Only the lifecycle UPDATE sets first_response_dt; INSERTS supply it."""
    source = _source()
    assignments = re.findall(r'first_response_dt\s*=\s*', source)
    assert len(assignments) == 1, (
        f'{len(assignments)} assignments to first_response_dt — expected the one '
        'responded-gated CASE in the lifecycle UPDATE')


def test_unanswered_resolve_branch_is_wired_to_the_config_lever():
    source = _source()
    assert 'cfg.queues.unanswered_resolve_rate' in source, (
        'the silent-resolve branch is not gated on the config rate — the '
        'unanswered population would vanish or become a hardcoded constant')
    assert '(t.first_response_dt IS NULL) AS awaiting_first_response' in source, \
        'the lifecycle SELECT no longer carries the awaiting_first_response fact'
    assert '(t.first_response_dt IS NULL OR t.first_response_dt <= %s)' in source, \
        ('the lifecycle can touch a ticket before its creation-time reply exists, '
         'so a later comment could predate first_response_dt')


# ── 3. creation: a response is a fact, and the comment is stamped at it ──────

class _FakeCursor:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, *args, **kwargs):
        return None

    def fetchall(self):
        return []

    def fetchone(self):
        return None


class _FakeConn:
    def __init__(self):
        self.commits = 0

    def cursor(self):
        return _FakeCursor()

    def commit(self):
        self.commits += 1


class _FixedRandom:
    """A deterministic stand-in for the module's `random`."""

    def __init__(self, draw, minute=5):
        self.draw = draw
        self.minute = minute

    def random(self):
        return self.draw

    def randint(self, a, b):
        # A range-keyed value (not a constant) so the creation-time reply draw
        # (2..90) and the acknowledgement-comment minute draw (1..15) are
        # distinguishable: an implementation that stamps the comment from its
        # own draw instead of first_response_dt produces 11 vs 5 and fails.
        if (a, b) == (2, 90):
            return 5
        if (a, b) == (1, 15):
            return 11
        return a

    def choice(self, seq):
        return seq[0]

    def choices(self, seq, weights=None, k=1):
        return [seq[0]] * k

    def uniform(self, a, b):
        return a


def _run_create(monkeypatch, draw):
    captured = []

    def fake_execute_values(cur, sql, rows, fetch=False):
        captured.append((sql, rows))
        if 'INSERT INTO support.tickets' in sql:
            return [(f'tid-{i}', 1000 + i) for i in range(len(rows))]
        return None

    monkeypatch.setattr(tickets, 'execute_values', fake_execute_values)
    monkeypatch.setattr(tickets, '_pick_agent',
                        lambda conn, qcode, exclude=None: 'agent-1')
    monkeypatch.setattr(tickets, '_weighted_queue', lambda cfg, ctx: 'billing')
    monkeypatch.setattr(tickets, '_subject_for', lambda q: 'Order missing')
    monkeypatch.setattr(tickets, '_sample_sentiment', lambda ctx: 'neutral')
    monkeypatch.setattr(tickets, '_sample_priority', lambda s, q: 'medium')
    monkeypatch.setattr(tickets, 'random', _FixedRandom(draw))

    cfg = Config()
    queues = [{'queue_id': 'q-1', 'code': 'billing', 'name': 'Billing',
               'categories': [], 'sla_hours': 24, 'avg_resolve_hours': 8}]
    customers = [{'customer_id': 'c-1'}]
    ctx = types.SimpleNamespace(scenario_tag=None, sentiment_shift=0.0,
                                volume_multiplier=1.0)
    sim_dt = datetime(2026, 12, 29, 12, 0, 0)
    tickets._create_tickets(_FakeConn(), cfg, sim_dt, 1, ctx, queues, customers)
    return sim_dt, captured


def test_creation_answered_ticket_carries_its_reply_at_first_response_dt(monkeypatch):
    sim_dt, captured = _run_create(monkeypatch, draw=0.0)
    ticket_rows = next(rows for sql, rows in captured
                       if 'INSERT INTO support.tickets' in sql)
    first_resp = ticket_rows[0][11]
    assert first_resp is not None, 'a 0.0 draw with an agent must answer the ticket'
    assert first_resp > sim_dt

    comments = next(rows for sql, rows in captured
                    if 'INSERT INTO support.ticket_comments' in sql)
    public_agent = [c for c in comments
                    if c[1] == 'agent' and c[4] is False]
    assert public_agent, 'an answered ticket must carry an agent reply comment'
    assert public_agent[0][5] == first_resp, (
        'the acknowledgement comment is not stamped at first_response_dt — '
        'the comment stream and the response stamp disagree')


def test_unanswered_creation_ticket_has_no_public_agent_comment(monkeypatch):
    sim_dt, captured = _run_create(monkeypatch, draw=0.99)
    ticket_rows = next(rows for sql, rows in captured
                       if 'INSERT INTO support.tickets' in sql)
    assert ticket_rows[0][11] is None, (
        'a draw above first_response_rate must leave first_response_dt NULL')
    comments = [c for sql, rows in captured
                if 'INSERT INTO support.ticket_comments' in sql for c in rows]
    public_agent = [c for c in comments if c[1] == 'agent' and c[4] is False]
    assert not public_agent, (
        'an unanswered ticket has a customer-visible agent comment: '
        '"unanswered" is contradicted by its own comment stream')


# ── 4. the levers are config, not hardcoded constants ────────────────────────

def test_both_first_response_levers_are_config_keys():
    cfg = Config()
    for name, default in (('first_response_rate', 0.9),
                          ('unanswered_resolve_rate', 0.35)):
        assert hasattr(cfg.queues, name), f'QueueConfig lost {name}'
        assert 0.0 <= getattr(cfg.queues, name) <= 1.0, name
        assert getattr(cfg.queues, name) == default
        assert (('queues', name), ('queues', name)) in SCHEMA, \
            f'{name} is not in SCHEMA'

    with open(CONFIG_YAML) as fh:
        shipped = fh.read()
    assert re.search(r'^\s*first_response_rate:\s*0\.90\s*$', shipped, re.M), \
        'support/config.yaml does not ship first_response_rate'
    assert re.search(r'^\s*unanswered_resolve_rate:\s*0\.35\s*$', shipped, re.M), \
        'support/config.yaml does not ship unanswered_resolve_rate'
