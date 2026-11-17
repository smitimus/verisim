"""
The loyalty ledger's CHAIN — t_4df9f782.

`pos.loyalty_point_transactions.balance_after` is not a per-row fact: it is the
running sum of the member's rows up to that row. The writer used to derive it
from a whole-ledger `SUM`, unbounded in time, and `_clear_date_range` (the
`force: true` backfill) deletes only the requested window. A forced rewrite of a
window NARROWER than a member's history therefore re-derived the replayed rows
against rows that came later — rows those replayed rows had funded, and whose
points the clear had just deleted.

Measured on a 3-store scratch data dir (2026-11-14..16): one pass over the
window, 0 offenders on HARD-40; a forced clear + rewrite of 2026-11-14 alone,
**11** (one member at -399). Same defect class as t_7e719944 (a demand ledger
accumulating across a re-generated day), found while proving that fix.

What is pinned here:

  1. the writer's anchor is "rows strictly before this batch's instant" — a
     row can never inherit a balance funded by a row that came after it;
  2. `settle_loyalty_ledger` re-derives a chain over a window it did not write,
     cuts back a redemption the re-derived chain cannot fund, and recomputes
     `pos.loyalty_members.points_balance` from the ledger (it is a derived
     column, not state);
  3. the settle is idempotent, and on a forward pass it writes nothing;
  4. `_ordered_pt_ids` makes `(instant, pt_id)` the order the rows were
     WRITTEN, without which no re-derivation can reproduce the chain.

The live equivalents are HARD-42 (chain) and HARD-43 (member balance) in
`cross_schema_integrity.py`; this file is the DB-free double of both.
"""
from datetime import datetime

import os
import random
from types import SimpleNamespace
from unittest.mock import patch

import grocery.generator.models.pos as pos
from grocery.generator.config import Config

from .loyalty_fakes import FakeLedger, apply_execute_values, ticket

DAY1 = datetime(2026, 11, 14, 0, 0)
DAY1_MID = datetime(2026, 11, 14, 10, 0)
DAY1_LATE = datetime(2026, 11, 14, 11, 0)
DAY1_END = datetime(2026, 11, 14, 23, 59, 59)
DAY2 = datetime(2026, 11, 15, 10, 0)


def _settle(ledger, since, member_ids=None):
    """`pos.settle_loyalty_ledger` against the fake (execute_values included)."""
    with patch.object(pos, 'execute_values',
                      side_effect=apply_execute_values(ledger)):
        return pos.settle_loyalty_ledger(ledger, since, member_ids)


def _write(ledger, txns, cfg=None, scenario=None):
    cfg = cfg or Config()
    scenario = scenario or SimpleNamespace(loyalty_redemption_modifier=1.0)
    ledger.add_tickets(txns)
    with patch.object(pos, 'execute_values',
                      side_effect=apply_execute_values(ledger)):
        pos._record_loyalty_points(ledger, txns, cfg, scenario)


def _two_day_ledger():
    """m1: bonus 300, day-1 earnings, a day-2 redemption those earnings funded."""
    ledger = FakeLedger({})
    ledger.add_member('m1', 900, 'silver')
    ledger.add_row('m1', 300, 0, 'bonus', 300, datetime.min)
    ledger.add_row('m1', 400, 0, 'purchase', 700, DAY1_MID, txn='t-d1a')
    ledger.add_row('m1', 200, 0, 'purchase', 900, DAY1_LATE, txn='t-d1b')
    ledger.add_row('m1', 0, 850, 'redemption', 50, DAY2, txn='t-d2a')
    ledger.add_row('m1', 25, 0, 'purchase', 75, DAY2, txn='t-d2b')
    return ledger


# ---------------------------------------------------------------------------
# 1. The writer anchors on the row's own past
# ---------------------------------------------------------------------------

def test_the_writer_anchors_on_rows_before_its_own_instant():
    """A replayed row must not inherit a balance from rows written later.

    The old writer summed the WHOLE ledger, so once a later day existed this
    batch's anchor was whatever those later rows left behind — negative when
    they were net redemptions (the measured defect). The settle is patched out
    here: this asserts what the WRITER posts, not what the repair does after.
    """
    ledger = FakeLedger({})
    ledger.add_member('m1', 0)
    # A later day that spent points the replayed day was supposed to have earned.
    ledger.add_row('m1', 0, 500, 'redemption', -500, DAY2, txn='t-later')

    txns = ledger.add_tickets([ticket('t-replay', 'm1', 40.0, DAY1_MID)])
    with patch.object(pos, 'execute_values',
                      side_effect=apply_execute_values(ledger)), \
         patch.object(pos, 'settle_loyalty_ledger', return_value={}):
        pos._record_loyalty_points(
            ledger, txns, Config(),
            SimpleNamespace(loyalty_redemption_modifier=1.0))

    posted = [r for r in ledger.rows if r.transaction_id == 't-replay']
    assert posted, "the replayed ticket wrote no ledger row"
    for row in posted:
        assert row.balance_after >= 0, (
            f"balance_after {row.balance_after} came from a row written later")

    # The whole-ledger sum — the old anchor — is -500, i.e. the row would have
    # been posted at -460. That is the defect this test exists for.
    whole_ledger = sum(r.points_earned - r.points_redeemed for r in ledger.rows
                       if r.transaction_id != 't-replay')
    assert whole_ledger < 0
    assert posted[-1].balance_after == int(40.0)


def test_a_forward_batch_is_a_no_op_to_settle():
    """The writer's arithmetic IS the chain, so settling it changes nothing."""
    random.seed(7)
    ledger = FakeLedger({'m1': (900, 'silver')})
    txns = [ticket(f't{i}', 'm1', 30.0, DAY1_MID) for i in range(12)]
    cfg = Config()
    cfg.loyalty.redemption_rate = 0.5

    _write(ledger, txns, cfg)

    assert not ledger.chain_identity_breaks()
    assert not ledger.negative_balances()
    assert not ledger.balance_mismatches()
    # ... and a second settle over the same range writes nothing at all.
    stats = _settle(ledger, DAY1)
    assert stats == {'rows_rechained': 0, 'redemptions_reduced': 0,
                     'members_rebalanced': 0, 'tier_changes': 0}


# ---------------------------------------------------------------------------
# 2. A narrow forced replay is settled
# ---------------------------------------------------------------------------

def test_a_narrow_replay_cannot_leave_a_negative_balance():
    """The measured case: clear day 1, rewrite it smaller, day 2 survives."""
    ledger = _two_day_ledger()
    ledger.delete_window(DAY1, DAY1_END)
    # The replay re-draws day 1 from new random baskets: 300 points, not 600.
    ledger.add_row('m1', 120, 0, 'purchase', 420, DAY1_MID, txn='t-new-a')
    ledger.add_row('m1', 180, 0, 'purchase', 600, DAY1_LATE, txn='t-new-b')

    # Before the settle the surviving day-2 redemption is funded by points that
    # no longer exist: re-deriving the chain alone puts the balance below zero.
    ledger.rechain_from('m1', DAY1, clamp=False)
    assert ledger.negative_balances(), (
        "the fixture no longer reproduces the defect — the day-2 redemption "
        "must be unfundable by the replayed day 1")

    stats = _settle(ledger, DAY1)
    assert stats['redemptions_reduced'] == 1
    assert not ledger.negative_balances()
    assert not ledger.chain_identity_breaks()
    assert not ledger.balance_mismatches()

    # The redemption is what was wrong, so what was wrong is what was cut back.
    redemption = [r for r in ledger.rows_for('m1') if r.reason == 'redemption'][0]
    assert redemption.points_redeemed == 600
    assert redemption.balance_after == 0


def test_a_member_whose_window_rows_are_never_rewritten_is_still_settled():
    """A replay does not re-visit every member, and the tail is still stale."""
    ledger = _two_day_ledger()
    ledger.add_member('m2', 700, 'silver')
    ledger.add_row('m2', 300, 0, 'bonus', 300, datetime.min)
    ledger.add_row('m2', 400, 0, 'purchase', 700, DAY1_MID, txn='t-m2-d1')
    ledger.add_row('m2', 0, 650, 'redemption', 50, DAY2, txn='t-m2-d2')

    ledger.delete_window(DAY1, DAY1_END)      # m2 gets no day-1 rows back at all
    stats = _settle(ledger, DAY1)

    assert stats['members_rebalanced'] >= 1
    assert not ledger.negative_balances()
    assert not ledger.chain_identity_breaks()
    assert ledger.members['m2']['points_balance'] == 0
    tail = [r for r in ledger.rows_for('m2') if r.reason == 'redemption'][0]
    assert tail.points_redeemed == 300 and tail.balance_after == 0


def test_the_settle_only_touches_the_members_it_is_given():
    ledger = _two_day_ledger()
    ledger.add_member('m2', 0)
    ledger.add_row('m2', 0, 90, 'redemption', -90, DAY2, txn='t-m2-ok')

    stats = _settle(ledger, DAY1, member_ids=['m2'])
    assert stats['rows_rechained'] == 0        # m2's rows are already consistent
    assert ledger.members['m1']['points_balance'] == 900   # untouched
    assert [r for r in ledger.rows_for('m1') if r.balance_after < 0] == []


def test_settle_is_idempotent():
    ledger = _two_day_ledger()
    ledger.delete_window(DAY1, DAY1_END)
    ledger.add_row('m1', 120, 0, 'purchase', 420, DAY1_MID, txn='t-new-a')

    first = _settle(ledger, DAY1)
    assert first['rows_rechained'] or first['redemptions_reduced']
    second = _settle(ledger, DAY1)
    assert second == {'rows_rechained': 0, 'redemptions_reduced': 0,
                      'members_rebalanced': 0, 'tier_changes': 0}


def test_settle_never_demotes_a_tier():
    ledger = _two_day_ledger()
    ledger.members['m1']['tier'] = 'platinum'      # earned long ago
    ledger.delete_window(DAY1, DAY1_END)
    _settle(ledger, DAY1)
    assert ledger.members['m1']['tier'] == 'platinum'


# ---------------------------------------------------------------------------
# 3. pt_id: the canonical order must be the write order
# ---------------------------------------------------------------------------

def test_ordered_pt_ids_ascend_in_handout_order():
    ids = pos._ordered_pt_ids(5000)
    assert ids == sorted(ids), "the canonical order is not the write order"
    assert len(set(ids)) == len(ids)
    # Two batches never interleave (a later batch must not sort below an
    # earlier one), so an all-instant tie could not reorder them.
    other = pos._ordered_pt_ids(5000)
    assert not set(ids) & set(other)


def test_the_writer_posts_pt_ids_in_chain_order():
    random.seed(13)
    ledger = FakeLedger({'m1': (4000, 'silver')})
    txns = [ticket(f't{i}', 'm1', 45.0, DAY1_MID) for i in range(30)]
    cfg = Config()
    cfg.loyalty.redemption_rate = 0.6

    _write(ledger, txns, cfg)

    chain = ledger.chain('m1')
    assert [r.pt_id for r in chain] == sorted(r.pt_id for r in chain)
    assert not ledger.chain_identity_breaks()


# ---------------------------------------------------------------------------
# 4. The tier helpers
# ---------------------------------------------------------------------------

def test_raise_tier_never_lowers_and_always_follows_the_thresholds():
    assert pos._raise_tier('bronze', 5000) == 'platinum'
    assert pos._raise_tier('silver', 2000) == 'gold'
    assert pos._raise_tier('platinum', 10) == 'platinum'
    assert pos._raise_tier(None, 700) == 'silver'
    assert pos._tier_for(0) == 'bronze'
    assert pos._tier_for(499) == 'bronze'
    assert pos._tier_for(500) == 'silver'


# ---------------------------------------------------------------------------
# 5. The member population, and the repair script that must agree with it
#
# `points_balance` is derived from the ledger, so a member with NO ledger row
# is derived to 0 — not "left alone". The one-off repair
# `grocery/scripts/fix_loyalty_balance_after_source.sql` derives the same
# column on dirs written by the old generator, and it got this population
# wrong (t_455b61bd): its step 2 grouped the TRANSACTIONS, so a member whose
# rows had all been deleted by a forced backfill was never in the UPDATE at
# all. On a real dir that was 213 of 5,417 row-less members holding 94,747
# points — and the script's own HARD-43 check then reported them, unfixable by
# re-running it. The settle is the reference behaviour; these two tests keep
# the script's population from drifting away from it again.
# ---------------------------------------------------------------------------

SCRIPT_PATH = os.path.join(
    os.path.dirname(__file__), '..', '..', 'scripts',
    'fix_loyalty_balance_after_source.sql')

# What "drives from the members" means, structurally: every member is a row in
# the update's source, and a member with no ledger row contributes 0.
MEMBER_POPULATION = (
    'FROM pos.loyalty_members',
    'LEFT JOIN pos.loyalty_point_transactions',
    'COALESCE(',
)

# The pre-fix step 2, verbatim (5849c64). Kept as the teeth of the check below:
# a predicate that cannot tell these two statements apart pins nothing.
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


def _statements(sql):
    """The script's statements, with `--` comments stripped first.

    A comment line may contain a `;` (this script's does), so splitting the raw
    text would hand the driver a fragment.
    """
    stripped = '\n'.join(line.split('--', 1)[0] for line in sql.splitlines())
    return [s.strip() for s in stripped.split(';') if s.strip()]


def _derives_every_member(sql):
    one_line = ' '.join(sql.split())
    return all(marker in one_line for marker in MEMBER_POPULATION)


def test_a_member_whose_rows_all_went_is_derived_to_zero():
    """The settle's population is every member, including the row-less ones."""
    ledger = _two_day_ledger()
    ledger.members['m1']['points_balance'] = 75       # the ledger's own total
    ledger.add_member('m3', 250)                     # every row deleted by a clear
    assert ledger.balance_mismatches() == [('m3', 250, 0)], (
        "the fixture no longer reproduces HARD-43's row-less population")

    stats = _settle(ledger, DAY1)

    assert stats['members_rebalanced'] == 1
    assert ledger.members['m3']['points_balance'] == 0
    assert not ledger.balance_mismatches()


def test_the_repair_scripts_step2_derives_every_member_like_the_settle():
    """The script's member step must be the settle's member step."""
    script = open(SCRIPT_PATH, encoding='utf-8').read()
    member_updates = [s for s in _statements(script)
                      if s.startswith('WITH totals AS')]
    assert len(member_updates) == 1, member_updates

    assert _derives_every_member(member_updates[0]), (
        'step 2 of the repair script does not drive from pos.loyalty_members '
        'with a LEFT JOIN and COALESCE(..., 0), so a member with no ledger row '
        'is never re-derived')
    # ... and the settle, which the script is a one-off copy of, still does.
    assert _derives_every_member(pos._LOYALTY_MEMBER_SQL)


def test_the_old_step2_population_fails_that_check():
    """Teeth: the statement this card is about must not pass the check above."""
    assert not _derives_every_member(OLD_STEP2)
