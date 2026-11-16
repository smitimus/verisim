"""A DB-free loyalty ledger that behaves like the real one.

`pos.loyalty_point_transactions` is a CHAIN, so a cursor stub that only records
what the writer posted cannot see whether the chain holds. This fake holds the
rows and applies the same rules the production SQL applies:

  * a row's instant is its parent transaction's `transaction_dt`, and an
    opening `bonus` row (no transaction) is pre-history (`-infinity`);
  * `balance_after` is the running sum in canonical `(instant, pt_id)` order;
  * a redemption can never exceed the balance in front of it;
  * `pos.loyalty_members.points_balance` is the member's ledger total.

It recognises the statements by the text they carry, so a production query that
changes shape raises here instead of silently passing — the same contract
`test_loyalty_redemption.py`'s original stub documented.

The real thing is exercised too: the generator suite runs against Postgres when
`GROCERY_TEST_DB` points at one, and the cross-schema sweep re-runs every
assertion (HARD-40/42/43) over a live data dir.
"""
from __future__ import annotations

from datetime import datetime
from uuid import UUID

PRE_HISTORY = datetime.min          # what `TIMESTAMPTZ '-infinity'` means here

# pt_ids are `uuid` in the DDL, so the fake issues UUIDs too: an opening row is
# `UUID(int=0)` (it sorts before every transaction, like `-infinity`), and rows
# added by a test count upward from a high base.
_PRE_HISTORY_ID = 0
_FIRST_ROW_ID = 1 << 100


class LedgerRow:
    __slots__ = ('pt_id', 'member_id', 'transaction_id', 'points_earned',
                 'points_redeemed', 'reason', 'balance_after', 'instant')

    def __init__(self, pt_id, member_id, transaction_id, points_earned,
                 points_redeemed, reason, balance_after, instant):
        self.pt_id = pt_id
        self.member_id = member_id
        self.transaction_id = transaction_id
        self.points_earned = points_earned
        self.points_redeemed = points_redeemed
        self.reason = reason
        self.balance_after = balance_after
        self.instant = instant

    def __repr__(self):  # pragma: no cover - debugging aid
        return (f"<row {self.member_id[:4]} {self.instant} "
                f"+{self.points_earned}/-{self.points_redeemed} "
                f"={self.balance_after} {self.reason}>")


class FakeLedger:
    """Members + the point ledger, with the production rules applied in Python."""

    def __init__(self, opening_balances: dict, lead_time=None):
        self.members = {}
        self.rows = []
        self.commits = 0
        self.lead_time = lead_time or datetime(2026, 1, 1, 0, 0)
        # transaction_id -> its `transaction_dt`: the ledger row's instant is
        # the PARENT's, exactly as the production queries read it.
        self.txn_instants = {}
        self._seq = 0
        for i, (member_id, (balance, tier)) in enumerate(opening_balances.items()):
            self.members[member_id] = {'points_balance': balance, 'tier': tier}
            if balance:
                # seed_loyalty_members writes the opening balance as a `bonus`
                # row with no transaction: pre-history, ahead of everything.
                self.rows.append(LedgerRow(
                    UUID(int=_PRE_HISTORY_ID), member_id, None, balance, 0,
                    'bonus', balance, PRE_HISTORY))

    # -- psycopg2 surface -------------------------------------------------
    def cursor(self, *a, **k):
        return _LedgerCursor(self)

    def commit(self):
        self.commits += 1

    # -- helpers ----------------------------------------------------------
    def add_row(self, member_id, earned, redeemed, reason, balance, instant,
                txn=None, pt_id=None):
        """Append a ledger row (a test standing in for a generator write)."""
        if pt_id is None:
            self._seq += 1
            pt_id = UUID(int=_FIRST_ROW_ID + self._seq)
        row = LedgerRow(pt_id, member_id, txn, earned, redeemed, reason,
                        balance, instant)
        self.rows.append(row)
        return row

    def add_member(self, member_id, balance, tier='bronze'):
        self.members[member_id] = {'points_balance': balance, 'tier': tier}

    def add_tickets(self, txns):
        """Register each transaction row's instant (its `transaction_dt`)."""
        for txn in txns:
            self.txn_instants[str(txn[0])] = txn[4]
        return txns

    def rows_for(self, member_id):
        return [r for r in self.rows if r.member_id == member_id]

    def chain(self, member_id):
        return sorted(self.rows_for(member_id), key=lambda r: (r.instant, str(r.pt_id)))

    def rows_at(self, instant):
        return [r for r in self.rows if r.instant == instant]

    def delete_window(self, start, end):
        """What `_clear_date_range` does: drop the window's rows, keep the rest."""
        self.rows = [r for r in self.rows
                     if not (start <= r.instant <= end
                             and r.transaction_id is not None)]

    def rechain_from(self, member_id, since, clamp=True):
        """Re-derive one member's chain from `since`, the way the sweep does it.

        `clamp=False` reproduces what the set-based phase on its own leaves
        behind: a redemption the re-derived chain cannot fund is *negative*.
        """
        rows = self.chain(member_id)
        running = sum(r.points_earned - r.points_redeemed
                      for r in rows if r.instant < since)
        for row in rows:
            if row.instant < since:
                continue
            before = running
            if clamp and row.points_redeemed > before:
                row.points_redeemed = before
            running = before + row.points_earned - row.points_redeemed
            row.balance_after = running

    def chain_identity_breaks(self):
        """HARD-42, in Python: rows whose balance is not their own prefix sum."""
        breaks = []
        for member_id in {r.member_id for r in self.rows}:
            running = 0
            for row in self.chain(member_id):
                running += row.points_earned - row.points_redeemed
                if row.balance_after != running:
                    breaks.append(row)
        return breaks

    def negative_balances(self):
        return [r for r in self.rows if r.balance_after < 0]

    def balance_mismatches(self):
        """HARD-43, in Python."""
        out = []
        for member_id, member in self.members.items():
            total = sum(r.points_earned - r.points_redeemed
                        for r in self.rows_for(member_id))
            if member['points_balance'] != total:
                out.append((member_id, member['points_balance'], total))
        return out


class _LedgerCursor:
    """Answers (and applies) exactly the statements the ledger code runs."""

    def __init__(self, ledger):
        self.ledger = ledger
        self.closed = False
        self.rowcount = 0
        self._result = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.closed = True
        return False

    # -- reading ----------------------------------------------------------
    def fetchone(self):
        return self._result[0] if self._result else None

    def fetchall(self):
        return list(self._result)

    def execute(self, sql, params=None):
        if self.closed:
            raise RuntimeError("cursor used after its `with` block closed it")
        q = ' '.join(sql.split())
        params = params if params is not None else {}
        if 'AS committed' in q:
            self._anchor(params)
        elif q.startswith('SELECT member_id, tier FROM pos.loyalty_members'):
            self._members(params)
        elif q.startswith('WITH scoped AS'):
            self._chain(params)
        elif q.startswith('SELECT DISTINCT lpt.member_id'):
            self._negative(params)
        elif q.startswith('SELECT lpt.pt_id, lpt.points_earned'):
            self._member_rows(params)
        elif q.startswith('UPDATE pos.loyalty_members lm SET points_balance'):
            self._rebalance(params)
        elif q.startswith('UPDATE pos.loyalty_point_transactions SET'):
            # the writer's plain `UPDATE ... WHERE member_id` is not used
            raise AssertionError(f'unexpected UPDATE in ledger fake: {q}')
        else:
            raise AssertionError(
                f'the loyalty writer ran an unexpected statement: {q}')

    # -- statements -------------------------------------------------------
    def _anchor(self, params):
        members = {str(m) for m in params['members']}
        since = params['since']
        totals = {}
        for row in self.ledger.rows:
            if row.member_id in members and row.instant < since:
                totals[row.member_id] = (totals.get(row.member_id, 0)
                                         + row.points_earned - row.points_redeemed)
        self._result = sorted(totals.items())
        self.rowcount = len(self._result)

    def _members(self, params):
        wanted = [str(m) for m in params['members']]
        self._result = [(m, self.ledger.members[m]['tier'])
                        for m in wanted if m in self.ledger.members]

    def _scope(self, params):
        members = params.get('members')
        since = params['since']
        rows = [r for r in self.ledger.rows if r.instant >= since]
        if members is not None:
            wanted = {str(m) for m in members}
            rows = [r for r in rows if r.member_id in wanted]
        return rows

    def _chain(self, params):
        since = params['since']
        rows = self._scope(params)
        anchors = {}
        scoped_members = {r.member_id for r in rows}
        for row in self.ledger.rows:
            if row.member_id in scoped_members and row.instant < since:
                anchors[row.member_id] = (anchors.get(row.member_id, 0)
                                          + row.points_earned - row.points_redeemed)
        running = dict(anchors)
        changed = 0
        for row in sorted(rows, key=lambda r: (r.instant, str(r.pt_id))):
            running[row.member_id] = (running.get(row.member_id, 0)
                                      + row.points_earned - row.points_redeemed)
            if row.balance_after != running[row.member_id]:
                row.balance_after = running[row.member_id]
                changed += 1
        self.rowcount = changed
        self._result = []

    def _negative(self, params):
        self._result = sorted({(r.member_id,)
                               for r in self._scope(params) if r.balance_after < 0})
        self.rowcount = len(self._result)

    def _member_rows(self, params):
        member = str(params['member'])
        since = params['since']
        rows = sorted((r for r in self.ledger.rows_for(member)
                       if r.instant >= since),
                      key=lambda r: (r.instant, str(r.pt_id)))
        self._result = [(r.pt_id, r.points_earned, r.points_redeemed,
                         r.balance_after) for r in rows]
        self.rowcount = len(self._result)

    def _rebalance(self, params):
        members = params.get('members')
        wanted = None if members is None else {str(m) for m in members}
        changed = []
        for member_id, member in self.ledger.members.items():
            if wanted is not None and member_id not in wanted:
                continue
            total = sum(r.points_earned - r.points_redeemed
                        for r in self.ledger.rows_for(member_id))
            if member['points_balance'] != total:
                member['points_balance'] = total
                changed.append((member_id, member['tier'], total))
        self._result = changed
        self.rowcount = len(changed)


def apply_execute_values(ledger):
    """A `pos.execute_values` stand-in that writes into the fake ledger."""

    def _apply(cur, sql, records, template=None):
        q = ' '.join(sql.split())
        if q.startswith('INSERT INTO pos.loyalty_point_transactions'):
            assert q.count('%s') == 1, "execute_values owns exactly one placeholder"
            for rec in records:
                ledger.rows.append(LedgerRow(
                    *rec, instant=ledger.txn_instants.get(str(rec[2]), PRE_HISTORY)))
            return
        if q.startswith('UPDATE pos.loyalty_point_transactions lpt'):
            by_id = {str(r.pt_id): r for r in ledger.rows}
            for pt_id, balance, redeemed in records:
                row = by_id[str(pt_id)]
                row.balance_after = balance
                row.points_redeemed = redeemed
            return
        if q.startswith('UPDATE pos.loyalty_members lm'):
            for member_id, tier in records:
                ledger.members[str(member_id)]['tier'] = tier
            return
        raise AssertionError(f'execute_values: unexpected statement: {q}')

    return _apply


def ticket(txn_id, member_id, total, instant, location='loc-1'):
    """A `txn_records` row — only the fields `_record_loyalty_points` reads."""
    return (txn_id, location, 'emp-1', member_id, instant,
            0.0, 0.0, 0.0, 0.0, total, 'normal')
