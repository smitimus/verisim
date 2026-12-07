-- =============================================================================
-- fix_loyalty_balance_after_source.sql
--
-- Re-derive `pos.loyalty_point_transactions.balance_after` — and the member
-- column it feeds — on an EXISTING data dir, so HARD-40/42/43 go green without
-- regenerating history.
--
-- THIS IS THE WHOLE-LEDGER MANUAL FORM. For the published, MEMBER-SCOPED entry
-- point — the one an external pruner (data-lab's source retention) must call
-- after deleting ledger rows, and the one the contract names as
-- `source_delete_requires_rederive` — use the DB function instead (t_fc63e4f3):
--
--     SELECT * FROM pos.rechain_loyalty_ledger(ARRAY[<member ids>]::uuid[]);
--
-- It is the same walk, restricted to a member set, idempotent, and it also
-- reports what it wrote. This file stays as the DBA's whole-ledger repair tool
-- and as the readable derivation of the closed form below; if either changes,
-- change both.
--
-- WHY THIS EXISTS (t_4df9f782). The ledger is a chain: a row's balance is the
-- running sum of that member's rows up to it. The generator used to derive it
-- from a whole-ledger SUM, so every row a BACKFILL wrote after realtime had
-- already moved on was inflated by rows that came later, and a forced backfill
-- of a window narrower than a member's history could go negative (measured: 0
-- offenders on one pass over a 3-day window, 11 after replaying one of its days
-- alone). The generator now anchors on "rows strictly before this row" and
-- settles the chain after every pass, so a fresh dir is clean; this script is
-- for the dirs written before that fix (33,482 HARD-42 offenders on the
-- 815,955-row dir this was written against).
--
-- THE ORDER is `(instant, pt_id)`, where a row's instant is its parent
-- transaction's `transaction_dt` and an opening-balance row (`reason = 'bonus'`,
-- `transaction_id IS NULL`) is pre-history — hence `TIMESTAMPTZ '-infinity'`,
-- not NULLS LAST. `pt_id` only breaks ties inside one instant, and the
-- generator now hands out pt_ids in write order so that tie order is the order
-- the rows were written.
--
-- THE CLAMP. A redemption cannot exceed the balance in front of it. Where the
-- re-derived chain cannot fund one — a surviving row funded by points a cleared
-- window used to hold — the redemption AMOUNT is what is wrong, so it is cut
-- back to what the chain affords and `balance_after` stays a real balance. The
-- closed form below is why that is one set-based statement instead of a
-- row-by-row walk:
--
--     b_i        = s_i + GREATEST(base, MAX over j<=i of (earned_j - s_j))
--     redeemed_i = earned_i + LAG(b_i, default base) - b_i      (0 when it earns)
--
-- with `s` the running sum of `earned - redeemed` and `base` what the member
-- held before the first row. It matches
-- `grocery/generator/models/pos.py::settle_loyalty_ledger` step for step; if
-- that function changes, change this too.
--
-- Safe to re-run: a second pass writes nothing (the WHERE skips equal rows).
-- Run it as the schema owner (the generator's role writes these tables):
--
--     psql -U postgres -d grocery -v ON_ERROR_STOP=1 -f fix_loyalty_balance_after_source.sql
-- =============================================================================

-- Step 1: re-derive the chain, clamping every redemption the chain cannot fund.
WITH scope AS (
    SELECT lpt.pt_id,
           lpt.member_id,
           COALESCE(t.transaction_dt, TIMESTAMPTZ '-infinity') AS instant,
           lpt.points_earned AS earned,
           lpt.points_redeemed AS redeemed,
           lpt.points_earned - lpt.points_redeemed AS net
    FROM pos.loyalty_point_transactions lpt
    LEFT JOIN pos.transactions t ON t.transaction_id = lpt.transaction_id
), cum AS (
    SELECT scope.*,
           SUM(net) OVER w AS running
    FROM scope
    WINDOW w AS (PARTITION BY member_id ORDER BY instant, pt_id
                 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
), walk AS (
    SELECT cum.*,
           running + GREATEST(0, MAX(earned - running) OVER w) AS balance_after
    FROM cum
    WINDOW w AS (PARTITION BY member_id ORDER BY instant, pt_id
                 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
), fixed AS (
    SELECT walk.*,
           CASE WHEN redeemed = 0 THEN 0
                ELSE earned + LAG(balance_after, 1, 0) OVER w - balance_after
           END AS redeemed_after
    FROM walk
    WINDOW w AS (PARTITION BY member_id ORDER BY instant, pt_id)
)
UPDATE pos.loyalty_point_transactions lpt
SET balance_after = fixed.balance_after,
    points_redeemed = fixed.redeemed_after
FROM fixed
WHERE lpt.pt_id = fixed.pt_id
  AND (lpt.balance_after <> fixed.balance_after
       OR lpt.points_redeemed <> fixed.redeemed_after);

-- Step 2: `points_balance` is DERIVED from the ledger, not state. Recomputed
-- from the chain's end so a replayed window cannot leave it disagreeing with
-- the ledger by the whole of the deleted window (HARD-43: 0 offenders on a
-- healthy dir, 300 of 300 after a narrow forced replay with the old writer).
--
-- THE POPULATION IS EVERY MEMBER, not every member that HAS a ledger row.
-- `_clear_date_range` deletes a window's ledger rows and the replay re-draws
-- them; a member whose rows all fell inside that window and were never
-- re-drawn keeps its member row and nothing else. A total derived by grouping
-- the TRANSACTIONS simply does not contain those members, so the UPDATE never
-- matches them and their stale state value survives every re-run — measured on
-- a real dir (2026-11-16): 213 of 5,417 row-less members holding 94,747 points
-- of phantom liability, which step 3 below then reported as its own HARD-43
-- offenders while re-running the script could never clear them. Drive from
-- `pos.loyalty_members` with a LEFT JOIN and `COALESCE(..., 0)`, exactly as
-- `_LOYALTY_MEMBER_SQL` in `grocery/generator/models/pos.py` does, so a member
-- with no ledger row is re-derived to 0.
WITH totals AS (
    SELECT m.member_id,
           COALESCE(SUM(l.points_earned - l.points_redeemed)::INT, 0) AS total
    FROM pos.loyalty_members m
    LEFT JOIN pos.loyalty_point_transactions l ON l.member_id = m.member_id
    GROUP BY m.member_id
)
UPDATE pos.loyalty_members m
SET points_balance = totals.total, updated_at = NOW()
FROM totals
WHERE m.member_id = totals.member_id
  AND m.points_balance <> totals.total;

-- Step 3: report. Zero rows here, and HARD-40/42/43 green, is the pass.
SELECT 'HARD-40 offenders' AS check, count(*)::INT AS rows
FROM pos.loyalty_point_transactions
WHERE (points_earned > 0) = (points_redeemed > 0)
   OR balance_after < 0
UNION ALL
SELECT 'HARD-43 offenders', count(*)::INT
FROM (
    SELECT m.member_id, m.points_balance,
           COALESCE(SUM(l.points_earned - l.points_redeemed), 0) AS total
    FROM pos.loyalty_members m
    LEFT JOIN pos.loyalty_point_transactions l ON l.member_id = m.member_id
    GROUP BY m.member_id, m.points_balance
) t
WHERE points_balance <> total;
