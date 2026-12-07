-- 009_loyalty_rechain.sql — the published source-side loyalty re-derive
-- (t_fc63e4f3)
--
-- WHAT THIS ADDS
-- --------------
-- `pos.rechain_loyalty_ledger(member_ids uuid[])`: re-derive
-- `pos.loyalty_point_transactions.balance_after` (HARD-42) and
-- `pos.loyalty_members.points_balance` (HARD-43) for the members an EXTERNAL
-- delete touched, from the rows that remain.
--
-- WHY IT HAS TO EXIST
-- -------------------
-- Both columns are DERIVED from a member's whole chain, and the only writer
-- that re-derives them — `settle_loyalty_ledger`, called by
-- `_record_loyalty_points` — runs for the members a generator batch wrote.
-- Nothing outside the generator could recompute them, so a source-side
-- retention delete stranded a PERMANENT drift: deleting a member's OLDEST
-- ledger row leaves every survivor wrong by that row's net, and because the
-- survivors are a legitimate PREFIX they stay pairwise-perfect and no
-- step/chain-suffix assertion can see it. data-lab measured exactly that on
-- dev/106 (2026-12-07): one 42-point row, HARD-42 = 76 offenders on one member,
-- HARD-43 = 1 member at 4,940 vs a ledger total of 4,898. Its answer,
-- `SOURCE_HELD` in `airflow/dags/tools/apply_retention.py` (data-lab 6e55c7d),
-- stops deleting `pos.loyalty_point_transactions` at the source entirely —
-- correct, but unbounded growth, because the contract still advertised the
-- delete as supported.
--
-- With this function the pruner can delete again: delete the rows, then
-- `SELECT pos.rechain_loyalty_ledger(ARRAY[<member ids>]::uuid[])` in the same
-- transaction. The requirement is published in the source DB as
-- `control.generator_contract.source_delete_requires_rederive`, so the contract
-- stops advertising the delete as safe without it.
--
-- WHY A MIGRATION AND NOT ONLY schema.sql
-- ---------------------------------------
-- `schema.sql` reaches only a FIRST run; `entrypoint.sh` applies every file
-- here as `postgres` on every boot (ON_ERROR_STOP=1), which is what an EXISTING
-- volume (dev/106, test/107, a release stack) needs before the pruner's call.
-- Listing it here also means the function exists before the generator process
-- starts, so a retention run that races the boot cannot fail on a missing
-- function.
--
-- IDEMPOTENT: `CREATE OR REPLACE`, applied on every boot of every volume,
-- including a volume this image just bootstrapped where `schema.sql` already
-- declared it. The body is byte-identical to `LOYALTY_RECHAIN_DDL` in
-- `grocery/generator/models/pos.py` and to the copy in `schema.sql`;
-- `grocery/generator/tests/test_loyalty_rechain.py` compares the three.
--
-- SECURITY INVOKER (the default): the caller applies its own privileges, so the
-- function grants no escalation. The pruner already holds DELETE on the ledger
-- and the generator role owns these tables on every shipped path.
--
-- SCOPE / IDEMPOTENCY (stated where a DBA will read it):
--   * member_ids NULL  = every member (whole-ledger repair)
--   * '{}'             = no-op
--   * a second call writes nothing (both UPDATEs skip equal rows)
--   * `tier` is untouched: a delete can only lower a balance and the generator's
--     tier rule is raise-only.

CREATE OR REPLACE FUNCTION pos.rechain_loyalty_ledger(member_ids uuid[] DEFAULT NULL)
RETURNS TABLE (rows_rechained integer, redemptions_reduced integer, members_rebalanced integer)
LANGUAGE plpgsql
AS $rechain$
DECLARE
    v_rows    integer := 0;
    v_reduced integer := 0;
    v_members integer := 0;
BEGIN
    -- The chain of every SURVIVING row, from zero, in the ledger's one
    -- canonical order. Closed form of the row-by-row walk in
    -- `settle_loyalty_ledger` / `fix_loyalty_balance_after_source.sql`:
    --     b_i = s_i + GREATEST(0, MAX over j<=i of (earned_j - s_j))
    -- with `s` the running sum of nets and `base` 0 (a re-derive from the rows
    -- that remain). A redemption the chain cannot fund is cut back to what it
    -- can, exactly as `_clamp_unfundable_redemptions` does.
    WITH scoped AS (
        SELECT lpt.pt_id,
               lpt.member_id,
               COALESCE(t.transaction_dt, TIMESTAMPTZ '-infinity') AS instant,
               lpt.points_earned AS earned,
               lpt.points_redeemed AS redeemed,
               lpt.points_earned - lpt.points_redeemed AS net
        FROM pos.loyalty_point_transactions lpt
        LEFT JOIN pos.transactions t ON t.transaction_id = lpt.transaction_id
        WHERE member_ids IS NULL
           OR lpt.member_id = ANY(member_ids)
    ), cum AS (
        SELECT scoped.*,
               SUM(net) OVER w AS running
        FROM scoped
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
    ), updated AS (
        UPDATE pos.loyalty_point_transactions lpt
        SET balance_after   = fixed.balance_after,
            points_redeemed = fixed.redeemed_after
        FROM fixed
        WHERE lpt.pt_id = fixed.pt_id
          AND (lpt.balance_after <> fixed.balance_after
               OR lpt.points_redeemed <> fixed.redeemed_after)
        RETURNING (fixed.redeemed <> fixed.redeemed_after) AS clamped
    )
    SELECT count(*)::integer,
           (count(*) FILTER (WHERE clamped))::integer
    INTO v_rows, v_reduced
    FROM updated;

    -- `points_balance` is DERIVED, not state: the member's ledger total, 0 when
    -- no row remains. Driven from `pos.loyalty_members` (LEFT JOIN,
    -- COALESCE(..., 0)) so a member whose rows were ALL deleted is zeroed
    -- rather than skipped — the population bug
    -- `fix_loyalty_balance_after_source.sql` step 2 had to be taught. `tier` is
    -- deliberately untouched: a delete can only LOWER a balance and the
    -- generator's tier rule is raise-only (`_raise_tier`).
    WITH totals AS (
        SELECT m.member_id,
               COALESCE(SUM(l.points_earned - l.points_redeemed)::integer, 0) AS total
        FROM pos.loyalty_members m
        LEFT JOIN pos.loyalty_point_transactions l ON l.member_id = m.member_id
        WHERE member_ids IS NULL
           OR m.member_id = ANY(member_ids)
        GROUP BY m.member_id
    ), updated AS (
        UPDATE pos.loyalty_members m
        SET points_balance = totals.total,
            updated_at     = NOW()
        FROM totals
        WHERE m.member_id = totals.member_id
          AND m.points_balance <> totals.total
        RETURNING m.member_id
    )
    SELECT count(*)::integer INTO v_members FROM updated;

    rows_rechained      := v_rows;
    redemptions_reduced := v_reduced;
    members_rebalanced  := v_members;
    RETURN NEXT;
    RETURN;
END;
$rechain$;
