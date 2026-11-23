-- 007_stockout_line_grain.sql — a stockout names BOTH its basket and its line
-- (t_09e8b318)
--
-- (Numbered 007: 001/002/003/005/006 are taken and `004_generator_contract.sql`
-- of t_6bd8199e never landed. `entrypoint.sh` applies every file in name order,
-- so the numbers only have to be unique — a gap is harmless.)
--
-- WHAT THIS FIXES
-- ---------------
-- `inv.stockout_events` carried ONE parent column per channel, set at BASKET
-- grain, while `fulfilled_quantity` — the quantity that decides whether a line
-- survives — is at LINE grain. One row therefore answered two different
-- questions, and the combination two data-lab dbt tests assert could not occur
-- in the source at all. Measured on CT107 before the change: of 84,665
-- parented POS stockouts, 83,280 were `fulfilled_quantity = 0` while their
-- basket held 1-14 other lines; online, 22,233 of 22,844 parented rows had the
-- same shape. Every one of those parents exists. They are shoppers who bought
-- everything except one out-of-stock product, not orphans.
--
-- Three shapes are TRUE at once and the table has to be able to say which one a
-- row is:
--
--   basket parent + line parent  -> the LINE was rung up short (partial line)
--   basket parent only           -> the shopper bought the rest (partial basket)
--   neither                      -> nothing was rung up (true walk-away)
--
-- WHY A MIGRATION AND NOT ONLY schema.sql
-- ---------------------------------------
-- `entrypoint.sh` applies `schema.sql` ONLY when `$PG_DATA/PG_VERSION` is
-- absent, and `bootstrap_database` is gated on `control.generator_state`. So a
-- `schema.sql` change reaches a fresh data dir and no existing one — a slot
-- re-pinned onto a fixed image would keep its old columns until a wipe and a
-- reseed. `schema_reconcile` is not the path either: on the standalone image it
-- is refused for most relations, because `entrypoint.sh` created them as
-- `postgres` while the generator connects as `$POSTGRES_USER` (t_b17da778).
--
-- This file is that path. It runs on EVERY boot, as `postgres` (the owner), with
-- `ON_ERROR_STOP=1`, on a volume this image just bootstrapped as well as on a
-- two-month-old one.
--
-- IDEMPOTENT, AND IT HAS TO BE
-- ----------------------------
-- On a fresh bootstrap `schema.sql` has already declared all four objects, so
-- every statement below is a no-op: `ADD COLUMN IF NOT EXISTS` skips the column
-- (and, with it, the inline REFERENCES, so no duplicate FK is created) and each
-- `ADD CONSTRAINT` is guarded on `pg_constraint`. The constraints are added
-- VALIDATED, not `NOT VALID`: the two new columns are NULL on every pre-card
-- row, every CHECK here is satisfied by NULL, so there is nothing to repair
-- first and nothing is left unchecked retrospectively. That is the difference
-- between this file and 001, which had to repair rows before it could tighten.
--
-- NO BACKFILL. The new columns are nullable with no default, and NULL is the
-- honest value for a row written before the generator minted line ids: those
-- rows are partial baskets, which is exactly how the data-lab staging model
-- reads a NULL line parent.
--
-- The generator writes both columns from `models/inventory.flush_sales`;
-- `pos.py` / `online.py` mint the `item_id` BEFORE the resolve step, because
-- `(transaction_id, product_id)` is not a key — `choose_products` draws with
-- replacement, so a basket routinely holds the same product twice.
--
-- `test_stockout_line_grain.py` pins this file against a table in the shape
-- every pre-card data dir has (no line columns, no constraints) and asserts a
-- second run is a no-op.

ALTER TABLE inv.stockout_events
    ADD COLUMN IF NOT EXISTS pos_transaction_item_id UUID
        REFERENCES pos.transaction_items(item_id);

ALTER TABLE inv.stockout_events
    ADD COLUMN IF NOT EXISTS online_order_item_id UUID
        REFERENCES online.order_items(item_id);

-- Both line parents set is two different sales' lines on one loss: impossible.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                    WHERE conname = 'stockout_single_line_parent'
                      AND conrelid = 'inv.stockout_events'::regclass) THEN
        ALTER TABLE inv.stockout_events
            ADD CONSTRAINT stockout_single_line_parent CHECK (
                NOT (pos_transaction_item_id IS NOT NULL
                     AND online_order_item_id IS NOT NULL)
            );
    END IF;
END
$$;

-- A line parent with no basket parent would name a rung-up line whose sale the
-- row does not identify. One constraint per channel: the columns are not
-- interchangeable, and online is the larger population of the two.
--
-- These cannot say the line belongs to THAT basket — a CHECK cannot join — so
-- `check_cross_schema_integrity`'s HARD-25b (POS) and HARD-26b (online) verify
-- the cross-table half.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                    WHERE conname = 'stockout_line_parent_matches_basket'
                      AND conrelid = 'inv.stockout_events'::regclass) THEN
        ALTER TABLE inv.stockout_events
            ADD CONSTRAINT stockout_line_parent_matches_basket CHECK (
                pos_transaction_item_id IS NULL
                OR pos_transaction_id IS NOT NULL
            );
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                    WHERE conname = 'stockout_online_line_parent_matches_basket'
                      AND conrelid = 'inv.stockout_events'::regclass) THEN
        ALTER TABLE inv.stockout_events
            ADD CONSTRAINT stockout_online_line_parent_matches_basket CHECK (
                online_order_item_id IS NULL
                OR online_order_id IS NOT NULL
            );
    END IF;
END
$$;

-- The line-grain join a consumer makes to find "what did this exact rung-up
-- line lose". Partial: a partial basket's line parent is NULL (the majority of
-- rows), so a full index would be mostly dead weight.
CREATE INDEX IF NOT EXISTS idx_stockout_pos_item
    ON inv.stockout_events (pos_transaction_item_id)
 WHERE pos_transaction_item_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_stockout_online_item
    ON inv.stockout_events (online_order_item_id)
 WHERE online_order_item_id IS NOT NULL;
