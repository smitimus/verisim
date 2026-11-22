-- =============================================================================
-- 001_change_clocks.sql — give survey.surveys and training.assignments the
--                          STATE clock their updates never recorded
-- (t_d2f7dae5)
-- =============================================================================
--
-- WHY
-- ---
-- `GET /support/surveys` and `GET /support/training/assignments` now expose
-- `updated_after`/`updated_before` so a consumer can load a DELTA instead of
-- re-reading 190k rows. Both tables are written once and then mutated IN PLACE,
-- and neither recorded when that happened:
--
--   * survey.surveys      — inserted unanswered, then answered by one UPDATE that
--                           sets responded_dt / nps_score / csat_score /
--                           is_complete (models/survey.py).
--   * training.assignments — inserted 'assigned', then driven up the status
--                           ladder (in_progress → completed | overdue), where
--                           'overdue' carries no business timestamp at all
--                           (models/training.py).
--
-- `created_at` alone is therefore not a delta for either table: an incremental
-- reader would load every survey as unanswered and never see a score, and would
-- never see a completed or overdue assignment. `online.orders` carries
-- `updated_at` for exactly this reason (t_51bbc12e); these two tables did not.
--
-- This file is how an EXISTING data dir gets the column. `schema.sql` reaches
-- only a first run (`entrypoint.sh` gates it on `$PG_DATA/PG_VERSION`, and
-- `bootstrap_database` gates it on `control.generator_state`), so without this a
-- data dir that predates the column would answer HTTP 500 on both routes'
-- new parameters while a fresh one worked.
--
-- IDEMPOTENT: it runs on EVERY boot of EVERY volume, including one this image
-- just bootstrapped, where `schema.sql` already created the column. `ADD COLUMN
-- IF NOT EXISTS` is a no-op there.
--
-- The default is volatile (`NOW()`), so on a data dir that predates the column
-- every existing row is stamped with the instant of the upgrade. That is the
-- conservative direction: an incremental reader's first window re-reads every
-- row once instead of silently skipping one, and from then on the column means
-- "the moment this row last changed". Rows inserted after the upgrade get
-- `NOW()` at insert exactly as `schema.sql` declares.
-- =============================================================================

ALTER TABLE survey.surveys
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

ALTER TABLE training.assignments
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
