-- 004_generator_contract.sql — the retention contract table (t_6bd8199e)
--
-- WHAT THIS IS
-- ------------
-- `control.generator_contract` is the machine-readable half of the source-DB
-- retention contract: the running generator upserts `backfill_window_days`
-- (the oldest day a backfill will create), `backfill_floor_date` (today -
-- window, recomputed daily) and `min_source_retention_days` (window + 1) into
-- it, and data-lab's `airflow/dags/tools/apply_retention.py --target source`
-- refuses `--apply` when the requested window is below
-- `min_source_retention_days`. Nothing is inserted here — the generator owns
-- the values, so this table never claims a bound the process is not enforcing.
--
-- WHY A MIGRATION AND NOT ONLY schema.sql
-- --------------------------------------
-- `schema.sql` is applied by `entrypoint.sh` ONLY on a first run ($PG_DATA/
-- PG_VERSION absent). Every existing data dir — CT106 and CT107 both — would
-- otherwise have no such table, the generator's own `CREATE TABLE IF NOT
-- EXISTS` would be the only path (it needs the control schema's CREATE
-- privilege, which the boot grants, so it does work), and data-lab's guard
-- would fail closed on every source retention run for a reason that looks like
-- a missing feature rather than a missing file. This file is the same DDL as
-- `schema.sql`, applied on EVERY boot as `postgres` with ON_ERROR_STOP=1:
-- idempotent, and the honest signal if the schema cannot carry the contract.
--
-- The grants the app role needs are not here: `entrypoint.sh` re-runs
-- `GRANT ALL ... IN SCHEMA control` (and the default privileges for future
-- tables) after every migration block, which is what makes this table writable
-- by the generator on a data dir whose control schema is owned by `postgres`.

CREATE TABLE IF NOT EXISTS control.generator_contract (
    contract_key   TEXT        PRIMARY KEY,
    contract_value TEXT        NOT NULL,
    detail         TEXT,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
