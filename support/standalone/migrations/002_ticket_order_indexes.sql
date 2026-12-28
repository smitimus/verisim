-- =============================================================================
-- 002_ticket_order_indexes.sql — serve the ORDER BY of /support/ticket-comments
--                                and /support/ticket-actions (t_1002fa38)
-- =============================================================================
--
-- WHY
-- ---
-- Both routes page a ~2.9M-row table by OFFSET, newest first:
--
--   /support/ticket-comments  ... ORDER BY created_dt DESC, comment_id DESC
--   /support/ticket-actions   ... ORDER BY created_dt DESC, action_id  DESC
--
-- No index led with `created_dt` + the tiebreaker id, so every page planned as
-- `Limit -> Gather Merge -> Sort -> Parallel Seq Scan` over the whole table and
-- spilled its sort to disk (`pg_stat_database(support).temp_bytes` had reached
-- 2,061,615,431,680 B, ~1,879 GiB; `pg_stat_user_tables` showed ~19.4B and
-- ~14.7B seq_tup_read on the two tables and 0 idx_scan on ticket_comments).
-- The nightly data-lab `support_ingest_api` walk of the two routes, which
-- retried from offset 0 after the 60-min timeout, turned that into a ~2 h IO
-- storm on CT107 / pve2 (t_04e20c16).
--
-- These two indexes match the sort exactly, so the page becomes an index scan
-- with no Sort node and no temp spill. The routes keep their limit/offset
-- contract (option A; keyset paging is the data-lab follow-up t_cbf61112).
--
-- `schema.sql` reaches only a first run (`entrypoint.sh` gates it on
-- `$PG_DATA/PG_VERSION`; `bootstrap_database` gates it on
-- `control.generator_state`), so an already-initialised data dir — every slot
-- on the old schema — needs this file to get the indexes. The standalone image
-- copies `migrations/` to `/app/migrations/` and the entrypoint applies every
-- `*.sql` there on every boot with `ON_ERROR_STOP=1`.
--
-- IDEMPOTENT: it runs on EVERY boot of EVERY volume, including one this image
-- just bootstrapped (where `schema.sql` already created both indexes).
-- `CREATE INDEX IF NOT EXISTS` is a no-op there. It is not CONCURRENTLY: the
-- entrypoint applies migrations before supervisord starts, so there are no
-- writers to block, and a plain build is cheapest on a cold data dir.
-- =============================================================================

CREATE INDEX IF NOT EXISTS idx_tcom_created
    ON support.ticket_comments (created_dt DESC, comment_id DESC);

CREATE INDEX IF NOT EXISTS idx_tact_created
    ON support.ticket_actions (created_dt DESC, action_id DESC);
