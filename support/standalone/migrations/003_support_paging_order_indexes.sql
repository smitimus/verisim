-- =============================================================================
-- 003_support_paging_order_indexes.sql — serve the ORDER BY of the remaining
--                                         five OFFSET-paged /support routes
--                                         (t_33de9c51; follows t_1002fa38 / 002)
-- =============================================================================
--
-- WHY
-- ---
-- t_1002fa38 (002_ticket_order_indexes.sql) gave the two largest paged support
-- routes an index matching their newest-first sort. The same defect shape
-- remains on the other five OFFSET-paged /support routes; every one of them
-- pages with `ORDER BY <dt> DESC, <id> DESC LIMIT %s OFFSET %s` and no index
-- keyed in that order:
--
--   /support/surveys               ORDER BY sent_dt DESC, survey_id DESC
--       -> had NO index leading with sent_dt at all (idx_srv_channel leads with
--          channel). Measured on the test/107 support DB (2026-12-27):
--          29,202 seq_scans / 1,556,823,101 seq_tup_read over 59,283 rows, and
--          EXPLAIN at OFFSET 50000 was
--          `Limit -> Sort (sent_dt DESC, survey_id DESC) -> Seq Scan on surveys`.
--   /support/training/assignments  ORDER BY assigned_dt DESC, assignment_id DESC
--       -> no index leading with assigned_dt (idx_trn_due leads with due_dt).
--          EXPLAIN at OFFSET 1000: `Limit -> Sort -> Seq Scan on assignments`.
--   /support/tickets               ORDER BY created_dt DESC, ticket_id DESC
--       -> only idx_ticket_created (created_dt), no ticket_id tiebreaker.
--   /support/voice/calls           ORDER BY offered_dt DESC, call_id DESC
--       -> only idx_call_offered (offered_dt), no call_id tiebreaker.
--   /support/chat/sessions         ORDER BY started_dt DESC, session_id DESC
--       -> only idx_chat_started (started_dt), no session_id tiebreaker.
--
-- Each index below carries the ORDER BY key exactly, so the page becomes an
-- index scan with no Sort node (and no temp spill) instead of a full scan plus
-- sort. The three single-column indexes idx_ticket_created (created_dt),
-- idx_call_offered (offered_dt) and idx_chat_started (started_dt) are DROPPED:
-- each is a strict prefix of its new composite index, so the composite serves
-- every predicate the single-column one did (a bare date range still plans as
-- an index-only scan on the composite — measured: `COUNT(*) FROM support.tickets
-- WHERE created_dt >= ...` -> `Index Only Scan using idx_ticket_created_id`),
-- and keeping them let the planner pick `Index Scan Backward on
-- idx_ticket_created + Incremental Sort` for /support/tickets instead of the
-- composite index (measured on test/107: OFFSET 0/2000/8000/12000 all chose
-- Incremental Sort until the old index was gone). The other existing indexes
-- (idx_srv_channel, idx_ticket_status, ...) are untouched.
-- The routes keep their limit/offset contract unchanged (option A; keyset
-- paging stays the data-lab follow-up).
--
-- `schema.sql` reaches only a first run (`entrypoint.sh` gates it on
-- `$PG_DATA/PG_VERSION`; `bootstrap_database` gates it on
-- `control.generator_state`), so an already-initialised data dir — every slot
-- on the old schema — needs this file to get the indexes. The standalone image
-- copies `migrations/` to `/app/migrations/` and the entrypoint applies every
-- `*.sql` there on every boot, in name order, as `postgres`, with
-- `ON_ERROR_STOP=1`.
--
-- IDEMPOTENT: it runs on EVERY boot of EVERY volume, including one this image
-- just bootstrapped (where `schema.sql` already created all five indexes and
-- never created the three dropped ones). `CREATE INDEX IF NOT EXISTS` and
-- `DROP INDEX IF EXISTS` are no-ops there. It is not CONCURRENTLY: the
-- entrypoint applies migrations before supervisord starts, so there are no
-- writers to block, and a plain build is cheapest on a cold data dir.
-- =============================================================================

CREATE INDEX IF NOT EXISTS idx_srv_sent
    ON survey.surveys (sent_dt DESC, survey_id DESC);

CREATE INDEX IF NOT EXISTS idx_trn_assigned
    ON training.assignments (assigned_dt DESC, assignment_id DESC);

CREATE INDEX IF NOT EXISTS idx_ticket_created_id
    ON support.tickets (created_dt DESC, ticket_id DESC);

CREATE INDEX IF NOT EXISTS idx_call_offered_id
    ON voice.calls (offered_dt DESC, call_id DESC);

CREATE INDEX IF NOT EXISTS idx_chat_started_id
    ON chat.sessions (started_dt DESC, session_id DESC);

-- Superseded single-column indexes (strict prefixes of the composites above).
DROP INDEX IF EXISTS support.idx_ticket_created;
DROP INDEX IF EXISTS voice.idx_call_offered;
DROP INDEX IF EXISTS chat.idx_chat_started;
