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
-- sort. The single-column idx_ticket_created / idx_call_offered /
-- idx_chat_started are kept: they still serve bare range predicates on the
-- date column, and this change is additive only. The routes keep their
-- limit/offset contract unchanged (option A; keyset paging stays the data-lab
-- follow-up).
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
-- just bootstrapped (where `schema.sql` already created all five indexes).
-- `CREATE INDEX IF NOT EXISTS` is a no-op there. It is not CONCURRENTLY: the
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
