# The backfill window contract (t_6bd8199e)

Delete-by-date retention on the **verisim source DB** is data-lab's job
(`data-lab/airflow/dags/tools/apply_retention.py --target source`), but whether a
delete there is *permanent* is this generator's job. This document is the two
halves of that agreement, and where each is enforced.

## The one number

```
generator.backfill_window_days     # config.yaml; the retention contract's knob
VERISIM_BACKFILL_WINDOW_DAYS       # env override, wins over config.yaml
default: 30
```

It is **the oldest day the generator will ever write**, in days before today:
the floor is `today - backfill_window_days`. It is also the horizon a fresh
database is backfilled over, and the horizon promotion validity windows are
back-dated to — one number, three uses, deliberately.

Before this card the number existed and nothing enforced it: the boot gap scan
started at `min(transaction_dt)`, a window that *widened with whatever history
was on disk*, and `POST /{industry}/generator/start` accepted any
`backfill_start` at all. `run_backfill` treats a day with no POS rows as "write
the whole day", so a retention delete of day *D* was undone by the next restart
or the next explicit request. That is why source retention could not be turned
on.

## Where it is enforced

| writer | path | what was wrong | what it does now |
|---|---|---|---|
| boot gap scan | `main.auto_backfill_if_fresh` | scanned back to `min(transaction_dt)` | scans `max(floor, oldest_txn) → today`; never invents days before the data started, never reaches below the floor |
| any backfill | `main.run_backfill` | honoured any `backfill_start` | clamps `start`/`current` to the floor, writes the clamped range back to `control.generator_state`, skips a day that falls below a floor that moved mid-run (hot reload) |
| any backfill | `run_backfill` day loop | — | re-reads the floor per day, so shrinking the window stops the remaining days |
| the API | `POST /{industry}/generator/start` | accepted any range, and `force` cleared it first | clamps `backfill_start` to the published floor **before** `_clear_date_range`, so a forced range cannot delete a day the generator may not re-create |

A day below the floor is never written, so a delete below the floor is permanent.

## Where the ordering is published (machine-readable)

The generator upserts into the **source DB** on boot and whenever the values
change (the floor moves at midnight):

```sql
SELECT contract_key, contract_value, detail, updated_at
  FROM control.generator_contract;

 contract_key                       | contract_value
------------------------------------+------------------------------------------
 contract_version                   | 1
 backfill_window_days               | 30
 backfill_floor_date                | 2026-10-16
 min_source_retention_days          | 31
 source_delete_requires_rederive    | pos.rechain_loyalty_ledger(uuid[])
```

* `control.generator_contract` — `grocery/generator/schema.sql` (fresh volumes) and
  `grocery/standalone/migrations/004_generator_contract.sql` (existing data dirs,
  applied every boot as `postgres`).
* `GET /{industry}/generator/contract` serves the same rows over HTTP, so a caller
  that already speaks to this API needs no second credential. It is served by all
  three images, but **grocery is the only industry that publishes**: gas-station and
  support have no bounded backfill window (`support/generator/config.py` refuses the
  knob for exactly that reason, t_03d2f5c1), so they answer `published: false` with
  `publishes_contract: false` and a by-design note — a permanent answer, not a
  pending write (t_2a7996b5). `publishes_contract` is what separates "a container
  still seeding" from "this engine never publishes one". The re-derive key rides
  inside the route's `contract` map; the top-level fields are only the window's.
* Nothing inserts rows from SQL: the running generator owns them, so the table
  always describes the process actually writing the database, not the checkout.

**The ordering is `retention_days >= min_source_retention_days`, i.e. strictly
greater than the backfill window.** Window + 1, not window, because a retention
window is a cutoff *instant* (`now() - N days`) while the floor is a *date*
(midnight): equal windows delete the morning of the floor day — the one day the
generator still considers writable — which is the race that made retention unsafe.
Concretely, with a 30-day window and a 05:00 run, a 30-day retention deletes rows
before `today-30 05:00`, inside the day the generator may re-write; a 31-day
retention deletes everything before `today-31 05:00`, strictly below the floor.

## Who enforces the ordering

* **data-lab's retention tool** reads `min_source_retention_days` from the source
  DB and **refuses** `--apply --target source --allow-source-delete` when
  `--days` is smaller. An unreadable contract is also a refusal (fail closed):
  deleting from a source whose writer cannot be bounded is the failure mode this
  exists to prevent.
* **`grocery_retention`'s `report_source_window`** task runs the dry run nightly
  and now prints the contract next to the plan, so a slot whose windows drift
  apart is visible before anyone applies a delete.

## A delete that needs a re-derive (t_fc63e4f3)

`min_source_retention_days` answers "may a delete of day *D* be undone?" It does
**not** answer "is a delete harmless?". For one relation it is not:

`pos.loyalty_point_transactions` is **derived** data. `balance_after` (HARD-42)
is the member's running sum from zero in the ledger's one canonical order
`(COALESCE(t.transaction_dt, '-infinity'), pt_id)`, and
`pos.loyalty_members.points_balance` (HARD-43) is the end of that chain. Deleting
a member's **oldest** row is a legitimate *prefix*, so every survivor is wrong by
that row's net and they are all still pairwise-perfect — no step or chain-suffix
assertion can see it. Measured on dev/106, 2026-12-07: one 42-point row taken by
a `--target source` delete left HARD-42 = **76** offenders on one member and
HARD-43 = **1** member (4,940 vs a ledger total of 4,898). Nothing re-derived
them: the only re-derive is the generator's batch writer
(`settle_loyalty_ledger`), which touches only the members a batch wrote.

The answer is a published entry point, and the contract now names it:

```
source_delete_requires_rederive | pos.rechain_loyalty_ledger(uuid[])
```

### The entry point

```sql
SELECT * FROM pos.rechain_loyalty_ledger(ARRAY[<member ids>]::uuid[]);
--  rows_rechained | redemptions_reduced | members_rebalanced
```

| | |
|---|---|
| **name** | `pos.rechain_loyalty_ledger(member_ids uuid[])` |
| **arguments** | the members whose ledger rows the caller deleted. `NULL` = **every** member (whole-ledger repair); `'{}'` = no-op. |
| **scope** | exactly the named members' rows. Set-based — one window pass, no row-by-row loop — so a handful of members costs a handful of rows. |
| **writes** | `pos.loyalty_point_transactions.balance_after` and, where the chain cannot fund one, `points_redeemed` cut back to what it can (the same clamp the batch writer applies); then `pos.loyalty_members.points_balance` = the member's ledger total, `0` when no row remains, `updated_at` bumped only where it changed. |
| **does not write** | `tier` (raise-only rule; a delete can only lower a balance), and nothing outside the named members. |
| **idempotent** | yes — a second call writes nothing (both UPDATEs skip equal rows). Safe on a clean ledger. |
| **transaction** | a function, so it runs in the caller's transaction and cannot commit; call it right after the `DELETE`. |
| **privileges** | `SECURITY INVOKER`: the caller applies its own rights, no escalation. |

### How the pruning side uses it

Delete the ledger rows, then — in the same transaction — call the function for
the members the delete touched (a `DELETE … RETURNING member_id`, or the member
ids read before the delete), then assert HARD-40/42/43 are green. The hold this
card replaces (`SOURCE_HELD` in data-lab's `apply_retention.py`, data-lab
6e55c7d) exists only because this entry point did not.

### Where it is delivered

* `grocery/generator/schema.sql` — a fresh bootstrap, and the schema-prefix
  sandbox the tests apply.
* `grocery/standalone/migrations/009_loyalty_rechain.sql` — every boot of the
  shipped image, as `postgres`, so an existing volume (dev/106, test/107, a
  release stack) has it before the generator process starts.
* `models/pos.py` — `LOYALTY_RECHAIN_DDL` + `ensure_loyalty_rechain_function`,
  for a **dev-stack** bind mount that predates the card (`schema.sql` never
  reaches an existing dir) and `rechain_loyalty_ledger(conn, member_ids)`, the
  same call for Python callers.

Three copies of one body, one gate: `tests/test_loyalty_rechain.py` compares the
three texts and, on a real Postgres, reproduces the prefix delete, proves
HARD-40/42/43 go green and a second call writes nothing.

## Changing the window

* Shrinking it (`VERISIM_BACKFILL_WINDOW_DAYS=14`): the floor moves *forward*;
  retention's minimum moves with it on the next publish. No data is deleted by
  the generator — history older than the new floor simply stops being writable.
* Growing it (`= 45`): retention's minimum becomes 46. A retention window that is
  still 31 then refuses, which is correct — the generator could re-create days 32
  to 45 that the delete took. Bump both, in that order.
* The published rows are the truth for "what is it running with": a hot-reloaded
  `config.yaml` and an env override both reach the table within one tick.

## Tests

* `grocery/generator/tests/test_backfill_contract.py` — the arithmetic
  (`window + 1`), the config/env plumbing (both key spellings), the boot scan not
  reaching below the floor and not stretching a young database, and a live
  publish/read round trip.
* `grocery/api/tests/test_backfill_window_contract.py` — the route, and that
  `POST /generator/start` clamps a 2020 `backfill_start` to the floor.
* data-lab's `airflow/dags/tests/test_source_window_contract.py` — the refusal
  logic on the deleting side, and that it runs before any delete.
