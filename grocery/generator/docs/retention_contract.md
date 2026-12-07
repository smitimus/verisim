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

 contract_key              | contract_value
---------------------------+---------------
 contract_version          | 1
 backfill_window_days      | 30
 backfill_floor_date       | 2026-10-16
 min_source_retention_days | 31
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
  still seeding" from "this engine never publishes one".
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
