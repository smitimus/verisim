# Support's API capability contract

What the support image's HTTP surface promises, where that promise is enforced, and
the parts of the served surface this product **cannot** honour. Written after
t_72ed75f4, which found that support had no live API test and no CI job at all: its
routes could 500 on a real data dir and reach `main` green.

`AGENTS.md` is gated for kanban workers and is the operator's file — the invariants
this card establishes live here instead.

## Where each part of the contract is enforced

| Claim | Enforced by |
|---|---|
| the image serves exactly support's routes (strip script did not over/under-delete) | `tools/check_strip_scripts.py` (static, runs the script) **and** `support/api/tests/test_endpoints.py::test_docs_is_customer_support_only` (live `/openapi.json`) |
| `GET /health` answers in the shape the Streamlit UI reads — `{"status", "details": {<industry>: "healthy" \| "unhealthy: …"}}`, the same `details` map data-lab's readiness sensor reads | `support/generator/tests/test_ui_health_contract.py`: parses both `base/api/main.py::health()` and `base/ui/app.py::get_available_industries` with `ast`, then (where fastapi + streamlit are installed) executes `health()` and drives `base/ui/app.py` through `streamlit.testing.v1.AppTest` — either side drifting fails the suite (t_5797360b) |
| the committed route table matches the build product | `tools/gen_api_docs.py --check` from `gas-station/generator/tests/test_build_checks.py`; regenerate with `python3 tools/gen_api_docs.py --industry support` |
| every support route answers **200, not 500**, on a real data dir | `support/api/tests/test_endpoints.py` (`test_support_route_answers`, `test_shared_route_answers_on_a_support_data_dir`) |
| the ledger is read with **support's own** `control.generation_stats` columns | `test_generator_control_routes_read_supports_own_ledger` |
| `GET /support/generator/contract` answers "not published, **by design**" — support has no bounded backfill window, so no contract write is pending | `support/generator/tests/test_contract_route_scoping.py` (source, DB-free: also derives the publisher set from the engines) **and** `test_contract_route_reports_not_published_by_design` (live) |
| the paginated routes page without losing or duplicating a row | `test_tickets_pagination_loses_no_rows`, `test_voice_calls_pagination_loses_no_rows` |
| a scenario lever must run or refuse (`PATCH …/generator/config {"active_scenario": …}` → 400 naming `POST …/generator/scenarios`) | `test_patch_active_scenario_is_refused_and_names_the_scenario_route`, plus the volume/tick lever cases beside it |
| the six interaction routes window an **insert clock** and project it | `test_every_interaction_route_takes_an_insert_clock` (live) and `test_the_six_interaction_routes_take_an_insert_clock` (source, `ast`) |
| the three mutated-in-place routes window a **state clock** | `test_the_mutated_in_place_routes_take_a_state_clock`, `test_the_mutated_in_place_routes_take_a_state_clock` (source) |
| `/support/surveys` keeps its respondent default and can lift it | `test_surveys_default_is_still_the_respondents`, `test_surveys_can_lift_the_is_complete_filter` |
| the scorecard states its own denominator | `test_the_scorecard_states_its_own_denominator` |
| an existing data dir gets a **new column** | `support/standalone/migrations/*.sql`, applied on every boot by `entrypoint.sh`; `test_migration_exists_and_is_idempotent`, `test_entrypoint_applies_migrations_on_every_boot`, `test_dockerfile_ships_the_migrations` |
| the image builds, boots, backfills and serves | `.github/workflows/verisim-support.yml` — build, smoke, wait for backfill, run the suite blocking |

Run the suite locally against any support container:

```bash
VERISIM_SUPPORT_API_BASE_URL=http://127.0.0.1:8012 python -m pytest support/api/tests/ -v
```

Without a reachable API it **skips**; CI must never let that happen, which is why
the workflow's smoke step resolves the container's address into that variable and
every later step reads it (on the act runner the job is itself a container, so a
`-p` publish is unreachable — `.github/CI-RUNNER.md`).

## The routes the support image serves but cannot back

`support/standalone/strip_support.py` deletes the grocery and gas-station **sections**,
but the shared `/{industry}/...` routes are templates and survive — including
`/{industry}/pos/...` and `/{industry}/inventory/...`. Support's `schema.sql` creates
`hr`, `support`, `voice`, `chat`, `survey`, `training` and `control`, and **no `pos` or
`inv` schema at all**, so those shared routes answer `500` (`relation … does not exist`)
on every support data dir.

That is a pre-existing property of the shared surface, not something the contract suite
asserts as correct: `SUPPORT_ROUTES` in `support/api/tests/conftest.py` deliberately
omits them, and the docstring there says why. If support ever grows those schemas,
add them to the inventory in the same commit that creates the tables — the suite's
whole point is that the route list is the real one.

The shared routes support **does** back (`/{industry}/status`, `/{industry}/hr/*`,
`/{industry}/stats/*`) are asserted, because `/{industry}/stats/*` and the status route
branch per industry and a copy-pasted projection is exactly the t_04e1e8be defect.

## Two shapes that are support's, not grocery's

* `control.generation_stats` has `tickets_generated`, `calls_generated`,
  `chat_sessions_generated`, `surveys_generated`, `scenario_tag`, `simulation_dt`,
  `wall_clock_ms`. Grocery's `pos_transactions_generated` / `timeclock_events_generated`
  / `orders_generated` do not exist here — a projection that names them is a
  parse-time `42703`, i.e. HTTP 500 on `/{industry}/stats/generation` and `/status`.
* `control.generator_state.active_scenario` is a **report** on support, not a lever:
  `run_tick` derives the tag from `control.active_scenarios` + `control.scenario_schedules`
  and then UPDATEs the column with the merged tag. So `PATCH /{industry}/generator/config`
  refuses `active_scenario` with a 400 that names `POST /{industry}/generator/scenarios`
  (`STATE_COLUMN_SCENARIO_INDUSTRIES` in `base/api/main.py`, t_5f448f49), while
  `volume_multiplier` and `tick_interval_seconds` remain live.
* `GET /{industry}/generator/contract` is a shared route support serves but cannot
  populate: it reports the **source-DB retention contract** grocery's generator
  publishes into `control.generator_contract`, and this engine has no bounded
  backfill window to state (its `config.py` refuses the knob). The answer is
  `published: false` with `publishes_contract: false` and a note that says
  *by design … no write is pending* — a permanent answer, not a container still
  seeding (t_2a7996b5). Only grocery belongs in the API's
  `CONTRACT_PUBLISHING_INDUSTRIES`; adding support to it without a publisher and a
  clamp would make the route describe an engine that does not exist.

## The clocks, and the subsets the routes serve (t_d2f7dae5)

A consumer that wants a **delta** instead of a full reload needs two clocks per
table, and until t_d2f7dae5 support's routes published neither.

* **Insert clock — `created_at`.** Business time on every support table is
  backdated by the generator: a backfill writes a whole day's interactions at one
  instant, and a gap-fill writes days older than the ones already stored. So a
  `MAX(<business column>)` watermark can never reach the rows a later batch writes
  below it (measured on the CT106 source: 100% of chat sessions and messages, 100%
  of surveys and 47.1% of calls sat below their table's newest business
  timestamp). `created_at` is `DEFAULT NOW()`, written by the same statement as
  the row, so `created_after=<MAX(created_at) of the last load>` is a complete
  delta. The six interaction routes take `created_after`/`created_before` **and
  project `created_at`** — a window a consumer cannot read the watermark from is
  not usable.
* **State clock — `updated_at`.** A ticket is resolved and closed, a survey is
  answered and an assignment is completed **in place**. An insert-clock window
  returns the row as it stands NOW, so a state change that happens after the load
  never arrives: every survey would be loaded unanswered and no assignment would
  ever be seen completed or overdue. `support.tickets` and `hr.employees` already
  carried `updated_at`; `survey.surveys` and `training.assignments` did not, so
  they gained it — as a **schema change**, which reaches an existing data dir only
  through `support/standalone/migrations/`. Every writer that changes state bumps
  it in the same statement.

Both clocks appear on `/support/tickets`, `/support/surveys` and
`/support/training/assignments`; the append-only tables (calls, sessions,
messages) need only the insert clock, and their writers insert each row once and
never touch it again.

`/support/surveys` also serves a **declared subset by default**: `is_complete`
defaults to `true`, the sNPS respondent population, and `is_complete=false` is the
surveys sent and never answered — the denominator of a response rate. An sNPS over
respondents alone is biased up exactly when service is worst, because non-response
correlates with a bad experience, so `/support/surveys/scorecard` now reports
`surveys_sent`, `responses` and `response_rate_pct` beside `snps`.

`/{industry}/hr/employees` projects support's `skill_groups` and `aht_factor`, and
**omits the keys** on an industry whose schema lacks them (`_has_column`,
t_04e1e8be). `/support/training/courses` projects `is_active`, so a retired course
is selectable (`is_active=false`) instead of invisible. No generator path writes
`is_active = FALSE` today, so the retired side is empty — the flag is visible, the
population is not yet varied.

## Adding a route

1. add it to `base/api/main.py` (support's own section, or a shared `/{industry}/…`
   route if it is genuinely shared — and then guard any column another industry's
   `schema.sql` lacks with `_has_column(industry, …)`, t_04e1e8be);
2. regenerate `support/generator/docs/api_routes.md` (`--industry support`);
3. add a live assertion to `support/api/tests/test_endpoints.py` — a route with no
   case there is a route whose 500 nobody sees;
4. if the table is new, that is a schema change: the data-lab ticket comes in the
   same breath.
5. if the change is a **column** on an existing table, it also needs
   `support/standalone/migrations/NNN_*.sql` — `schema.sql` reaches a first run
   only, so without a migration file every running data dir keeps the old shape
   while the route that reads the new column answers 500. Idempotent, applied as
   `postgres`, `ON_ERROR_STOP=1`, and paired with the data-lab ticket as well.
