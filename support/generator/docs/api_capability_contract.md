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
| the committed route table matches the build product | `tools/gen_api_docs.py --check` from `gas-station/generator/tests/test_build_checks.py`; regenerate with `python3 tools/gen_api_docs.py --industry support` |
| every support route answers **200, not 500**, on a real data dir | `support/api/tests/test_endpoints.py` (`test_support_route_answers`, `test_shared_route_answers_on_a_support_data_dir`) |
| the ledger is read with **support's own** `control.generation_stats` columns | `test_generator_control_routes_read_supports_own_ledger` |
| the paginated routes page without losing or duplicating a row | `test_tickets_pagination_loses_no_rows`, `test_voice_calls_pagination_loses_no_rows` |
| a scenario lever must run or refuse (`PATCH …/generator/config {"active_scenario": …}` → 400 naming `POST …/generator/scenarios`) | `test_patch_active_scenario_is_refused_and_names_the_scenario_route`, plus the volume/tick lever cases beside it |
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

## Adding a route

1. add it to `base/api/main.py` (support's own section, or a shared `/{industry}/…`
   route if it is genuinely shared — and then guard any column another industry's
   `schema.sql` lacks with `_has_column(industry, …)`, t_04e1e8be);
2. regenerate `support/generator/docs/api_routes.md` (`--industry support`);
3. add a live assertion to `support/api/tests/test_endpoints.py` — a route with no
   case there is a route whose 500 nobody sees;
4. if the table is new, that is a schema change: the data-lab ticket comes in the
   same breath.
