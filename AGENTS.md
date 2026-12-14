# AGENTS.md — Verisim Generator

Multi-industry mock data generation platform. Primary product: `smiti/verisim-grocery` on Docker Hub.

## Directory Layout

| Directory | Purpose |
|-----------|---------|
| `base/` | Shared platform source: the API every image is built from, plus the legacy shared stack |
| `grocery/` | Grocery generator — **primary product** |
| `gas-station/` | Gas station generator — self-contained, **active** (t_a6ecb731) |
| `support/` | Customer-support generator — self-contained |
| `*/standalone/` | All-in-one Docker build (postgres + api + ui + generator via supervisord) |
| `*/generator/` | Data generation logic + models |
| `*/api/` | Per-industry Dockerfile that builds the stripped-down API |
| `tools/` | Build/consistency checkers, run as part of the test suites |

## switch.sh — Dev Mode Management

From the repo root:

```bash
./switch.sh dev      # Multi-container from source (postgres + api + ui + generator)
./switch.sh test     # Build standalone → verisim-grocery:local
./switch.sh release  # Pull Docker Hub image (what the Docker Hub deploy stack runs)
./switch.sh status   # Show current mode
```

- Dev stack runs on same ports as prod (5499/8010/8501) — bring down the deploy stack first
- After code changes in dev: `docker compose -f grocery/compose.yaml build <service> && docker compose -f grocery/compose.yaml up -d <service>`
- Config changes (`grocery/config.yaml`) take effect next tick — no rebuild needed

## Docker Hub Releases

From the repo root:

```bash
bash build-and-push.sh grocery            # builds smiti/verisim-grocery:latest
bash build-and-push.sh grocery 1.1.0      # tags 1.1.0 + latest
bash build-and-push.sh gas-station        # builds smiti/verisim-gas-station:latest
```

- Platform: `linux/amd64`
- Build context is the repo root (needs access to both `base/` and industry source)

### The published tag is the VERSION file, not the commit SHA

**Every publish tags the image with a version number that we track.** The source of
truth is the `VERSION` file at the repo root; `pyproject.toml`'s `version` must match
it, and a mismatch fails the publish rather than picking a winner.

A publish pushes three (or four) tags:

| tag | when | purpose |
|---|---|---|
| `latest` | always | moving pointer — what `switch.sh release` pulls |
| `<VERSION>` e.g. `1.3.4` | always | **the tracked version** — the readable tag |
| `<full commit sha>` | always | traceability back to the commit |
| `v<VERSION>` e.g. `v1.3.4` | v* tag push only | the release event, historic shape |

The convention lives in **one** script, `.github/scripts/compute-push-tags.sh`, which
both workflows call. Do not compute tags inline in a workflow — that duplication is
exactly how the two workflows drifted and how the SHA tag survived.

`compute-push-tags.sh` **refuses to publish** (exit 1, naming the file in an
`::error::` annotation) rather than falling back to a SHA when:

- there is no `VERSION` file, or it is not `MAJOR.MINOR.PATCH`;
- `VERSION` and `pyproject.toml` disagree;
- the push is a `v*` tag that disagrees with `VERSION` — shipping it would put a
  version in the registry that the repo does not claim;
- the ref is neither `refs/heads/main` nor `refs/tags/v*`.

**To cut a release:** bump `VERSION` *and* `pyproject.toml` in one commit (the gate
fails otherwise). A release-shaped main push **holds on Gitea** with one notice and
publishes from the public GitHub mirror, which holds the Docker Hub credential; set
the `PUBLISH_HERE` repository variable to `true` on a host that should publish
itself (`.github/CI-RUNNER.md` section 4). If you also want a git tag,
`git tag -a v<VERSION>` must match `VERSION` or the tag push fails.

**This gate is real** (t_4b05829c, which found 18 of 28 tags on
`smiti/verisim-grocery` were bare 40-char SHAs and the last versioned release was
v1.3.3 on 2026-09-21):

- `tools/check_publish_tags.py` runs from `gas-station/generator/tests/test_build_checks.py`,
  asserts `VERSION` ↔ `pyproject.toml` agree, asserts **both** workflows route through
  the shared script and inline no `tags=` from `GITHUB_SHA`/`GITHUB_REF_NAME`, and
  *executes* the script for a main push and a `v*` push to assert every emitted tag is
  a version or the commit sha;
- `.github/scripts/publish-tag-tests.sh` is the convention's own harness (19 cases),
  run as part of that checker;
- `test_publish_tag_gate_has_teeth` plants the old `:${GITHUB_SHA}` computation in a
  repo copy and **requires the gate to fail** — a gate nobody has watched fail is a
  gate that does not work.

Never reintroduce a `:${GITHUB_SHA}`-only publish, and never make a missing VERSION
degrade quietly to the SHA: an unreadable tag is what this section exists to prevent.

### Build Troubleshooting

| Symptom | Likely Cause | Fix |
|---------|-------------|-----|
| `build-and-push.sh` fails on `docker buildx` | Buildx not configured | Run `docker buildx create --use` first |
| Image builds but generator crashes on startup | Route stripping removed wrong routes | Check `standalone/strip_*.py` logic |
| `docker compose` pulls old image instead of local | `switch.sh release` mode active | Run `switch.sh dev` or `switch.sh test` |
| Standalone image ~2GB | Multi-stage build not using slim base | Check Dockerfile for unnecessary deps in final stage |
| Generator won't connect to postgres | DB not ready yet | Container waits up to 30 retries (5s apart) — check logs |
| Container crash-loops after image upgrade (`postgres exited 1`, `api exited 3`) | Postgres data dir is an older major version than the new image | The standalone image is now **PostgreSQL 18**; a PG16-era data dir will not start. See "Postgres data dir upgrades" below. |

## Postgres data dir upgrades (PG16 → PG18)

The standalone image was rebuilt on **PostgreSQL 18** (2026-08). A data dir created by an older image (`PG_VERSION` = 16) **cannot** be reused — postgres exits 1 and the container crash-loops. The data dir is 100% generator-produced mock data, so the supported path is:

```bash
# 1. Back up the old data dir (reversible)
mv /opt/data-lab/_conf/verisim-grocery /opt/data-lab/_conf/verisim-grocery.pg16.bak

# 2. Start fresh — entrypoint initdb's PG18, applies schema.sql, generator
#    seeds + auto-backfills the last 30 days, then switches to realtime.
cd /opt/data-lab && CONF=$PWD/_conf TZ=America/New_York IP=192.168.1.7 \
  docker compose -f verisim-grocery/compose.yaml up -d
```

**This runbook is only for a PG_VERSION mismatch.** Postgres 16 will not start under an 18
binary, so there is no API to call — the API cannot connect in the first place. If the data dir
is fine and you simply want fresh mock data, use `POST /{industry}/generator/reset` or
`scripts/refresh_database.py` instead (see the API section): no data-dir `mv`, no container
rebuild, and it works over HTTP so a pipeline can call it.

After this, ALWAYS re-run the data-lab ingest + dbt (they hold the old raw copy): trigger `grocery_ingest_api` via the Airflow API, then `grocery_dbt` — or just let the scheduled `grocery_complete_pipeline` run.

If the old data must be preserved (it's mock data — usually not), pull a PG16-era image tag (`smiti/verisim-grocery:1.2.2`, 2026-07-03) and dump/restore — pg_upgrade is not set up for the standalone layout.

## Schema changes reach an EXISTING data dir through `/app/migrations`

`schema.sql` is applied by `entrypoint.sh` **only on a first run** (the block is
gated on `$PG_DATA/PG_VERSION` being absent). `bootstrap_database` is gated on
`control.generator_state`. `schema_reconcile` — the generator's boot pass — only
ever ADDS columns/indexes/tables, and on the standalone image even those are
refused for most relations because `entrypoint.sh` created them as `postgres`
while the generator connects as `$POSTGRES_USER` (t_b17da778, t_66647bbd).

So there was no path at all for the other kind of schema change — dropping a
`NOT NULL`, tightening a CHECK, changing a default. On a fresh data dir the new
image was correct; on every existing one (CT107 included) it booted green and
then failed on its first write, which is exactly the failure shape t_66647bbd
was filed for.

**The path now is `grocery/standalone/migrations/*.sql`.** `entrypoint.sh` starts
postgres briefly on EVERY boot, applies every file in name order as `postgres`
(the owner) with `ON_ERROR_STOP=1`, re-runs the schema grants, and stops it
again. Rules for a new file:

- **idempotent** — it runs on every boot of every volume, including one this
  image just bootstrapped where the change is already present. `DROP NOT NULL`
  is naturally idempotent; guard an `ADD CONSTRAINT` on `pg_constraint`.
- **the same statement the `schema.sql` declares** — the two are one change in
  two places, and `test_supplier_schema.py` pins the pair it can
  (`001_short_ship_dsd_parents.sql` vs `schema.sql`'s
  `short_ship_requires_its_parents`).
- **a failure fails the boot.** A container that cannot write its own tables
  reported `healthy` for forty minutes once already; a crash-loop with the psql
  error in the log is the honest signal.
- **it does not replace the data-lab ticket.** Any schema change still needs the
  data-lab ticket in the same breath (staging `not_null`/`relationships` tests
  read these columns).

## Route Stripping at Build Time

Base API (`base/api/main.py`) contains routes for all industries. At build time:
- `grocery/standalone/strip_gas_station.py` removes gas-station routes for the grocery image
- `gas-station/standalone/strip_grocery.py` removes grocery routes for the gas-station image
- `support/standalone/strip_support.py` removes the other two for the support image

**This coupling is fragile by construction, and worth knowing before you touch a
banner comment.** Each script deletes a route *section* by matching the comment header
above it, so renaming or reordering that header silently changes which routes the
image serves — while the script still exits 0, the image still builds, and `/docs`
still loads. Nothing about the failure is loud.

`tools/check_strip_scripts.py` is the guard (run by
`gas-station/generator/tests/test_build_checks.py`): it runs each script for real,
asserts the output imports with no dangling references, and asserts the kept routes
are exactly that industry's plus the shared `/{industry}` and platform ones. If you
change a banner, that test is the thing that will tell you.

The structural fix is a capability table — one place that declares which routes an
industry serves, replacing three scripts that each re-guess it from prose.

## Testing Infrastructure

### compose.test.yaml — Local Standalone Image Test

`grocery/compose.test.yaml` runs the locally-built standalone image (verisim-grocery:local) for end-to-end verification before pushing to Docker Hub.

```bash
# 1. Build test image
./switch.sh test

# 2. Start test container (clean data dir)
docker compose -f grocery/compose.test.yaml up -d

# 3. Monitor backfill (30 days auto-backfill on first start)
docker logs -f verisim-grocery-test

# 4. Run crash/recovery cycle tests
#    See grocery/test-cycles-final-report.md for the full test protocol
docker stop verisim-grocery-test && sleep 120 && docker start verisim-grocery-test
```

**What compose.test.yaml validates:**
- Fresh start + 30-day backfill
- Auto-transition to realtime
- Data persistence across container restarts
- Crash recovery (no duplicate IDs, no data loss)
- Daily/hourly distribution accuracy

**Test VM** (clean install validation):
- Host: proxmox (192.168.1.40) — SSH as root
- VM ID 106 at testvm (192.168.1.6)
- Used to validate `install.sh` from a clean Debian

### Test Coverage (CI gating)

`.github/workflows/verisim-grocery.yml` has two blocking jobs before `publish`:
- `test`: generator pytest with `--cov` and a coverage floor (`fail_under` in
  `pyproject.toml`) over `grocery/generator/tests/`, then the gas-station and support
  generator suites blocking without their own floor, plus the `tools/` build checks
  (`gas-station/generator/tests/test_build_checks.py`). Any failure blocks the build.
- `integration`: builds the standalone image, runs the smoke test, **waits for the
  container's first-boot 30-day backfill to finish** (the contract tests compare row
  counts between two calls, so they must not start while the backfill is still
  writing), then runs the API contract tests (`grocery/api/tests/`) against the live
  container. API regressions block. `publish` runs `needs: [test, integration]`.

The API suite's `ensure_api_reachable` fixture auto-skips when no API is up
(useful locally); in CI the container is already verified reachable, so a
network failure there is a real error. The `quiesced_generator` fixture also
auto-skips on that path — it pauses the generator for the session and then blocks
until a canary row count stops moving, because `/generator/pause` is cooperative
and a paused generator can still be finishing the tick (or backfill day) in flight.

### Every industry image has its own workflow

There are three workflows — `verisim-grocery.yml`, `verisim-gas-station.yml` and
`verisim-support.yml` — with the same shape: a blocking `test` job, an `integration`
job that builds that industry's `*/standalone/Dockerfile`, smoke-tests the container,
waits for the first-boot backfill and then runs that industry's API contract suite
(`{industry}/api/tests/`), and a `publish` job gated on both
(`needs: [test, integration]`).

support's suite arrived last (t_72ed75f4): before it, nothing built the support image,
so its routes could answer 500 on a real data dir and still reach `main` green. Its
capability contract — including the shared `/{industry}/pos/...` and
`/{industry}/inventory/...` routes the image serves but cannot back, because support's
`schema.sql` creates neither a `pos` nor an `inv` schema, so they answer 500 and the
suite omits them deliberately — is `support/generator/docs/api_capability_contract.md`.

`tools/check_workflows.py` enforces the surface rather than describing it: every
`*/standalone/Dockerfile` in the checkout must be built by some workflow (derived from
the tree, so a fourth industry inherits the rule), and a buildx step whose `file:` does
not exist fails the run. It is called from
`gas-station/generator/tests/test_build_checks.py` — the grocery `test` job — and again
as a blocking step in `verisim-support.yml`.

### Publishing — an absent credential is a failure

`publish` maps `secrets.DOCKER_USERNAME` / `secrets.DOCKER_PASSWORD` to job env and its
steps are gated on the **event**, never on the secret being empty:

- `github.event_name != 'pull_request'` → the credential guard, login, tag computation
  and push. On main and on `v*` tags these steps always run, so they cannot be skipped
  silently.
- `github.event_name == 'pull_request'` → the skip notice. A PR (fork or in-repo)
  builds and tests only.

The guard (`Require Docker Hub credentials`) fails the run when either secret is empty,
naming the missing one and where to add it (`smitimus/verisim` → Settings → Secrets and
variables → Actions; `DOCKER_USERNAME` = the Docker Hub account, `DOCKER_PASSWORD` = a
Docker Hub access token with read/write on `smiti/verisim-grocery`). An unusable
credential fails at `docker/login-action` instead. That is deliberate: between
2026-08-31 and 2026-09-21 the job reported **success** while publishing nothing, so
`smiti/verisim-grocery:latest` sat frozen at 1.3.2 and the deploy shipped the stale tag.
**Never re-introduce an `env.DOCKER_USERNAME != ''` gate or a green "publishing
skipped" notice** — a Publish job that passes without publishing makes every
image-by-digest pin in the data-lab record worthless.

## Generator Config (`config.yaml`)

- `tick_interval_seconds` — wall-clock interval (30s = 15min simulated)
- `locations` — store + warehouse counts and employee ranges per location
- `volumes` — `pos_transactions_per_day` range, 24 hourly weights, day-of-week multipliers
- `products` — category tree (10 departments, ~40 categories), initial SKU count
- `pricing` — price change frequency, tax rate
- `inventory` — initial stock, restock threshold
- `loyalty` — signup rate, usage rate
- `coupons` / `combo_deals` — active counts, duration, usage rates
- `scenarios` — named event presets (rush_hour, weekend, holiday_week, etc.)

Config is read at each tick — no restart needed for changes. Mounted into the container read-only.

## Backfill / Realtime Behavior

- On fresh (empty) DB: auto-backfills last 30 days, then switches to realtime
- If `backfill_end_date = today`: backfills current day hour-by-hour up to current hour
- Re-running backfill over same range is safe — existing days skipped. A day with
  *partial* POS rows is replayed from the hour after its last transaction, which is what
  a generator that died mid-day leaves behind; `timeclock.generate_day_events()` reads
  the day back and completes it, so the replay cannot write a punch twice (t_251755f7)
- Force re-generate: `POST /grocery/generator/start` with `{"mode":"backfill","force":true}`

## REST API Endpoints (FastAPI)

The standalone image's uvicorn serves on **8000 inside the container**
(`grocery/standalone/supervisord.conf` — `--port 8000`); `grocery/compose.yaml` publishes
that as `"${VERISIM_API_PORT:-8010}:8000"`, which is why every URL in this file is 8010.
So 8010 is the *compose* port, not the image's: inside a container, or with a bare
`docker run` that does not publish `8010:8000`, the API — and Swagger at `/docs` — is on
8000. A `{"detail":"Not Found"}` body is FastAPI's own JSON shape for a path it does not
serve; it never means "something else owns the port".

**The exhaustive route table is generated, not typed: `grocery/generator/docs/api_routes.md`
holds all 76 routes.** `tools/gen_api_docs.py` writes it by running
`grocery/standalone/strip_gas_station.py` over `base/api/main.py` — the same call the
Dockerfile makes — and parsing the surviving `@app.<verb>(...)` decorators. Read it there
rather than here: a second hand-maintained copy is what drifted for months, and this file
is long enough that its middle is already truncated out of an agent's context.

Every route in the table this replaces is now checked against the served surface, and
**thirteen of its seventeen rows answer 404.** The failures are not typos:
`/grocery/transactions` is `/{industry}/pos/transactions`, `/grocery/employees` is
`/{industry}/hr/employees`, `/grocery/products` is `/{industry}/pos/products`,
`/grocery/timeclock-events` is `/grocery/timeclock/events`, `/grocery/generator/status`
is `/{industry}/status`, and `/grocery/supply-chain/{orders,fulfillments,shipments}` do
not exist at all — **there is no `supply-chain` namespace and never was**
(`/grocery/ordering/orders`, `/grocery/fulfillment/orders`,
`/grocery/transport/trucks`). The four that resolve are `POST /grocery/generator/{start,stop,reset}`
and `GET /grocery/inventory/stock-levels`: a `/{industry}/...` route answers its literal
`/grocery/...` spelling, which is why those rows looked right while the rest did not.

Regenerate after adding, renaming or re-sectioning a route:

```bash
python3 tools/gen_api_docs.py --industry all   # grocery, gas-station, support
python3 tools/gen_api_docs.py --check          # exit 1 when a committed doc is stale
```

`gas-station/generator/tests/test_build_checks.py` runs that `--check` in CI's blocking
`test` job, so a route added without regenerating fails the build instead of rotting here.

Two naming rules:

- **An industry-scoped route is declared once, as `/{industry}/...`.** `/grocery/pos/transactions`
  is the same route with the placeholder filled in; the generated table lists both.
- **The segment after the industry is the schema the route reads** (`ordering.*` →
  `/grocery/ordering/...`; `inventory` is the `inv` schema). Routes under a literal
  `/grocery/` are that industry's own; `/{industry}/` ones are shared by all three.

| Purpose | Routes |
|---|---|
| Generator control | `GET /{industry}/status`; `POST /{industry}/generator/{start,stop,reset,pause,resume}`; `PATCH /{industry}/generator/config` |
| Scenarios (grocery only) | `GET`, `POST`, `DELETE` on `/grocery/generator/scenarios` (+ `/{scenario_name}`) and `/grocery/generator/scenario-schedules` (+ `/{schedule_id}`) |
| Sales | `GET /{industry}/pos/{transactions,transactions/summary,transaction-items,products,loyalty-members,price-history}`; grocery-only `GET /grocery/pos/{departments,customers,customers/summary,coupons,combo-deals,returns,return-items,loyalty-point-transactions}`, plus `POST`/`PATCH`/`DELETE` on `/grocery/pos/coupons` (`/{coupon_id}`) |
| Master data | `GET /{industry}/hr/{employees,locations}`; grocery-only `GET /grocery/hr/schedules` |
| Inventory + vendor layer | `GET /{industry}/inventory/{stock-levels,stockout-events,suppliers,suppliers/{supplier_id},short-ship-events,supplier-credit-memos,dsd-deliveries,dsd-delivery-items,supplier-delivery-schedules,sku-demand-daily,receipts,products,receipt-items}`; grocery-only `GET /grocery/inventory/shrinkage-events` |
| Supply chain | `GET /grocery/ordering/{orders,order-items,summary}`, `/grocery/fulfillment/{orders,items}`, `/grocery/transport/{trucks,loads,load-items}` |
| Online channel | `GET /grocery/online/{orders,order-items,order-events,summary}` |
| Promotions | `GET`/`POST` `/grocery/pricing/{weekly-ads,ad-items}`; `PATCH`/`DELETE /grocery/pricing/weekly-ads/{ad_id}`; `DELETE /grocery/pricing/ad-items/{ad_item_id}` |
| Timeclock | `GET /grocery/timeclock/{events,summary}` |
| Analytics | `GET /{industry}/stats/{distributions,recent,today,generation,range,backfill-progress}` |
| Platform | `GET /health`, `GET /industries` |

### CSV export — `?format=csv` on any data route

Append `?format=csv` to **any** data route to get `text/csv` instead of JSON:

```bash
curl 'http://localhost:8010/grocery/pos/transactions?limit=1000&format=csv' -o txns.csv
curl 'http://localhost:8010/grocery/pos/transactions?limit=1000&offset=1000&format=csv' \
  -D - -o txns2.csv | grep -i x-total
```

It is a **middleware** (`base/api/csv_export.py`), not a per-route parameter: it inspects the
response envelope, so every current and future data route is covered without a route edit.

The contract, which is worth stating precisely because a CSV client has fewer affordances
than a JSON one:

| | |
|---|---|
| Pagination | `total`/`limit`/`offset` move to the **`X-Total`/`X-Limit`/`X-Offset` headers** — the body is only the rows, so a client pages with `?offset=` exactly as in JSON and reads `X-Total` to know when to stop. `X-Rows-Exported` is this page's row count. |
| Zero rows | An **empty body**, not a bare header. Column names are derived from the rows, so there is nothing to name; `X-Total: 0` says so. (A synthesised header would make the schema depend on a previous page.) |
| Columns | The union of the keys across the page's rows, in first-seen order. |
| Values | `None` → empty, `bool` → `true`/`false`, timestamps and `Decimal` → their `str()` **unchanged**, so the CSV parses the same way the JSON does. |
| Non-tabular routes | `/status`, `/stats/distributions` and friends have no row shape → **422** naming the route, not JSON under a CSV request. |
| `format=json` / absent | JSON, unchanged. No existing client is affected. |

Parquet is deliberately **not** implemented: it needs pyarrow/pandas in the API image and no
consumer asked for it.

### `POST /{industry}/generator/reset` — destructive re-seed

Replaces the manual data-dir `mv` for "throw the mock data away and get N days back", and is
callable from automation (data-lab's e2e full-cycle), which a shell runbook on the host is not.

```bash
# preflight + wipe + rebuild 30 days, waiting for the backfill to finish
python scripts/refresh_database.py --base-url http://localhost:8010

# what would happen, changing nothing
python scripts/refresh_database.py --base-url http://localhost:8010 --dry-run

# the raw call (the script is a thin wrapper over this)
curl -XPOST 'http://localhost:8010/grocery/generator/reset?confirm=WIPE_AND_RESEED&backfill_days=30'
```

- **Guarded by `confirm=WIPE_AND_RESEED`**, not `confirm=true`: a mis-routed call, a browser
  prefetch or a retry loop must not be able to destroy a database. Anything else is a 400.
- **It clears generated DATA, not schemas.** The generator holds its seeded UUIDs in memory
  from `seed_all()`, so dropping the schemas under a live generator makes its next tick write
  dangling foreign keys. Reference data survives — locations, employees, products,
  departments, customers, coupons, deals, trucks, ads. The `mv` runbook below still owns the
  one thing no endpoint can fix: a PG_VERSION mismatch.
- **Refuses (409) while a backfill is in flight**, which would otherwise strand the in-flight day.
- Stops the generator in the **same transaction** as the deletes, so a failure leaves the data
  intact and the generator running as it was.
- **Skips and reports tables the data dir does not have** — a `schema.sql` change only
  reaches a fresh bootstrap, so an older data dir has no `inv.stockout_events` / `weather.daily`.

**Pagination contract — `ORDER BY` must end on the primary key.** Every paginated route
slices with `LIMIT %s OFFSET %s`, so ordering by a column that has ties is a silent data
loss: Postgres may return tied rows in a different order per query, so a tie cluster
straddling a page boundary can hand one row to two pages while another is never returned
by any page — and `total` still matches, so the client cannot see it. data-lab lost 272
`raw_online.order_events` rows this way while the source held them all (t_7c88f2f9, fixed
in t_d7892e10). `grocery/api/tests/test_pagination.py` fails the build if a paginated
query in `base/api/main.py` ends its `ORDER BY` on anything but a primary key.

Whole-table routes accept `start_dt`/`end_dt` so consumers can pull bounded, resumable
pieces instead of paging everything: `/grocery/pos/price-history` (`changed_at`),
`/grocery/pos/return-items` (`return_dt`), `/grocery/online/order-items` (`placed_dt`).

**The tick ledger (`control.generation_stats`) took part in t_ac80c514.** It is the
relation a consumer asks when a sales dip needs explaining — *was the generator down,
paused, or running under a scenario regime when these rows were written?* — and it had
two defects, the second of which made the data wrong rather than merely unreachable:

* `GET /{industry}/stats/generation` took `last_n_ticks` capped at 1000 with no offset
  and no window, so the newest-1000 slice was all it could serve against a relation
  holding tens of thousands of rows (`last_n_ticks=2000` → 422). It now takes
  `limit`/`offset` over a PK-terminated `ORDER BY recorded_at DESC, stat_id DESC` and
  both windows, and returns `{data, total, limit, offset}`. `last_n_ticks` still works —
  the UI dashboard and data-lab's readiness sensor both read it — but it means the *page
  size*, not the ceiling on the relation, and passing it with a different `limit` is a
  400 rather than a silent preference. Both parameters are `Optional[...] = None` so a
  bare GET and a `last_n_ticks`-only caller both resolve to the old default of 100.
* **`run_backfill` never wrote the ledger at all.** Every day produced by a backfill —
  the 30-day window of a fresh install, and every day a gap-fill repairs — left no
  telemetry. Measured on dev: the ledger started 2026-09-21 (the first realtime tick)
  while `pos.transactions` started 2026-08-22, so 94,867 transactions across 30 days had
  no ledger rows and 2026-09-05..09-09 (the labour-day window) held **zero**. The holiday
  regime *was* stamped on the transactions, so a consumer joining the ledger to explain a
  dip found nothing for exactly the days that needed explaining. The backfill now writes
  one `record_stats` row per simulated hour, inside the hour's own loop, with the counts
  the hour actually wrote (`len(depletion)`, not the planned `pos_count`) and
  `scenario.scenario_tag` — the same context object the hour's rows were generated from,
  so the tag cannot drift from the data.

  Three details that are load-bearing. `record_stats` gained `bump_state_clock`, and the
  backfill passes `False`: `last_tick_at` is what `/status` and the readiness sensor read
  as "the generator is alive", and during a backfill the generator is simulating
  yesterday, so stamping the wall clock there would read as live progress. The ledger
  delete in `_clear_date_range` now covers `simulation_dt` for the forced-backfill range —
  otherwise a forced backfill leaves the old ledger rows for a range whose fact tables were
  just emptied and then appends a second, equally valid set beside them.

**`control.active_scenarios` and `control.scenario_schedules` are manual-only.** Nothing
seeds them: they get rows only from `POST /{industry}/generator/scenarios` and
`.../scenario-schedules`, so they are 0 rows on every slot until someone calls them by
hand. The calendar regimes (labour day, thanksgiving, …) do **not** come from there —
`scenario_engine._get_holiday_multiplier` is a pure function of the date and touches
neither table, which is why those tags reach `pos.transactions` while both relations stay
empty. `idx_scenario_schedules_dates` exists for the read in `get_active_scenario_names`,
not as evidence of seeding. A consumer must not assume either relation ever has data.

**Two windows, and which one an incremental load needs.** `start_dt`/`end_dt` always
bound the *business* time — when the event happened. That is the right window for
analysis and the wrong one for a delta load whenever the business timestamp is
backdated, i.e. whenever the generator writes a row whose business time is in the
past:

| Table | Business clock | Backdated? | Ingest clock | State clock |
|-------|----------------|-----------|--------------|-------------|
| `pos.transactions` / `pos.transaction_items` | `transaction_dt` | yes, during backfill | `created_at` | — |
| `pos.returns` / `pos.return_items` | `return_dt` | yes, always (`txn_dt + rand(2..21)d`, clamped) | `returns.created_at` | — |
| `pos.price_history` | `changed_at` | no — stamped at insert | — | — |
| `online.orders` / `online.order_items` | `placed_dt` | yes, during backfill | `created_at` | `orders.updated_at` |
| `online.order_events` | `event_dt` | yes, during backfill | `created_at` | — |
| `control.generation_stats` | `simulation_dt` | yes, during backfill | `recorded_at` | `generator_state.last_tick_at` (realtime only) |
| `inv.short_ship_events` | `event_dt` | yes, during backfill | `created_at` | — |
| `inv.dsd_deliveries` | `delivery_date` | yes, during backfill | `created_at` | — |
| `inv.dsd_delivery_items` | parent's `delivery_date` | yes, during backfill | `created_at` (the ITEM's) | — |

A consumer that watermarks on a backdated column loses rows: the watermark sits at the
newest business time already seen, and every row a later batch backdates below it is
unreachable through *every* `start_dt`/`end_dt` combination. Measured on `pos.returns`
(9,185 rows): 4,055 sat more than a day below their own batch's clamp value, 2,072 more
than a week — a third to a half of each nightly batch was invisible to a `return_dt`
watermark (t_5d2e2ab0). The same shape holds for `pos.transactions` and `online.orders`
after a backfill: on the 2026-09-21 local seed, 89,320 of 92,741 transactions and 10,699
of 11,062 orders sat more than a day below the table's own last insert; on CT106 the
same evening, 58,139 of 170,364 `online.order_events` sat more than a day below their
table's own last insert.

So the return routes carry a second, independent pair —
`created_after`/`created_before`, bound to `pos.returns.created_at` (`DEFAULT NOW()`,
written by the same statement as the row, monotone) — and
`/grocery/pos/return-items` returns `r.created_at` in its payload because the line has
no timestamp of its own and a consumer needs that column to hold the watermark.

The same pair now sits on the other two backdated families (t_6d2ebc52):
`/{industry}/pos/transactions` and `/{industry}/pos/transaction-items` filter
`pos.transactions.created_at`, `/grocery/online/orders` and
`/grocery/online/order-items` filter `online.orders.created_at`, and all four return it
in the payload — the two line routes joined from their header, exactly as
`return-items` does. Why it was needed, measured on CT106 (2026-09-21) after the 07:28Z
ingest: `raw_pos.transactions` held 95,009 rows while the source had 95,015 at or below
raw's own `MAX(transaction_dt)` — 6 rows no incremental run could ever reach, two of
which showed up downstream as a WARN on
`relationships_stg_pos_loyalty_point_transactions_transaction_id__transaction_id__ref_stg_pos_transactions`.
`start_dt`/`end_dt` keep their business meaning on all of these routes, unchanged.

`/grocery/online/order-events` followed (t_51bbc12e): `event_dt` is business time and is
backdated by a backfill or gap-fill, so with no readable clock the data-lab ingest had to
read the route `strategy="full"` — 60,797 rows on a fresh seed against 11,765 orders,
re-read on every run and first in the pipeline's read order. The route now filters
`e.created_at` on `created_after`/`created_before` and returns it in the payload, so that
route is incremental too. **No DDL was needed for any of this**: `online.order_events`
has had `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()` since the channel was introduced
(0cfd0ed, t_24fae529) — the column was simply never surfaced by the API, which is why the
raw mirror data-lab built from the payload had no column to watermark on.

The three vendor inventory feeds followed (t_70051ceb), and there the *business* window was
the wrong one in the same way: `/{industry}/inventory/dsd-deliveries` and
`.../dsd-delivery-items` filter `delivery_date`, `.../short-ship-events` filters `event_dt`,
while data-lab watermarks all three on `created_at`. After a 30-day backfill the watermark
(2026-10-25T16:29:43-04:00) sits above every business date in the table — measured on CT107,
52/52 drops, 207/207 lines and 2022/2022 shorts carried a `created_at` date LATER than their
own business date (max lag 30/30/27 days), so the watermark's own day returned 0 drops, 0
lines and 88 of 2022 shorts. A row inserted late for an earlier delivery day was therefore
unreachable through every business window, which is why the ingest bought correctness with a
365-day re-read on each run. All three now take `created_after`/`created_before`; the line
feed binds the ITEM's `i.created_at` (not the parent drop's), because the line is the row
data-lab mirrors. `start_date`/`end_date` (and `start_dt`/`end_dt` on shorts) keep their
business meaning and compose with the new pair as independent AND filters.

**The third window: state.** `online.orders.status` is mutated *in place* by
`grocery/generator/models/online.py::advance_online_lifecycle` (it also bumps
`updated_at = NOW()` in that same statement), so a window on `created_at` bounds which
rows are read but not *which version of them*: an order that completes while the read is
in flight comes back `completed` while the event explaining the completion is only
readable on the next run. That is precisely the residual that failed data-lab's
`assert_online_orders_reconcile` (5 rows, test 6 of 224, ERROR=1/224 at 21:22:29Z on the
test slot; gone on the next ingest at 21:26:02 — the check was probabilistic, not wrong).
`/grocery/online/orders` therefore takes `updated_after`/`updated_before` bound to
`o.updated_at` and returns it in the payload.

The two clocks line up exactly, because the generator writes a status change and the
event that explains it in **one** transaction, so `NOW()` — and therefore
`orders.updated_at` and that event's `created_at` — is one value. Verified on the whole
CT106 table (34,531 orders, 2026-09-21): `o.updated_at = MAX(e.created_at)` for every
order, 0 differing. The recipe for a deterministic read of the pair is therefore:

```
B = <now, captured before the first of the two reads>
orders: updated_after=<state watermark>&updated_before=B   # state as of B
events: created_after=<insert watermark>&created_before=B  # the events that produced it
```

Every order loaded as `completed` in that read has its terminal event (same stamp) inside
the same events window, and no order is loaded ahead of its events. An order whose state
moves after `B` is simply not loaded this run and is picked up by the `updated_after`
watermark next run — which is why the orders route needs a *state* watermark rather than
an insert one.

`grocery/api/tests/test_ingest_window.py` fails the build if any of the seven
ingest-window routes stops declaring the pair, stops filtering the insert clock in both
the count and the page query, or drops the column from its payload — and, for the state
clock, if `/grocery/online/orders` stops declaring `updated_after`/`updated_before`, stops
filtering `o.updated_at` in both queries, drops `updated_at` from the payload, or stops
keeping the created window independent of it.

The window is served by a sequential scan: `pos.returns` holds ~10k rows and grows by a
few hundred a day, so it is cheap today, and t_5d2e2ab0 deliberately added no index —
`CREATE INDEX idx_returns_created ON pos.returns (created_at)` is a `schema.sql` change
that only reaches a *fresh* bootstrap (an existing data dir keeps its schema), so it is
worth doing when the plan actually shows up, not before. Every other window column has
one (`idx_pos_txn_dt`, `idx_online_orders_placed`, `idx_loyalty_pts_date`); the two new
ones (`order_events.created_at`, `orders.updated_at`) follow the same rule — no index
until the plan shows one, and then only in a `schema.sql` that fresh bootstraps pick up.

### Analytics / Dashboards

Used by the Streamlit UI tabs (`_dashboard`, `_distributions`):
| Method | Path | Description |
|--------|------|-------------|
| GET | `/{industry}/stats/distributions` | One payload carrying the day, store, hour and department distributions the tab charts; `?days=N` (1–365, default 30) |
| GET | `/{industry}/stats/recent` | Aggregate over the last `?minutes=N` of ticks (1–1440, default 60) |
| GET | `/{industry}/stats/today` | Today's running totals |

There is **one** distributions route, not one per granularity — `hourly`, `daily` and
`department` are keys in its JSON response, not paths. The three-row table this replaces
documented `/grocery/distributions/{hourly,daily,department}`, which 404.

### Tick statistics over a time range

`/{industry}/stats/generation` is a **recency** window: `last_n_ticks`, capped at 1000, always
ending now. It cannot answer a question about a past period — what Tuesday produced, what tick
latency looked like across the 30-day backfill, whether volume collapsed after a config change.

`/{industry}/stats/range` takes the window instead:

```bash
curl 'http://localhost:8010/grocery/stats/range?start=2026-09-20T00:00:00&end=2026-10-03T00:00:00&interval=hour'
```

- `interval` is `minute` | `hour` | `day` (default `hour`); anything else is a 422.
- Defaults to the **last 24 hours**, so it is useful with no parameters at all.
- Buckets on **`recorded_at`**, the wall-clock time the tick finished — NOT `simulation_dt`,
  which runs *ahead* of wall clock in realtime (a 30 s tick simulates 15 min), so bucketing on
  it drops realtime ticks into future buckets.
- Returns `buckets` (one row per interval, ascending, with tick count and latency) plus
  `totals`. `sum(buckets.ticks) == totals.ticks` is asserted by the contract test.
- `include_ticks=true` adds the raw per-tick rows in the window, capped at 5000 — without it a
  30-day `minute` request would return unbounded rows.
- `end < start` is a 400.

## PostgreSQL Access (Dev Stack)

```bash
docker exec verisim-grocery-dev-postgres psql -U verisim -d grocery -c "SELECT ..."
```

Credentials: `verisim` / `verisim` / db: `grocery` / port: `5499`

## Grocery Data Model — Non-Obvious Business Logic

- **Transaction total**: `total = subtotal + tax - coupon_savings - deal_savings`
- **Line item total**: `line_total = (unit_price - discount) * quantity` — discount is per-unit
- **Timeclock events**: 4 types — `clock_in`, `clock_out`, `break_start`, `break_end`
- **`mart_loyalty_cohort.total_spend`**: nullable for members who signed up but never purchased

## Source Tables Consumed by dbt

The data-lab dbt project declares **41** of this generator's 46 tables as dbt
sources, one staging model each. Do **not** hand-type the per-table list here:
that is how this section went stale (it claimed 27 while dbt expected 41, and it
named `fulfillment.order_items`, which has never existed — the table is
`fulfillment.items`). The authoritative list lives in the data-lab repo and is
guarded there:

- `airflow/dbt/grocery/models/sources.yml` — the `source()` declarations.
- `airflow/dbt/grocery/models/staging/stg_*.sql` — one model per declared table.
- `airflow/dags/grocery_ingest_api.SOURCE_RELATIONS` — the ingest registry.
- `airflow/dbt/grocery/tools/check_project_yaml.py` — fails when the data-lab
  `AGENTS.md` contract table, `sources.yml` and the ingest registry disagree.

What belongs here is the part that contract cannot say — the tables that are
generated but deliberately NOT loaded, and why:

| Generator table(s) | Why dbt does not consume it |
|---|---|
| `control.generator_state`, `control.active_scenarios`, `control.scenario_schedules`, `control.generation_stats` | Generator internals (run state, scenario selection). Not a business fact, and no API route serves them; dbt must not read them. |
| `weather.daily` | Generated but has **no API route**, so the ingest has no way to load it. If a route is added it needs the same three-part change as any new source: ingest registry entry + `sources.yml` + staging model. |

Grouped by schema, as quick orientation only (the data-lab files above are the
truth):

| Schema | Tables | Staging models |
|---|---|---|
| hr | locations, employees, schedules | `stg_locations`, `stg_employees`, `stg_hr_schedules` |
| pos | departments, products, price_history, coupons, combo_deals, customers, loyalty_members, loyalty_point_transactions, transactions, transaction_items, returns, return_items | `stg_pos_*` |
| online | orders, order_items, order_events | `stg_online_*` |
| timeclock | events | `stg_timeclock_events` |
| ordering | store_orders, store_order_items | `stg_ordering_*` |
| fulfillment | orders, items | `stg_fulfillment_*` |
| transport | trucks, loads, load_items | `stg_transport_*` |
| inv | products, stock_levels, receipts, receipt_items, shrinkage_events, stockout_events, sku_demand_daily, suppliers, supplier_delivery_schedules, short_ship_events, supplier_credit_memos, dsd_deliveries, dsd_delivery_items | `stg_inv_*` |
| pricing | weekly_ads, ad_items | `stg_pricing_*` |

**Two tables are not a plain single-column mirror**, so a `primary key`
assumption written against the list above is wrong for them:
`inv.sku_demand_daily` (`PRIMARY KEY (location_id, product_id, demand_date)`,
and the generator's `ON CONFLICT ... DO UPDATE` **accumulates** into the row, so
its totals are only correct while the day is inside the ingest reach), and
`pos.returns` (a transaction produces at most one return — generator behaviour,
not a DB constraint). `inv.stockout_events` IS keyed by a single `stockout_id`,
but one of its two sale parents may be NULL by design: a walk-away (a whole
basket the shelf could not cover) writes no sale row at all, so a parentless
stockout row is legitimate, not an orphan.

## Architecture Decisions (ADRs)

| Decision | Rationale | Date |
|----------|-----------|------|
| Raw psycopg2 over SQLAlchemy in generator | Generator is write-heavy with bulk inserts; raw SQL + execute_values is 5-10x faster than ORM for batch operations. No ORM overhead, no session management. | v1.0 |
| Streamlit over React for UI | Single-developer project; Streamlit's Python-native widget model eliminates frontend build pipeline, allows tight coupling to generator state. Trade-off: no component reuse, tab-reset bugs. | v1.0 |
| Airflow over Dagster/Prefect | Community maturity, widest dbt integration support. Trade-off: DAG-as-code boilerplate, paused-by-default DAGs. | v1.0 |
| Multi-industry via route stripping | Base API contains all routes; build-time stripping avoids runtime config branches. Trade-off: build-time coupling, can't switch industry without rebuild. | v1.0 |
| compose.test.yaml over pytest | End-to-end image-level validation catches containerization issues pytest would miss. Trade-off: no unit-level testing; slow feedback loop. | v1.0 |
| Supervisord standalone vs multi-container | Single-image deploy simplifies orchestration at the cost of process isolation. Trade-off: harder to debug individual process failures. | v1.0 |

## Code Quality Notes

### Oversized Files (need splitting)
| File | Pure LOC | Problem |
|------|----------|---------|
| `base/ui/app.py` | ~2000 | Monolithic Streamlit UI — one file for all 7 tabs |
| `grocery/generator/main.py` | ~550 | Entry point mixes DB bootstrap, state management, and the generation loop |
| `grocery/generator/models/pos.py` | ~520 | All POS logic (seeding, transactions, coupons, deals, loyalty) in one file |

### Tooling Gaps

Mostly closed — this list used to describe a repo with no tooling at all, which
stopped being true some time before it was read. What is actually here:

| Tooling | State |
|---------|-------|
| `pyproject.toml` | present: pytest config, coverage floor (`fail_under`), ruff line length |
| pytest | 917 test functions across 74 test modules (AST count of `def test_*`): 583 grocery generator, 156 grocery API contract, 80 gas-station generator, 15 gas-station API, 54 support generator, 29 support API |
| CI | two workflows (grocery, gas-station), each test + integration gated before publish |
| config validation | every `config.yaml` is validated against a schema and **rejects unknown keys** (t_6081478a) |

Still open:
- **No type checker** — ruff is configured but there is no mypy/pyright gate.
- **No pre-commit hooks** — quality gates live in CI, so a mistake is caught at push rather than at commit.
- **The strip scripts still match on comment text** (see "Route Stripping at Build Time") — the coupling is
  commented and tested, not removed; a capability table would remove the class of failure.

## Known Bugs (Fixed — Do Not Revert)

Both confirmed fixed on fresh backfill data:
- **Timeclock pairing**: `generate_events()` queries the day's existing events before inserting, and so does `generate_day_events()` — a day that already holds punches is **completed, never rewritten**, one row per `(employee_id, event_type, event_dt)` (t_251755f7). Without that, a backfill replay of a day realtime had partly written (the generator died at 11:09 on 2026-10-07, the restart's gap-fill replayed the day on 10-11) wrote a second full shift for every employee whose shift had started: 105 doubled rows with fresh `event_id`s, 55 employee-days with `ins = 2, outs = 1`, and `assert_labor_net_hours_agree` red on 22 of them. `test_timeclock_day_write_once.py` pins it. `clock_out` is still clamped to 23:30 same day. Since t_ca6642e0 the realtime path writes the day from a pure `(date, employee)` shift plan, one instant at a time, and the two halves of a break are written by the ticks that reach them — t_a24cfbc6's "closed pair in one tick" was replaced because writing the pair at once back-dates `break_start` below data-lab's `event_dt` ingest watermark. `test_timeclock_breaks.py` and `test_timeclock_realtime.py` pin that.
- **Loyalty points balance**: `_record_loyalty_points()` uses `FOR UPDATE` row lock; dbt test orders by `(transaction_dt, pt_id)` for same-tick tiebreaks — `pt_id` is handed out in write order within a batch, so a redemption sorts before its earn row; the old `points_balance_after` tiebreak was retracted (t_ccbf19f0) because it sorted by the value under test
- **The credit-memo book was empty on every seed** (t_d74d67a3): 147 `inv.short_ship_events` over an 8-day backfill and **0** `inv.supplier_credit_memos`, with the vendor phase green. Two independent causes, both now closed. *First*, `open_credit_memo` had one caller (`generate_dsd_deliveries`), so a WAREHOUSE vendor's shortfall — the receiving path — was recorded and never claimed; `suppliers.open_pending_credit_memos()` now runs once per simulated day in `_run_vendor_phase` and files a memo for every creditable, unclaimed event inside the vendor book's longest claim window, taking `claim_deadline` from the EVENT's date so a gap-fill pass cannot re-date an old shortfall. *Second*, the DSD short-ship path computed `short_quantity(quantity, quantity)` (identically 0) and, had that been fixed alone, would have died on `fulfillment_item_id`/`fulfillment_id`, which were NOT NULL FKs it fed fabricated uuids — because a DSD drop has no fulfillment. Those two columns are now nullable with `short_ship_requires_its_parents` tying them to `detected_source`. **Do not** "simplify" the DSD INSERT back to non-NULL parents, and do not remove the boot migration. `test_credit_memo_pass.py`, `test_vendor_phase_dsd.py` and `test_supplier_schema.py` pin all of it.

## Gas Station Status

**Self-contained and active** (revived in t_a6ecb731). `gas-station/` brings its own
postgres + api + ui, like grocery — it does not require `verisim-base` to be running.
Grocery remains the primary product; gas-station is the second industry, and its
standing is the evidence that the multi-industry abstraction holds.

What it ships: a dev stack (`switch.sh dev gas-station`, ports 5500/8011/8502), a
local standalone image (`switch.sh test gas-station`), an API contract suite, and a
CI workflow that builds, smoke-tests, contract-tests and publishes
`smiti/verisim-gas-station` on the same terms as grocery's.

The `verisim-base` stack in `base/compose.yaml` still exists and is still the shared
API source every image is built from, but no industry depends on it *running*.

### Where its own gaps are

Parity with grocery is about the *stack*, not the feature set. gas-station
deliberately has no shrinkage, scheduling, or loyalty-ledger models, no seasonal
holiday calendar in its `scenario_engine`, and fewer tables than grocery — those are
scope decisions, not defects. The parity it now has is the build and test surface:

| | grocery | gas-station | support |
|---|---|---|---|
| dev / test / standalone stack | yes | yes | yes (t_14a824f8) |
| generator unit tests | yes | yes | yes |
| API contract tests against a live image | yes | yes (t_a6ecb731) | yes (t_72ed75f4) |
| CI builds + smoke-tests the image | yes | yes (t_a6ecb731) | yes (t_72ed75f4) |
| CI publishes to Docker Hub | yes | yes (t_a6ecb731) | yes (t_72ed75f4) |

### The silent build-time failures, and what now catches them

Most of what used to break gas-station broke *inside* `docker build`, where a green
exit and a running image are not evidence of a correct one. The checkers in `tools/`
each turn one of those into a test failure; they run as part of
`gas-station/generator/tests/test_build_checks.py`:

| Checker | The failure it exists for |
|---------|--------------------------|
| `check_strip_scripts.py` | The strip scripts delete route sections by matching the **banner comment** above them, so a renamed banner silently changes which routes an image serves — while the script still exits 0 and the image still builds. Checks each output imports, and keeps exactly its own routes. |
| `check_schema_grants.sh` | A schema added to `schema.sql` but not to the entrypoint's granted list means the generator dies on its first write with `permission denied for schema X` (t_ac80c514 killed grocery's image this way). Grocery derives the list from the DDL; the check keeps the other two honest. |
| `check_configs.py` | Two copies of one config drift, and the copy that drifts is the one nothing reads — grocery's had fallen 117 lines behind while the published image kept shipping it. There is now **one config per industry**, and a second is a hard failure. |
| `check_api_schema_agreement.py` | A route querying a table no `schema.sql` creates passes the strip check and 500s on a real container. |
| `check_switch_status.sh` | `switch.sh status` reported `none` for the gas-station dev stack, because it looked for a container name no mode creates. |
| `check_workflows.py` | Publish must stay gated on test + integration, and the credential guard must stay ungated — a value-gated guard is the t_44f5663e regression (green publish, nothing published). |

## Streamlit UI Architecture (`base/ui/app.py`)

**Tab reset bug**: `st.tabs` has no `key` param and resets to tab 0 on every full-app rerun. Fix: wrap every tab's content in `@st.fragment` for isolation.

**Fragment pattern** — used in every interactive tab:

```python
with tabN:
    @st.fragment          # add run_every=N for auto-refresh tabs (dashboard, distributions)
    def _tab_name():
        ...               # all tab content here
    _tab_name()
```

**Rules**:
- `st.rerun()` inside a fragment → must be `st.rerun(scope="fragment")`
- Module-level vars needed across fragments (e.g. SCHEMA_TABLES, TABLE_DOCS) assigned **before** `st.tabs(...)`, not inside tab block — fragment functions create local scope
- New tabs: wrap in `@st.fragment` from the start; don't add bare widget code at tab level

**Fragment inventory**: `_dashboard` (run_every=15), `_generator_control`, `_scenarios`, `_promotions`, `_distributions` (run_every=15), `_table_explorer`, `_data_dictionary`
