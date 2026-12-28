# The self-hosted act runner, and the two things that used to make CI lie

This is the runbook for the CI runner both workflows execute on. It exists because
two failures of the *runner* were repeatedly read as failures of the *code*.

Host: **bench / 108, `192.168.3.8`** — a **40 GB** root volume, shared with a
monitoring stack. The runner is [act](https://github.com/nektos/act) driven by
Gitea's `act_runner`, and **the job runs inside a container** with the host's
`/var/run/docker.sock` bind-mounted into it. That single fact is the cause of the
first failure below.

`AGENTS.md` §"Test Coverage (CI gating)" is the summary; this file is the detail.
(It lives here rather than in `AGENTS.md` because that file is agent-protected and
needs a human-approved edit. If you are a human reading this and the two files
disagree, `AGENTS.md` is the one that is stale — update it from here, t_19eb986e.)

## 1. The runner can run out of disk, and then *your* tests fail

At 98 % full (976 MB free) every `Generator unit tests + coverage gate` job on this
runner died with `OSError: [Errno 28] No space left on device` — a red gate that had
nothing to do with the commit under test (t_cbb3b8dc). What filled it: every push
built a ~1 GB grocery image and a ~1 GB gas-station image tagged by commit SHA, plus
a per-run `buildx_buildkit_builder-<uuid>` container and its multi-GB `_state`
volume. Nothing pruned any of it for six weeks.

Infra now prunes the runner every 3 hours (`admin/infra`
`scripts/ci-runner-prune.sh`: keeps the newest image per repo, drops anything older
than 45 minutes, never touches `runner-images`, no-ops during a live job) and the host
is on the disk watchdog at 80 %. That is the safety net, not the fix — and on its own
it was not enough: see §1a (t_66c9f612), where two image builds on one push did not fit
inside one prune interval at all.

The fix is in the workflows:

* **`integration` runs on pushes only — `main` and `v*` tags, never a pull request.**
  A card branch typically pushes several times per PR, and each of those runs paid
  ~1 GB of image plus multi-GB builder state on the volume the blocking `test` job
  needs. `publish` builds its own image anyway, so a PR build produced an artifact
  nobody consumed. Gitea PRs are squash-merged, so every merge still runs the image
  on `main`, and `publish` needs both `test` and `integration` — a broken image
  cannot be released. What is given up is pre-merge feedback on image-level
  breakage; it now appears as a red `main` minutes after the merge.
* **`load: true` instead of `outputs: type=docker,dest=/tmp/image.tar` + `docker load`.**
  The tar was a second full copy of the image, inside the job container's writable
  layer on the runner's root. buildx's docker exporter loads straight into the daemon.
* **The PG data dir is an anonymous volume** (`-v /var/lib/postgresql/data`), so
  `--rm` deletes it with the container. The old bind mount to `/tmp/verisim_data`
  survived the job and left a half-initialised data dir (and hundreds of MB) behind
  for the next run to trip over.

A second runner, or a separate buildx cache, was considered and rejected: there is one
volume, so a second cache directory on it is the same 40 GB, and a second runner is a
new host to keep rather than disk saved.

### 1a. Two image builds in one push window (t_66c9f612)

The 3-hourly prune is a backstop, not a budget, and on 2026-11-15 the budget was
exceeded: **ten pushes in three hours** — each loading a ~1 GB grocery image *and* a
~1 GB gas-station image plus a builder — against a cron that ran once per three hours.
Run 243 proved it: the grocery job built, smoke-tested and published normally, and the
gas-station job on the same push then died **at its buildx export**, twice, inside one
prune interval:

```
run 243 / job 635  #23 ERROR: write .../pyarrow/libarrow_substrait.so.2600: no space left
run 243 / job 641  #23 ERROR: write /blobs/sha256/c96992ef…: no space left
```

The job never reached its smoke test or its API contract suite, and
`Push gas-station image to Docker Hub` (`needs: integration`) was **skipped** — so the
published image quietly fell behind `main` and the only visible symptom was a red build.

Measured on the volume when the card was worked:

| what | size |
|---|---|
| used / free on the 40 G root | 35 G / **2.4 G** |
| `smiti/verisim-*` image tags (25 of them) | 20.4 G, **15.4 G reclaimable** |
| orphaned anonymous volumes (torn-down smoke tests) | 916 M + 899 M + 224 M |
| `buildx_buildkit_*_state` volumes | 1.3 G mid-build, 18 M stale |

The fix is in the workflows, because the cron cannot be fast enough to make a *second*
build in the same window safe — it would have to run between the two jobs:

* **`Reclaim runner disk` runs before `setup-buildx` in every image job** — both
  `integration` jobs and both `publish` jobs — via
  `.github/scripts/reclaim-runner-disk.sh before`. It removes only what the next build
  rebuilds: superseded `smiti/verisim-*` tags (newest kept per repo, anything
  container-referenced kept), orphaned builder state volumes, builder containers older
  than 30 minutes, dangling images, and **anonymous volumes nobody references** — the
  postgres data dirs a killed smoke test leaves behind. It refuses to touch
  `docker.gitea.com/runner-images` (the runner has `force_pull: false`), the monitoring
  pane's named volumes/images, and never runs `image prune -a` or `system prune`.
* **It fails up front, as a runner condition**, if the volume is still below
  `RECLAIM_FLOOR_GB` (default 5) after reclaiming — `::error title=CI runner out of
  disk` naming bench/108, instead of an ENOSPC 30 seconds later in the build that reads
  as a fault in the commit.
* **The teardown is `docker rm -fv`**, not `rm -f`: the smoke container's data dir is an
  anonymous volume, so a plain `rm -f` left ~900 MB on the volume on every torn-down run
  (that is where the 916 M / 899 M volumes came from).
* **`Reclaim runner disk after the job`** (`if: always()`) removes the image this job
  loaded and the builder buildx created for it, so the job that runs next in the same
  push window starts on the disk the last one started on.

Measured result of one reclaim pass on the volume: **35 G → 18 G used, 2.4 G → 20 G
free** (24 image tags, 2.1 G of orphaned anonymous volumes, and one stale builder
removed; 249 MB of dangling layers included).

`tools/check_workflows.py` now fails the build if any job sets up buildx without
reclaiming first, if the teardown drops `-v`, or if the integration job has no
`if: always()` reclaim — with the negative cases in
`gas-station/generator/tests/test_build_checks.py`. The script's own rules and refusals
are exercised offline by `.github/scripts/reclaim-runner-disk-tests.sh` (25 assertions,
stub `docker`/`df`).


## 2. `localhost` inside the job is the job, not the published container

The `Smoke test` step starts the image with `docker run -d -p 8010:8000 …` and then
curls the API. On a GitHub-hosted runner that is correct: the job runs on the VM, so
the publish lands on the same loopback the step talks to.

Here it is not. The job runs **in a container on its own per-job bridge network**
(the cleanup line in a job log names it:
`GITEA-ACTIONS-TASK-<n>-WORKFLOW-…-JOB-…-network`), and it drives the **host** daemon
through the mounted socket. So `-p 8010:8000` publishes on **bench's** loopback, and
`localhost:8010` from inside the job is the job container itself, where nothing
listens.

Measured 2026-11-15 on a job-shaped container, against a sibling actually serving:

| probe from the job container | result |
|---|---|
| `localhost:<port>` (published sibling) | **connection refused**, every time |
| `<bridge gateway>:<port>` (published sibling) | 200 |
| sibling on the job network, by name or by IP | 200 |
| sibling with `--network container:<job>` + `127.0.0.1:8000` | 200 |

The symptom was a red `Smoke test` that burned its whole 180 s budget while
supervisord reported all four processes RUNNING — and `Build image` / `Load image`
had already succeeded. The image was fine; the address was wrong. (Note: a note
saying this job was "permanently red at Build image / Load image" was itself a
by-product of the disk-full runner — both steps succeed.)

### What the smoke step does now

1. Work out whether the job is itself a container: `docker inspect` on `/etc/hostname`,
   `$HOSTNAME`, and the container id in `/proc/self/mountinfo` — first one that
   resolves wins.
2. **Container:** run the image with `--network container:<self>`, so it shares the
   job's network namespace. The API is `http://127.0.0.1:8000`; nothing is published,
   so no host firewall rule and no DNS can get in the way.
   **Host:** publish as before, and also probe the default gateway and
   `host.docker.internal`, because that is the shape of a future runner that defeats
   detection.
3. Whichever candidate answers 200 is exported for the rest of the job:
   `VERISIM_API_BASE_URL` (grocery) / `VERISIM_GAS_API_BASE_URL` (gas-station, the
   name its `api/tests/conftest.py` reads). The backfill wait and the API contract
   suite read that variable. **Do not hard-code an address in a later step** — the
   old `localhost:8010` in the backfill wait would have failed one step after the
   smoke test was fixed.

`tools/check_workflows.py` fails the build on all three regressions: `integration`
without an `if:` naming `pull_request`, an integration step whose `run:` contains
`http://localhost:`, and `outputs: type=docker,dest=…`. The negative cases live in
`gas-station/generator/tests/test_build_checks.py`, so a checker that stops checking
is itself a red test.


## 3. The Python 3.11 toolchain: fail at setup, not in pip (t_e5f25a7c)

The runner image (`docker.gitea.com/runner-images:ubuntu-latest`) ships **only the
system Python 3.12**, and it is PEP 668 "externally managed". `actions/setup-python@v5`
normally downloads CPython 3.11 from
`github.com/actions/python-versions`; on this act runner a failed download did **not**
error the step — it silently left the system 3.12 as `python`, and the next step's
`pip install` was the first thing to notice:

```
::group::Run pip install pytest pytest-cov httpx …
error: externally-managed-environment
… See /usr/share/doc/python3.12/README.venv for more information.
```

That is run 711 / job 1914: red in **4 seconds with no test collected**, and an error
that blamed `pip` for a *toolchain* problem. Re-running the push (attempts 2 and 3)
went green, which is how the flake was worked around, not fixed.

Two things now prevent that shape: the setup gate below, and `tools/check_workflows.py`,
which fails the build if any of it is removed.

* **Every Python job runs `bash .github/scripts/setup-python311.sh`.** It asserts
  `python --version` is `Python 3.11.*`; if it is not, the step fails with
  `::error title=Python 3.11 unavailable::…` naming the interpreter and calling it a
  RUNNER/SETUP failure, then builds `.venv`. Every later `pip install` / `pytest` /
  `python tools/…` call uses `.venv/bin/python`, so the system interpreter's PEP 668
  lock can never be the first error and its packages are never touched. No
  `--break-system-packages` anywhere (the checker refuses it by name).
  The script also appends `.venv/bin` to `$GITHUB_PATH`, so **bare `python`/`python3`
  in every later step resolve to the venv** — not just the call sites that spell out
  `.venv/bin/python`. That matters for subprocesses: `reconciliation-tests.sh` and
  `credential-gate-tests.sh` shell out to `python3` and import PyYAML, and with the
  deps installed only inside the venv they died on `ModuleNotFoundError: yaml` and
  reported seven workflow claims as broken (job 1944, the first cut of this fix).
  `check_workflows.py` therefore also refuses a gate script without the
  `$GITHUB_PATH` export, and one without an `::error::` annotation.
* **Pre-seeding the interpreter does NOT work on this runner build — measured, don't
  retry.** The idea was to keep CPython 3.11 at `RUNNER_TOOL_CACHE` so `setup-python`
  resolves it locally and the job never touches github.com. Two mechanisms look right
  in the docs and neither produced a mount on the job container on gitea-runner
  **v4.1.0**:

  ```yaml
  # 1. a bind mount from config.yaml
  container:
    options: "--volume /opt/gitea-runner/hostedtoolcache:/opt/hostedtoolcache"
    valid_volumes:
      - /opt/gitea-runner/hostedtoolcache
  # 2. the first-class switch
  runner:
    tool_cache_mode: shared          # capacity is 1, so sharing is safe
  ```

  Evidence: `docker inspect` on the job container shows only the docker socket,
  `/var/run/act` and `/workspace` — no `/opt/hostedtoolcache` — and the job still
  logs `Download from https://github.com/actions/python-versions/…` (jobs 1953 with
  `valid_volumes: []`, 1962 with both keys, 1980 with `tool_cache_mode: shared`).
  Both keys **parse** (`gitea-runner config get container.options` echoes the value),
  so there is no error to read: the mount is simply dropped, silently, in both
  modes. The seeded tree is left on the host at
  `/opt/gitea-runner/hostedtoolcache/Python/3.11.18/{x64,x64.complete}` — if a future
  runner build does mount `RUNNER_TOOL_CACHE`, pointing it there is all that is
  needed and nothing in the workflows changes.

  What that means in practice: **the gate is the fix, not the cache.** Every job still
  downloads 3.11 from github.com once (that is what `check-latest: false` keeps it to
  — no tag-list lookup and no re-download when the version is already in the job's
  cache); when the download is unavailable, the setup step fails by name instead of
  letting `pip` blame PEP 668.

Restarting `gitea-runner` is only needed for a **config** change. Check
`docker ps` for a running `GITEA-ACTIONS-…` job before restarting: `capacity: 1`, so a
restart kills whatever is in flight.


`gas-station/generator/tests/test_build_checks.py` pins both halves: it plants a bare
`pip install`, a bare `python -m pytest`, a `--break-system-packages`, a dropped gate
step and a non-`3.11` pin and requires the checker to fail on each; and it runs the
gate script against a `python` shim that answers `Python 3.12.3` and requires the
`::error::` that names 3.11.

## 4. Two hosts run these workflows; GitHub is the only publisher (t_e9b274b6, t_823eb90c)

The same three workflows run on **two** hosts, and **only GitHub publishes images**:

| host | repo | holds `DOCKER_*`? | a release push |
|---|---|---|---|
| the internal source (Gitea) — **tests only** | `admin/verisim` | no (stale unused secrets) | **holds** with a notice (`publish=false`) |
| GitHub — **the only image publisher** | `smitimus/verisim` | yes | **publishes** (or fails loudly) |

Before this split, every release push left the internal host's `main` red at
`Require Docker Hub credentials` — a correct refusal in the wrong place, because that host
will never hold the Hub credential. Measured twice: run 329 / job 867 (`6c38d36`,
1.3.6) and run 358 / job 947 (`e760070`, 1.3.7), both `publish=true` from the gate and
then `::error::Missing publish credential`, while the same commit published green from
the mirror. gas-station's publish job (jobs 864 and 944) failed identically.

Chris's decision on t_9892b9f2 (2026-12-28, option 1) settled the host question:
**GitHub stays the publishing host — Gitea's publish path is retired** (t_823eb90c).
Gitea (`admin/verisim`) runs tests only; it cannot publish whatever its repository
variables say.

`publish-gate.sh` decides release **and** host, and prints both on every run:

```
publish-gate: host=<server URL> publishing_host=false PUBLISH_HERE=<unset>
publish-gate: publish=false reason=VERSION 1.3.7 -> 1.3.8 in this push — this host is tests-only; GitHub (smitimus/verisim) is the only image publisher and builds and pushes the image …
```

* `PUBLISH_HERE` (repository **variable**) is **hold-only**: `false` forbids a publish
  on any host. `true` is not an escape hatch — only `github.com` publishes, so on every
  other identified host the gate prints `PUBLISH_HERE=true IGNORED` and still HOLDS
  (`publish=false`, `publishes_elsewhere=true`). Unset means "GitHub publishes":
  anything that is not `github.com` holds. An unidentified host (no server URL at all)
  still **publishes**, so a missing signal can never turn a release into a green no-op
  (t_44f5663e's class).
* The credential guard is untouched. On the publishing host an absent credential still
  fails the run, by name — that half is what keeps a green publish from publishing
  nothing.

The gate's own self-test (`publish-gate-tests.sh`) asserts both directions plus the
lifecycle case that runs on the host it is actually executing on, and
`tools/check_workflows.py` fails the blocking `test` job if the gate stops receiving
`PUBLISH_HERE`, if the notice step disappears or stops naming GitHub as the only
publisher, if a step invites `PUBLISH_HERE=true`, or if the "not a release" notice
starts firing on a held release too (two contradictory lines about one push).


