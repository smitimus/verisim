#!/usr/bin/env python3
"""The from-source dev stack's generator probe — "is data flowing?", not "is postgres up".

WHY THIS EXISTS (t_68838050)
    In dev mode (`./switch.sh dev`) the generator service declared no probe at all, so a
    generator that crash-looped or wedged printed `Up` with *no* health annotation while
    nothing was generated — the same lie t_59aff4a9 / t_03d2f5c1 / t_709508da chased in the
    standalone image, one layer over. The postgres service in the same stack IS probed
    (`pg_isready`), which makes the stack look covered; it covers the wrong process —
    postgres answers "accepting connections" whether or not anything writes to it.

    The standalone probe (`<industry>/standalone/healthcheck.sh`) cannot be reused here, and
    that is the whole reason this is a file instead of a one-line `healthcheck:` in compose:

      * it reads /var/run/supervisor.sock for supervisor's FATAL/BACKOFF verdict, and the dev
        container runs a bare `python main.py` — there is no supervisord to ask;
      * it assumes a local postgres, and in dev the DB is the `*-dev-postgres` service;
      * it shells out to `psql`, which `python:3.11-slim` (the dev base image) does not have.

    So this asks the same question with the driver the generator itself uses — psycopg2 —
    against the stack's postgres: has `control.generation_stats` taken a row inside the
    staleness window? That table gets a row per realtime tick and one per simulated day/hour
    while backfilling, so a backfilling generator is healthy here. The default window is
    300 s = ten ticks at the shipped `tick_interval_seconds: 30`.

    A generator deliberately stopped through the API (`POST /{industry}/generator/stop` sets
    `control.generator_state.mode='stopped'`) reads unhealthy, on purpose: for this stack
    "healthy" means the data is flowing, and a green light on a stopped generator is exactly
    what hid the incident this probe exists for.

USAGE
    Declared per service in each `<industry>/compose.yaml`:

        test: ["CMD", "python", "/app/dev_healthcheck.py"]

    Reads the container's own environment — the same POSTGRES_* variables the generator
    reads — plus `VERISIM_HEALTH_MAX_STALE_SECONDS` (default 300, deliberately the same name
    the standalone probe uses, so one value widens both). Exit 0 healthy / 1 unhealthy, with
    the reason on stderr, which `docker inspect --format '{{json .State.Health}}'` keeps as
    the last few log entries: the difference between "unhealthy" and "unhealthy because the
    generator stopped writing 4 minutes ago".

    The three copies (grocery / gas-station / support) are BYTE-IDENTICAL on purpose: the
    database name comes from the environment, so nothing here is industry-specific.
    `tools/check_compose_health_probe.py` fails the build if they drift or if a dev stack
    loses its probe.
"""
from __future__ import annotations

import os
import sys

DEFAULT_MAX_STALE_SECONDS = 300

# One row per realtime tick, one per simulated day/hour while backfilling — the same
# question the standalone probe asks, with the window passed as a parameter so it stays
# a number rather than string-formatted SQL.
STALE_SQL = (
    "select count(*) from control.generation_stats "
    "where recorded_at > now() - interval '%s seconds'"
)


def max_stale_seconds(env=None):
    """The staleness window in seconds, from `VERISIM_HEALTH_MAX_STALE_SECONDS`.

    A junk value raises rather than falling back: a probe whose window silently became a
    default is a probe nobody can reason about, and this is a dev stack where the fix is one
    variable away. `main()` turns the error into a named unhealthy.
    """
    env = os.environ if env is None else env
    raw = (env.get('VERISIM_HEALTH_MAX_STALE_SECONDS') or '').strip()
    if not raw:
        return DEFAULT_MAX_STALE_SECONDS
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(
            f"VERISIM_HEALTH_MAX_STALE_SECONDS={raw!r} is not an integer") from None
    if value <= 0:
        raise ValueError(
            f"VERISIM_HEALTH_MAX_STALE_SECONDS={value} must be positive")
    return value


def connection_params(env=None):
    """The generator's own environment → psycopg2 kwargs.

    Deliberately the SAME variables `config.load_config()` reads: a probe that connected
    somewhere else could be green while the generator cannot reach its database at all.
    `POSTGRES_DB` has no useful default — psycopg2 would quietly connect to a database named
    after the user — so an unset value is reported by the caller instead of guessed at.
    """
    env = os.environ if env is None else env
    raw_port = (env.get('POSTGRES_PORT') or '5432').strip()
    try:
        port = int(raw_port)
    except ValueError:
        raise ValueError(f"POSTGRES_PORT={raw_port!r} is not an integer") from None

    params = {
        'host': env.get('POSTGRES_HOST') or 'localhost',
        'port': port,
        'user': env.get('POSTGRES_USER') or 'verisim',
        'dbname': env.get('POSTGRES_DB') or '',
        # The healthcheck's own timeout is 10 s; fail well inside it so a hung socket
        # reads as "unhealthy" rather than as a killed probe.
        'connect_timeout': 5,
    }
    password = env.get('POSTGRES_PASSWORD')
    if password:
        params['password'] = password
    return params


def check(connect, env=None):
    """One probe run: `(ok, message)`. `connect` is injectable so this is testable.

    Every failure path returns a message naming what was asked and what happened; none of
    them raise, because a probe that dies with a traceback says less than one that says
    "postgres is not reachable at verisim-grocery-dev-postgres:5432".
    """
    try:
        params = connection_params(env)
        window = max_stale_seconds(env)
    except ValueError as exc:
        return False, str(exc)

    where = f"{params['host']}:{params['port']}/{params['dbname'] or '?'} as {params['user']}"
    if not params['dbname']:
        return False, ("POSTGRES_DB is not set — cannot ask the generator's database "
                       "whether it is generating")

    try:
        conn = connect(**params)
    except Exception as exc:                                    # noqa: BLE001 — any driver error
        return False, (f"postgres is not reachable at {where} "
                       f"({type(exc).__name__}: {exc})")

    try:
        with conn.cursor() as cur:
            cur.execute(STALE_SQL, (window,))
            row = cur.fetchone()
    except Exception as exc:                                    # noqa: BLE001 — reported, not raised
        return False, (f"cannot read control.generation_stats at {where} "
                       f"({type(exc).__name__}: {exc}) — schema not up yet?")
    finally:
        try:
            conn.close()
        except Exception:                                       # noqa: BLE001 — a failed close is not the answer
            pass

    ticks = int(row[0]) if row and row[0] is not None else 0
    if ticks <= 0:
        return False, (f"no control.generation_stats row in {window}s — "
                       f"the generator is not generating ({where})")
    return True, f"{ticks} tick(s) in the last {window}s ({where})"


def main(connect=None):
    """Exit-code wrapper: 0 healthy, 1 unhealthy, reason on the matching stream."""
    if connect is None:
        import psycopg2           # imported here so --help and the tests need no driver
        connect = psycopg2.connect
    ok, message = check(connect)
    print(f"{'healthy' if ok else 'unhealthy'}: {message}",
          file=sys.stdout if ok else sys.stderr)
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main())
