#!/bin/sh
# =============================================================================
# Verisim Grocery — container health probe
# =============================================================================
# Baked into the image and run by the HEALTHCHECK line in the Dockerfile.
#
# WHY IT IS NOT `pg_isready`: postgres answers "accepting connections" whether or
# not the process that writes to it is alive. A generator that crash-looped on a
# config it would not accept (t_59aff4a9) or on an FK violation (t_f963eeb1) left
# the container reading `up (healthy)` for as long as anyone cared to look, while
# nothing was generated. So the probe asks the question a deploy actually cares
# about, and asks it in the order that makes the answer diagnostic:
#
#   1. is the database there at all?
#   2. has the GENERATOR recorded a tick inside the staleness window?
#   3. has supervisord given up on it? (FATAL/BACKOFF — a precise reason, and a
#      much earlier one than the window in step 2)
#
# All three pass → healthy. Anything else prints WHY to stderr, which
# `docker inspect --format '{{json .State.Health}}'` keeps in the last few log
# entries — the difference between "unhealthy" and "unhealthy because the
# generator is FATAL on an unknown config key".
#
# NOTE for the compose stacks: a `healthcheck:` block in compose.yaml OVERRIDES
# this one entirely. The deploy stack (data-lab/verisim-grocery/compose.yaml) uses
# the same step-2 probe with a 5 minute window; keep the two in step, or the image
# and the deployed stack will disagree about what "healthy" means.
#
# Deliberately-stopped generator (`control.generator_state.mode='stopped'`) reads
# unhealthy here — intended, and the deployed stack's own comment says the same:
# for this image "healthy" means the data is flowing, and a green light on a
# stopped generator is what hid the incident this probe exists for.
set -u

MAX_STALE="${VERISIM_HEALTH_MAX_STALE_SECONDS:-300}"
PSQL="$(command -v psql || echo /usr/lib/postgresql/18/bin/psql)"
PG_ISREADY="$(command -v pg_isready || echo /usr/lib/postgresql/18/bin/pg_isready)"
USER_NAME="${POSTGRES_USER:-verisim}"
DB_NAME="${POSTGRES_DB:-grocery}"

fail() {
    echo "unhealthy: $*" >&2
    exit 1
}

# 1. the database
"$PG_ISREADY" -q -U "$USER_NAME" -d "$DB_NAME" \
    || fail "postgres is not accepting connections for $USER_NAME@$DB_NAME"

# 2. the data flow. `control.generation_stats` gets a row per tick in BOTH modes
#    — realtime writes one per tick_interval_seconds, a backfill one per
#    simulated hour — so a backfilling generator is healthy here.
ticks="$("$PSQL" -U "$USER_NAME" -d "$DB_NAME" -tAc \
    "select count(*) from control.generation_stats
      where recorded_at > now() - interval '$MAX_STALE seconds'" 2>/dev/null)"
[ -n "${ticks:-}" ] || fail "cannot read control.generation_stats (schema not up yet?)"
[ "$ticks" -gt 0 ] \
    || fail "no control.generation_stats row in ${MAX_STALE}s — the generator is not generating"

# 3. supervisor's own verdict. Only available because supervisord.conf now has a
#    unix_http_server; without the socket (an older image) skip rather than lie.
state="unknown"
if [ -S /var/run/supervisor.sock ]; then
    state="$(supervisorctl status generator 2>/dev/null | awk '{print $2}')"
    case "$state" in
        FATAL|BACKOFF)
            fail "supervisor reports generator $state — read /var/log/supervisor/generator.log" ;;
        RUNNING|STARTING)
            ;;
        *)
            [ -n "$state" ] || state="unreadable"
            ;;
    esac
fi

echo "healthy: ${ticks} tick(s) in the last ${MAX_STALE}s, generator ${state}"
