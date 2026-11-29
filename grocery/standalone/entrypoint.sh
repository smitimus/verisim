#!/bin/bash
set -e

PG_DATA=/var/lib/postgresql/data
PG_BIN=/usr/lib/postgresql/18/bin
PG_CTL="$PG_BIN/pg_ctl"
PSQL="$PG_BIN/psql"
INITDB="$PG_BIN/initdb"
MIGRATIONS_DIR=/app/migrations
# Every schema the generator writes to. DERIVED FROM schema.sql, not hand-listed.
#
# It used to be a literal comma list, and adding a schema to schema.sql without adding
# it here meant the entrypoint applied schema.sql as `postgres` and never granted the
# app role on the new schema — so the generator, which connects as that role, died on
# its first write with `permission denied for schema weather` and crash-looped until
# supervisord gave up. CI caught it as a container that never left `stopped` (the
# `weather` covariate, t_2ab1fb0a). Reading the DDL is the whole fix: the list is the
# schemas that exist by construction, so a new one cannot be forgotten.
SCHEMAS=$(grep -oE 'CREATE SCHEMA IF NOT EXISTS [a-z_]+' /app/generator/schema.sql \
          | awk '{print $NF}' | sort -u | paste -sd, -)
echo "[entrypoint] Schemas to grant: $SCHEMAS"

POSTGRES_USER=${POSTGRES_USER:-verisim}
POSTGRES_PASSWORD=${POSTGRES_PASSWORD:-verisim}
POSTGRES_DB=${POSTGRES_DB:-grocery}

# ── Config: seed default if nothing is mounted ───────────────────────────────
# FIRST, before initdb and before any migration, because everything below this
# line writes to the data directory and a config this image refuses makes the
# container useless: it should fail before it can half-set-up a slot.
#
# The file that RUNS is this volume copy, never /app/config.yaml. It is seeded
# from the image exactly once, on a volume that holds no config at all, and is
# never overwritten afterwards: an upgraded image keeps running against whatever
# the previous image (or an operator) last wrote here. That is deliberate — it is
# the operator's handle on a running slot — but it means a stale key written by
# an older or unmerged image survives an upgrade and can make the new image
# refuse to start (t_59aff4a9: a branch wrote `generator.backfill_window_days`
# into test/107's volume and the merged generator crash-looped on it).
if [ ! -f /config/config.yaml ]; then
    echo "[entrypoint] No config mounted — using defaults."
    cp /app/config.yaml /config/config.yaml
fi

# ── Config gate — a rejected document fails the BOOT, by name ────────────────
# The generator validates /config/config.yaml on every load and RAISES on an
# unknown or badly typed key. Under supervisord that is a crash-loop, and after
# five quick retries `generator` goes FATAL: measured on a poisoned volume, the
# container stayed `Up` for as long as you cared to watch it, wrote zero rows and
# told nobody except a traceback in /var/log/supervisor/generator.log. So the
# same validation runs here, before supervisord, and its answer decides whether
# this container starts at all.
#
# Strict is the default because the alternative is a slot that looks up and
# generates nothing. `VERISIM_CONFIG_GATE=warn` is the documented way IN when you
# need the container up (API + DB + UI) to repair the volume it is refusing:
#   docker exec -it <container> sh -c 'vi /config/config.yaml'
#   docker restart <container>          # (from the host)
# or, with the container stopped, from the host:
#   docker run --rm -v <volume>:/config --entrypoint sh <image>
# `<volume>` is the anonymous volume `docker inspect <container>` reports for
# /config — this image declares /config as a VOLUME, so a stack that mounts
# nothing still gets one, and it survives `compose up` recreation.
if [ -x /app/venv/bin/python ]; then
    echo "[entrypoint] Checking /config/config.yaml..."
    if ! /app/venv/bin/python /app/generator/main.py --check-config; then
        if [ "${VERISIM_CONFIG_GATE:-strict}" = "warn" ]; then
            echo "[entrypoint] CONFIG REJECTED (continuing: VERISIM_CONFIG_GATE=warn)." >&2
            echo "[entrypoint] The generator WILL crash-loop on this file. Fix /config/config.yaml." >&2
        else
            echo "[entrypoint] CONFIG REJECTED — refusing to start." >&2
            echo "[entrypoint] The file above is the VOLUME copy, not the one in the image." >&2
            echo "[entrypoint] Repair it, or start with VERISIM_CONFIG_GATE=warn to get a shell." >&2
            exit 1
        fi
    fi
fi

start_pg() {   # $1 = log file
    su -s /bin/bash postgres -c "$PG_CTL start -D $PG_DATA -w -l $1"
}
stop_pg() {
    su -s /bin/bash postgres -c "$PG_CTL stop -D $PG_DATA -m fast"
}

chown -R postgres:postgres "$PG_DATA"

# ── First-run: initialize the data directory ─────────────────────────────────
FIRST_RUN=0
if [ ! -f "$PG_DATA/PG_VERSION" ]; then
    FIRST_RUN=1
    echo "[entrypoint] First run — initializing PostgreSQL..."
    su -s /bin/bash postgres -c \
        "$INITDB -D $PG_DATA --encoding=UTF8 --locale=C.UTF-8 --auth=trust"

    # Allow local connections without password during setup
    echo "host all all 127.0.0.1/32 trust" >> "$PG_DATA/pg_hba.conf"
fi

# ── Setup server: schema on a first run, MIGRATIONS on every run ─────────────
#
# PostgreSQL runs here only for as long as setup needs it; supervisord starts the
# long-lived one afterwards.
#
# The migration block is the missing half of the boot. `schema.sql` is applied
# ONLY when `$PG_DATA/PG_VERSION` is absent, so on every existing data dir a
# schema change in the image reaches nothing at all — and `schema_reconcile` (the
# generator's own pass) only ever ADDS columns/indexes/tables and runs as a role
# that does not own them. A `DROP NOT NULL` therefore had no path to an existing
# volume. `/app/migrations/*.sql` is that path: idempotent files, applied as
# `postgres` (the owner of every relation created here), every boot, in name
# order, with ON_ERROR_STOP so a half-applied schema cannot look healthy.
#
# It fails the boot rather than serving on a schema this image cannot write: a
# container whose generator could not seed its own tables reported `healthy` for
# forty minutes once already (t_66647bbd), and a crash-loop is the honest signal.
echo "[entrypoint] Starting PostgreSQL for schema setup / migrations..."
if ! start_pg /tmp/pg_setup.log; then
    echo "[entrypoint] PostgreSQL did not start for setup — see /tmp/pg_setup.log" >&2
    tail -n 40 /tmp/pg_setup.log >&2 || true
    exit 1
fi

if [ "$FIRST_RUN" = "1" ]; then
    echo "[entrypoint] Creating $POSTGRES_USER role and $POSTGRES_DB database..."
    su -s /bin/bash postgres -c \
        "$PSQL -c \"CREATE ROLE $POSTGRES_USER WITH LOGIN PASSWORD '$POSTGRES_PASSWORD';\""
    su -s /bin/bash postgres -c \
        "$PSQL -c \"CREATE DATABASE $POSTGRES_DB OWNER $POSTGRES_USER;\""

    echo "[entrypoint] Applying schema..."
    su -s /bin/bash postgres -c \
        "$PSQL -d $POSTGRES_DB -f /app/generator/schema.sql"
fi

shopt -s nullglob
migrations=("$MIGRATIONS_DIR"/*.sql)
if [ "${#migrations[@]}" -eq 0 ]; then
    echo "[entrypoint] No migrations found in $MIGRATIONS_DIR"
fi
for migration in "${migrations[@]}"; do
    echo "[entrypoint] Applying migration $(basename "$migration")"
    su -s /bin/bash postgres -c \
        "$PSQL -v ON_ERROR_STOP=1 -d $POSTGRES_DB -f $migration"
done

# Grant the app role on each schema. EVERY boot, not just the first: it is
# idempotent, and it is what gives a schema an image upgrade just added the same
# privileges a fresh bootstrap would have given it (the derivation above only
# helps if the grants actually run again).
for schema in ${SCHEMAS//,/ }; do
    su -s /bin/bash postgres -c \
        "$PSQL -d $POSTGRES_DB -c \"GRANT ALL ON SCHEMA $schema TO $POSTGRES_USER;\""
    su -s /bin/bash postgres -c \
        "$PSQL -d $POSTGRES_DB -c \"GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA $schema TO $POSTGRES_USER;\""
    su -s /bin/bash postgres -c \
        "$PSQL -d $POSTGRES_DB -c \"GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA $schema TO $POSTGRES_USER;\""
    su -s /bin/bash postgres -c \
        "$PSQL -d $POSTGRES_DB -c \"ALTER DEFAULT PRIVILEGES IN SCHEMA $schema GRANT ALL ON TABLES TO $POSTGRES_USER;\""
    su -s /bin/bash postgres -c \
        "$PSQL -d $POSTGRES_DB -c \"ALTER DEFAULT PRIVILEGES IN SCHEMA $schema GRANT ALL ON SEQUENCES TO $POSTGRES_USER;\""
done

# Stop the setup server — supervisord will start it properly
stop_pg
echo "[entrypoint] PostgreSQL setup complete (first_run=$FIRST_RUN, ${#migrations[@]} migration(s))."

# ── PostgreSQL: ensure external connections are allowed ──────────────────────
if ! grep -q "0.0.0.0/0" "$PG_DATA/pg_hba.conf" 2>/dev/null; then
    echo "host all all 0.0.0.0/0 md5" >> "$PG_DATA/pg_hba.conf"
fi

# ── Config seed + gate ─────────────────────────────────────────────────────
# Both already ran, ABOVE, before initdb — a config this image refuses must
# not be able to half-set-up a slot. The volume copy seeded there is the one
# that runs; see the note at the top of this file.

# ── Log directory ────────────────────────────────────────────────────────────
mkdir -p /var/log/supervisor
chown -R postgres:postgres /var/lib/postgresql/data

# ── Hand off to supervisord ──────────────────────────────────────────────────
echo "[entrypoint] Starting supervisord (postgres + generator + api + ui)..."
exec supervisord -c /etc/supervisor/conf.d/supervisord.conf
