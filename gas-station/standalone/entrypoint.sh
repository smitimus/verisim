#!/bin/bash
set -e

PG_DATA=/var/lib/postgresql/data
PG_BIN=/usr/lib/postgresql/18/bin
PG_CTL="$PG_BIN/pg_ctl"
PSQL="$PG_BIN/psql"
INITDB="$PG_BIN/initdb"
SCHEMAS="hr,pos,fuel,inv,control"

POSTGRES_USER=${POSTGRES_USER:-verisim}
POSTGRES_PASSWORD=${POSTGRES_PASSWORD:-verisim}
POSTGRES_DB=${POSTGRES_DB:-gas_station}

# ── Config: seed default if nothing is mounted, then GATE the boot ────────────
# FIRST, before initdb and before any schema work, because everything below this
# line writes to the data directory and a config this image refuses makes the
# container useless: it should fail before it can half-set-up a slot (parity with
# grocery, t_59aff4a9 / t_03d2f5c1).
#
# The file that RUNS is this volume copy, never /app/config.yaml. It is seeded
# from the image exactly once, on a volume that holds no config at all, and is
# never overwritten afterwards: an upgraded image keeps running against whatever
# the previous image (or an operator) last wrote here. That is deliberate — it is
# the operator's handle on a running slot — but it means a stale key written by
# an older or unmerged image survives an upgrade.
if [ ! -f /config/config.yaml ]; then
    echo "[entrypoint] No config mounted — using defaults."
    cp /app/config.yaml /config/config.yaml
fi

# ── Config gate — a rejected document fails the BOOT, by name ────────────────
# The generator validates /config/config.yaml on every load and RAISES on an
# unknown or badly typed key. Under supervisord that is a crash-loop: after five
# quick retries `generator` goes FATAL and the container stays `Up`, writing zero
# rows, telling nobody except a traceback in /var/log/supervisor/generator.log.
# So the same validation runs here, before supervisord, and its answer decides
# whether this container starts at all.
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

# ── First-run: initialize PostgreSQL data directory ──────────────────────────
if [ ! -f "$PG_DATA/PG_VERSION" ]; then
    echo "[entrypoint] First run — initializing PostgreSQL..."
    chown -R postgres:postgres "$PG_DATA"
    su -s /bin/bash postgres -c \
        "$INITDB -D $PG_DATA --encoding=UTF8 --locale=C.UTF-8 --auth=trust"

    # Allow local connections without password during setup
    echo "host all all 127.0.0.1/32 trust" >> "$PG_DATA/pg_hba.conf"

    # Start postgres temporarily for database setup
    su -s /bin/bash postgres -c \
        "$PG_CTL start -D $PG_DATA -w -l /tmp/pg_setup.log"

    echo "[entrypoint] Creating $POSTGRES_USER role and $POSTGRES_DB database..."
    su -s /bin/bash postgres -c \
        "$PSQL -c \"CREATE ROLE $POSTGRES_USER WITH LOGIN PASSWORD '$POSTGRES_PASSWORD';\""
    su -s /bin/bash postgres -c \
        "$PSQL -c \"CREATE DATABASE $POSTGRES_DB OWNER $POSTGRES_USER;\""

    echo "[entrypoint] Applying schema..."
    su -s /bin/bash postgres -c \
        "$PSQL -d $POSTGRES_DB -f /app/generator/schema.sql"

    # Grant all on each schema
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

    # Stop postgres — supervisord will start it properly
    su -s /bin/bash postgres -c "$PG_CTL stop -D $PG_DATA -m fast"
    echo "[entrypoint] PostgreSQL initialization complete."
fi

# ── PostgreSQL: ensure external connections are allowed ──────────────────────
if ! grep -q "0.0.0.0/0" "$PG_DATA/pg_hba.conf" 2>/dev/null; then
    echo "host all all 0.0.0.0/0 md5" >> "$PG_DATA/pg_hba.conf"
fi

# ── Config seed + gate ───────────────────────────────────────────────────────
# Both already ran, ABOVE, before initdb — a config this image refuses must not
# be able to half-set-up a slot. The volume copy seeded there is the one that
# runs; see the note at the top of this file.

# ── Log directory ────────────────────────────────────────────────────────────
mkdir -p /var/log/supervisor
chown -R postgres:postgres /var/lib/postgresql/data

# ── Hand off to supervisord ──────────────────────────────────────────────────
echo "[entrypoint] Starting supervisord (postgres + generator + api + ui)..."
exec supervisord -c /etc/supervisor/conf.d/supervisord.conf
