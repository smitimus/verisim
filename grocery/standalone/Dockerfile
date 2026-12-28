# =============================================================================
# Verisim Grocery — Standalone Image
# =============================================================================
# All-in-one container: PostgreSQL 18 + FastAPI + Streamlit + Generator.
# Managed by supervisord. Build context: the repo root.
#
# Build (from the repo root):
#   docker build --platform linux/amd64 \
#     -t smiti/verisim-grocery:latest \
#     -f grocery/standalone/Dockerfile \
#     .
#
# Or use the publish helper from the repo root (builds, then pushes):
#   bash build-and-push.sh grocery [<version>]
#
# Run:
#   docker run -d \
#     -p 8010:8000 -p 8501:8501 -p 5499:5432 \
#     -v verisim_data:/var/lib/postgresql/data \
#     [-e POSTGRES_USER=verisim] \
#     [-e POSTGRES_PASSWORD=verisim] \
#     [-e POSTGRES_DB=grocery] \
#     smiti/verisim-grocery:latest
# =============================================================================

# ── Stage 1: Python dependencies ─────────────────────────────────────────────
FROM python:3.11-slim AS deps

WORKDIR /build
COPY grocery/standalone/requirements.txt .
RUN python -m venv /app/venv \
 # upgrade setuptools too: the venv's ensurepip ships an old one whose vendored
 # jaraco.context 5.3.0 / wheel 0.45.1 carry fixable Trivy HIGHs (t_bdfbdb9e)
 && /app/venv/bin/pip install --no-cache-dir --upgrade pip setuptools \
 && /app/venv/bin/pip install --no-cache-dir -r requirements.txt


# ── Final image ───────────────────────────────────────────────────────────────
FROM python:3.11-slim

LABEL org.opencontainers.image.title="Verisim Grocery" \
      org.opencontainers.image.description="Grocery retail mock data generator — PostgreSQL + API + UI + Generator" \
      org.opencontainers.image.source="https://github.com/smiti/verisim-grocery"

# Install PostgreSQL 18 from the official PGDG apt repository + supervisor
#
# The key is FETCHED TO A FILE and verified before it is trusted, instead of being
# piped straight into gpg. A single truncated TLS read (`curl: (56) … unexpected
# eof while reading`, seen at 187 s into an otherwise healthy build) used to leave
# an empty keyring and fail the build on `gpg: no valid OpenPGP data found`, which
# is the integration flake on t_a96f7f37. Two changes:
#
#   * `--retry-all-errors` — curl's default retry set does not cover a connection
#     that dies mid-body with (56), which is exactly this failure; and
#   * `gpg --show-keys` on the result, so a bad keyring fails HERE, by name, rather
#     than as a confusing `apt-get update` signature error two layers down.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
    gnupg curl ca-certificates lsb-release supervisor locales \
 && echo "en_US.UTF-8 UTF-8" >> /etc/locale.gen \
 && locale-gen \
 && curl -fsSL --retry 5 --retry-all-errors --retry-delay 2 \
    -o /tmp/pgdg.asc https://www.postgresql.org/media/keys/ACCC4CF8.asc \
 && gpg --dearmor -o /usr/share/keyrings/pgdg.gpg /tmp/pgdg.asc \
 && gpg --show-keys /usr/share/keyrings/pgdg.gpg > /dev/null \
 && rm -f /tmp/pgdg.asc \
 && echo "deb [signed-by=/usr/share/keyrings/pgdg.gpg] \
    https://apt.postgresql.org/pub/repos/apt $(lsb_release -cs)-pgdg main" \
    > /etc/apt/sources.list.d/pgdg.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends postgresql-18 \
 && rm -rf /var/lib/apt/lists/*

# Python venv from stage 1
COPY --from=deps /app/venv /app/venv
ENV PATH="/app/venv/bin:$PATH"

# ── UI ────────────────────────────────────────────────────────────────────────
COPY base/ui/app.py /app/ui/app.py
# scenario_badges.py is imported by app.py at runtime; without this copy the UI
# dies at import in every image (t_3cb838fe).
COPY base/ui/scenario_badges.py /app/ui/scenario_badges.py

# ── Generator ─────────────────────────────────────────────────────────────────
COPY grocery/generator/ /app/generator/

# ── Default config (overridable by volume mount at /config/config.yaml) ──────
# The product's config.yaml, copied verbatim — see gas-station/standalone/Dockerfile
# for why there is exactly one of it (t_a6ecb731).
COPY grocery/config.yaml /app/config.yaml

# ── supervisord + entrypoint ──────────────────────────────────────────────────
COPY grocery/standalone/supervisord.conf /etc/supervisor/conf.d/supervisord.conf
COPY grocery/standalone/entrypoint.sh /entrypoint.sh
COPY grocery/standalone/healthcheck.sh /usr/local/bin/verisim-healthcheck
RUN chmod +x /entrypoint.sh /usr/local/bin/verisim-healthcheck

# ── Boot-time migrations ──────────────────────────────────────────────────────
# Applied by entrypoint.sh on EVERY boot, as postgres, in name order. The
# directory must exist in the image even when it is empty: the entrypoint globs
# it, and a COPY would otherwise be a build-time surprise rather than a log line.
# See the header comment in entrypoint.sh for why `schema.sql` alone cannot
# reach an existing data dir.
COPY grocery/standalone/migrations/ /app/migrations/

# ── API: strip gas-station routes at build time ───────────────────────────────
COPY grocery/standalone/strip_gas_station.py /tmp/strip_gas_station.py
COPY base/api/main.py /tmp/api_src.py
# base/api/main.py imports csv_export and generator_reset as siblings in its own directory,
# so the build has to place them beside the stripped main.py or uvicorn fails to import the
# app at startup (`ModuleNotFoundError: csv_export` -> api exited 3).
COPY base/api/csv_export.py /tmp/csv_export.py
COPY base/api/generator_reset.py /tmp/generator_reset.py
RUN mkdir -p /app/api \
 && python /tmp/strip_gas_station.py /tmp/api_src.py /app/api/main.py \
 && mv /tmp/csv_export.py /tmp/generator_reset.py /app/api/ \
 && rm /tmp/strip_gas_station.py /tmp/api_src.py

# ── Postgres directories ──────────────────────────────────────────────────────
RUN mkdir -p /var/lib/postgresql/data /config /var/log/supervisor \
 && chown -R postgres:postgres /var/lib/postgresql/data

VOLUME ["/var/lib/postgresql/data", "/config"]

ENV POSTGRES_USER=verisim \
    POSTGRES_PASSWORD=verisim \
    POSTGRES_DB=grocery

# API: 8000   UI: 8501   PostgreSQL: 5432
EXPOSE 8000 8501 5432

# ── Health ────────────────────────────────────────────────────────────────────
# Baked in so a plain `docker run` (which is what build-and-push.sh and the
# quick-start comments above document) has a health signal at all: this image
# carried NO HEALTHCHECK until t_59aff4a9, so `docker run` without the compose
# stack reported `Up` no matter what the generator did.
#
# The probe is grocery/standalone/healthcheck.sh — database reachable, a
# generation_stats row inside the window, and supervisor not reporting the
# generator FATAL. A `healthcheck:` block in compose.yaml OVERRIDES this one;
# the deployed stack's own probe is the same step-2 question with the same 5
# minute window, so the two agree about what healthy means.
#
# 5 minutes is 10 ticks of margin at tick_interval_seconds: 30. If that interval
# is ever raised, raise VERISIM_HEALTH_MAX_STALE_SECONDS with it or a
# slow-but-alive generator flaps.
ENV VERISIM_HEALTH_MAX_STALE_SECONDS=300
HEALTHCHECK --interval=30s --timeout=10s --retries=4 --start-period=180s \
    CMD ["/usr/local/bin/verisim-healthcheck"]

ENTRYPOINT ["/entrypoint.sh"]
