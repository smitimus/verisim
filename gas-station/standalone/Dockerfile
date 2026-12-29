# =============================================================================
# Verisim Gas Station — Standalone Image
# =============================================================================
# All-in-one container: PostgreSQL 18 + FastAPI + Streamlit + Generator.
# Managed by supervisord. Build context: the repo root.
#
# Build (from the repo root):
#   docker build --platform linux/amd64 \
#     -t smiti/verisim-gas-station:latest \
#     -f gas-station/standalone/Dockerfile \
#     .
#
# Or use the publish helper from the repo root (builds, then pushes):
#   bash build-and-push.sh gas-station [<version>]
#
# Run:
#   docker run -d \
#     -p 8011:8000 -p 8502:8501 -p 5500:5432 \
#     -v verisim_gas_data:/var/lib/postgresql/data \
#     [-e POSTGRES_USER=verisim] \
#     [-e POSTGRES_PASSWORD=verisim] \
#     [-e POSTGRES_DB=gas_station] \
#     smiti/verisim-gas-station:latest
# =============================================================================

# ── Stage 1: Python dependencies ─────────────────────────────────────────────
FROM python:3.11-slim AS deps

# Image size (t_1440eff1): `--no-compile` plus a prune of what pip leaves behind.
# 194 MB of .pyc and 51 MB of dependency test suites were shipping in the published
# image, neither of which any runtime path reads; Python recompiles lazily. pip
# itself goes too — the venv is a runtime artifact, not an install target.
# setuptools STAYS (lazy pkg_resources imports). Verified: the four runtime
# programs boot healthy out of the pruned venv.
WORKDIR /build
COPY gas-station/standalone/requirements.txt .
RUN python -m venv /app/venv \
 # upgrade setuptools too: the venv's ensurepip ships an old one whose vendored
 # jaraco.context 5.3.0 / wheel 0.45.1 carry fixable Trivy HIGHs (t_bdfbdb9e)
 && /app/venv/bin/pip install --no-cache-dir --upgrade pip setuptools \
 && /app/venv/bin/pip install --no-cache-dir --no-compile -r requirements.txt \
 && find /app/venv -name '__pycache__' -type d -prune -exec rm -rf {} + \
 && find /app/venv/lib/python3.11/site-packages -maxdepth 2 -type d \
        \( -name tests -o -name test \) -prune -exec rm -rf {} + \
 && rm -rf /app/venv/lib/python3.11/site-packages/pip \
           /app/venv/bin/pip /app/venv/bin/pip3 /app/venv/bin/pip3.11


# ── Final image ───────────────────────────────────────────────────────────────
FROM python:3.11-slim

LABEL org.opencontainers.image.title="Verisim Gas Station" \
      org.opencontainers.image.description="Gas station / convenience store mock data generator — PostgreSQL + API + UI + Generator" \
      org.opencontainers.image.source="https://github.com/smiti/verisim"

# Install PostgreSQL 18 from the official PGDG apt repository + supervisor.
#
# gnupg/curl are build tools for the key below, the /var/lib/postgresql/18
# cluster apt creates is NOT the one that runs (entrypoint.sh initdb's into
# /var/lib/postgresql/data), /usr/share/i18n is only needed until locale-gen
# has run, and docs/man are dead weight in a server image — all removed in
# the same layer that creates them (t_1440eff1).
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
    gnupg curl ca-certificates lsb-release supervisor locales \
 && echo "en_US.UTF-8 UTF-8" >> /etc/locale.gen \
 && locale-gen \
 && curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc \
    | gpg --dearmor -o /usr/share/keyrings/pgdg.gpg \
 && echo "deb [signed-by=/usr/share/keyrings/pgdg.gpg] \
    https://apt.postgresql.org/pub/repos/apt $(lsb_release -cs)-pgdg main" \
    > /etc/apt/sources.list.d/pgdg.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends postgresql-18 \
 && apt-get purge -y gnupg gnupg-l10n curl \
 && rm -rf /var/lib/apt/lists/* \
           /var/lib/postgresql/18 \
           /usr/share/i18n /usr/share/doc /usr/share/man /usr/share/info

# Python venv from stage 1
COPY --from=deps /app/venv /app/venv
ENV PATH="/app/venv/bin:$PATH"

# ── UI ────────────────────────────────────────────────────────────────────────
COPY base/ui/app.py /app/ui/app.py
# scenario_badges.py is imported by app.py at runtime; without this copy the UI
# dies at import in every image (t_3cb838fe).
COPY base/ui/scenario_badges.py /app/ui/scenario_badges.py

# ── Generator (schema.sql ships with it — self-bootstrapping) ─────────────────
COPY gas-station/generator/ /app/generator/

# ── Default config (overridable by volume mount at /config/config.yaml) ──────
# The product's config.yaml, copied verbatim. There used to be a second copy at
# <industry>/standalone/config.yaml, and it drifted: grocery's fell 117 lines
# behind while the published image kept shipping it (t_a6ecb731). Nothing read
# the copy during development, so the drift was invisible until it wasn't. One
# config per industry now, and tools/check_configs.py fails if a second appears.
COPY gas-station/config.yaml /app/config.yaml

# ── supervisord + entrypoint ──────────────────────────────────────────────────
COPY gas-station/standalone/supervisord.conf /etc/supervisor/conf.d/supervisord.conf
COPY gas-station/standalone/entrypoint.sh /entrypoint.sh
COPY gas-station/standalone/healthcheck.sh /usr/local/bin/verisim-healthcheck
RUN chmod +x /entrypoint.sh /usr/local/bin/verisim-healthcheck

# ── API: strip grocery + support routes at build time ─────────────────────────
COPY gas-station/standalone/strip_grocery.py /tmp/strip_grocery.py
COPY base/api/main.py /tmp/api_src.py
# base/api/main.py imports csv_export and generator_reset as siblings in its own directory,
# so the build has to place them beside the stripped main.py or uvicorn fails to import the
# app at startup (`ModuleNotFoundError: csv_export` -> api exited 3).
COPY base/api/csv_export.py /tmp/csv_export.py
COPY base/api/generator_reset.py /tmp/generator_reset.py
RUN mkdir -p /app/api \
 && python /tmp/strip_grocery.py /tmp/api_src.py /app/api/main.py \
 && mv /tmp/csv_export.py /tmp/generator_reset.py /app/api/ \
 && rm /tmp/strip_grocery.py /tmp/api_src.py

# ── Postgres directories ──────────────────────────────────────────────────────
RUN mkdir -p /var/lib/postgresql/data /config /var/log/supervisor \
 && chown -R postgres:postgres /var/lib/postgresql/data

VOLUME ["/var/lib/postgresql/data", "/config"]

ENV POSTGRES_USER=verisim \
    POSTGRES_PASSWORD=verisim \
    POSTGRES_DB=gas_station

# API: 8000   UI: 8501   PostgreSQL: 5432
EXPOSE 8000 8501 5432

# ── Health ────────────────────────────────────────────────────────────────────
# Baked in so a plain `docker run` (which is what build-and-push.sh and the
# quick-start comments above document) has a health signal at all: this image
# carried NO HEALTHCHECK until t_03d2f5c1, so `docker run` without the compose
# stack reported `Up` no matter what the generator did.
#
# The probe is gas-station/standalone/healthcheck.sh — database reachable, a
# generation_stats row inside the window, and supervisor not reporting the
# generator FATAL. A `healthcheck:` block in compose.yaml OVERRIDES this one;
# gas-station/compose.yaml still uses `pg_isready` and aligning it is data-lab's
# card, not a reason to ship an image that cannot tell the truth on its own.
#
# 5 minutes is 10 ticks of margin at tick_interval_seconds: 30. If that interval
# is ever raised, raise VERISIM_HEALTH_MAX_STALE_SECONDS with it or a
# slow-but-alive generator flaps.
ENV VERISIM_HEALTH_MAX_STALE_SECONDS=300
HEALTHCHECK --interval=30s --timeout=10s --retries=4 --start-period=180s \
    CMD ["/usr/local/bin/verisim-healthcheck"]

ENTRYPOINT ["/entrypoint.sh"]
