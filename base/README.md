# verisim-base

Shared platform infrastructure for the Verisim multi-industry mock data generator.
Provides: PostgreSQL (port 5499), FastAPI REST API (port 8010), Streamlit control panel (port 8501).

Industry-specific dev stacks (`grocery/`, `gas-station/`, …) are self-contained — each runs its own postgres, API, UI and generator. This base stack is the shared alternative: one postgres on `verisim_network` hosting every industry database.

## Services

| Container | Image | Port | Purpose |
|-----------|-------|------|---------|
| `verisim-base-postgres` | `postgres:18` | 5499 | Shared source database (hosts all industry DBs) |
| `verisim-base-api` | built from `./api` | 8010 | FastAPI — multi-industry REST API |
| `verisim-base-ui` | built from `./ui` | 8501 | Streamlit control panel |

## Databases

Each industry has its own database on the shared postgres instance:

| Database | Industry | Created by |
|----------|----------|-----------|
| `gas_station` | Gas station / convenience store | `db/init.sql` (postgres init script) |
| `grocery` | Grocery store | `db/02_grocery.sh` → `db/grocery/03_grocery_schema.sql` (postgres init scripts) |

## API

The FastAPI uses an `/{industry}/` path prefix for all endpoints:

- `GET /industries` — list available industry slugs
- `GET /{industry}/pos/transactions`
- `GET /{industry}/stats/generation`
- `POST /{industry}/generator/start|stop|pause|resume`
- `PATCH /{industry}/generator/config`
- Gas station specific: `/{industry}/fuel/*`
- Grocery specific: `/{industry}/timeclock/*`, `/{industry}/ordering/*`, `/{industry}/fulfillment/*`, `/{industry}/transport/*`

Full API docs at `http://<host>:8010/docs`

## Streamlit UI Tabs

1. Overview — live metrics + auto-refresh
2. Generator Control — start/stop/pause/backfill
3. Scenarios — activate scenarios (gas station: fuel prices; grocery: coupons/deals)
4. Pricing — price history and changes
5. Table Explorer — browse all tables across schemas with per-table filters and docs
6. SQL Query — run arbitrary SQL
7. Admin — config management

## Credentials

| Item | Value |
|------|-------|
| DB user | `verisim` |
| DB password | `verisim` |
| DB port | `5499` |

## Directory Structure

```
base/
├── compose.yaml
├── .env.example
├── config_schema.py
├── README.md
├── api/            # FastAPI app + Dockerfile
├── ui/             # Streamlit app + Dockerfile
└── db/
    ├── init.sql            # gas_station DB schema + seed data
    ├── 02_grocery.sh       # creates the grocery DB, applies grocery/03_grocery_schema.sql
    └── grocery/
        └── 03_grocery_schema.sql  # grocery schemas and tables (subdirectory: the
                                   # entrypoint never recurses, so it is never
                                   # applied to $POSTGRES_DB)
```

Runtime data: `${CONF}/verisim-base/postgres/data/`

## Deploy

```bash
# From the repo root — start verisim-base first (it creates verisim_network)
cd base
docker compose build && docker compose up -d
```

The industry dev stacks (`grocery/`, `gas-station/`, `support/`) are self-contained and do not attach to `verisim_network`; start one from its own directory, or with `./switch.sh dev <industry>` from the repo root. The shared base stack is only involved if you deliberately point an industry stack at `verisim-base-postgres`.

On first start, `db/02_grocery.sh` creates the `grocery` database and applies `db/grocery/03_grocery_schema.sql` to it; `db/init.sql` populates the default (`gas_station`) database. A standalone industry dev stack self-bootstraps its own database on first start.

To reset an industry: drop the database and restart the generator. To full reset: stop all stacks, delete `${CONF}/verisim-base/postgres/data/`, restart.

## Network

Creates `verisim_network` (bridge). An industry stack that attaches to the shared base joins it as external:

```yaml
networks:
  verisim_network:
    external: true
```

## Adding a New Industry

1. Create `<industry>/` at the repo root, following `grocery/` or `gas-station/`
2. Make the stack self-contained (its own postgres, API, UI and generator), or attach it to `verisim_network` and connect to `verisim-base-postgres` at `host: verisim-base-postgres, port: 5432` (internal)
3. Self-bootstrap a new database on first start (see `grocery/generator/main.py` for the pattern)
4. Register the new DB with the API via `INDUSTRY_DBS` env var or individual `<INDUSTRY>_DB` vars

## Downstream Connections

| Tool | Connection |
|------|-----------|
| Ingestion (Airflow) | `grocery_ingest_api` DAG — paginated reads from grocery's Verisim API into the EDW raw schemas; the source DB is opened read-only to verify the load (reach guard, shortfall scan, contract read, raw-vs-source) |
| CloudBeaver | Pre-configured connections for all industry sources |
| dbt Docs | `http://${IP}:8082` — model lineage and column docs for `data-lab/airflow/dbt/grocery/` |
