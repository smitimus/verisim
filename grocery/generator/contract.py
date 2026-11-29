"""The backfill window contract (t_6bd8199e).

WHY THIS MODULE EXISTS
----------------------
Delete-by-date retention on the verisim **source** DB (data-lab's
``apply_retention.py --target source``) is only sound if a delete cannot be
undone by the generator. Two things were true before this module:

1. **Nothing bounded a backfill.** ``POST /{industry}/generator/start`` accepted
   any ``backfill_start``, and ``auto_backfill_if_fresh`` scanned every day back
   to ``min(transaction_dt)`` — so a delete of day *D* meant the next restart or
   the next explicit request re-created it from hour 0 (``run_backfill`` treats a
   day with no POS rows as "generate the full day"). Retention against an
   unbounded writer is a delete that the next boot undoes.
2. **Nothing stated the ordering between the two windows.** The EDW's raw
   retention is ``grocery_retention_raw_days`` (default 30); the generator's
   history was implicit. A reader could not tell whether a given retention
   window was safe.

So: the generator now has ONE knob for the oldest day it will ever write —
``generator.backfill_window_days``, overridable with the environment variable
``VERISIM_BACKFILL_WINDOW_DAYS``, default 30 — and it PUBLISHES that knob, and
the ordering rule that follows from it, into a table in the source DB that the
retention job can read with the same DSN it already has:

    control.generator_contract
      contract_version          1
      backfill_window_days      30
      backfill_floor_date       2026-10-16      (today - window; moves daily)
      min_source_retention_days 31              (window + 1)

THE ORDERING RULE, AND WHY IT IS window + 1
-------------------------------------------
A retention window is a *cutoff instant*: ``now() - N days``. The backfill floor
is a *date*: ``today - window``, i.e. midnight. If the two are equal the cutoff
lands at the current time of day on the floor day itself, so a retention run
deletes the morning of the oldest day the generator still considers writable.
That is exactly the race the retention policy doc warned about in the worse
direction: the generator re-writes (or is mid-write of) hours a delete already
took, and the source and the EDW end up disagreeing about a day both describe.
Requiring ``retention_days > backfill_window_days`` puts the entire delete
region strictly below the floor, so no day the generator may write is ever
touched — no ordering between processes needed.

Enforced on both sides, because either alone is a wish:

* ``grocery/generator/main.py`` clamps every backfill (auto gap-fill and an
  explicit request alike) to ``backfill_floor`` and never writes a row older.
* ``base/api/main.py`` clamps ``backfill_start`` to the floor before it clears
  or generates anything, so the API cannot be used to reach past it.
* data-lab's ``airflow/dags/tools/apply_retention.py`` refuses
  ``--apply --target source`` when ``--days`` is below
  ``min_source_retention_days`` read from this table (fail-closed: a missing
  contract refuses, with the number it wanted named in the message).

WHY A TABLE AND NOT A FILE OR A HEADER
--------------------------------------
The retention job talks to the source DB and nothing else — no HTTP client, no
filesystem mount into this image. The DB is the only surface both halves share,
and the values are what the *running* generator actually enforces (a config
change publishes on the next tick), not what a checkout claims.
"""
from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Dict, Optional

log = logging.getLogger(__name__)

#: Bumped when the shape or the meaning of a published key changes.
CONTRACT_VERSION = '1'

#: The oldest day the generator will write, in days before today. Also the
#: horizon a fresh database is backfilled over.
DEFAULT_BACKFILL_WINDOW_DAYS = 30

#: The environment override. Precedence: env > config.yaml > default.
ENV_WINDOW = 'VERISIM_BACKFILL_WINDOW_DAYS'

TABLE = 'control.generator_contract'

KEY_VERSION = 'contract_version'
KEY_WINDOW = 'backfill_window_days'
KEY_FLOOR = 'backfill_floor_date'
KEY_MIN_RETENTION = 'min_source_retention_days'

CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    contract_key   TEXT        PRIMARY KEY,
    contract_value TEXT        NOT NULL,
    detail         TEXT,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
)
"""


# --------------------------------------------------------------------------- #
# Pure arithmetic — no connection, so the rules are testable on their own.
# --------------------------------------------------------------------------- #
def window_days(cfg) -> int:
    """The configured backfill window, defensively.

    A config that lost the key (or carries a nonsense value) must not silently
    become a *wider* window — that is the direction that breaks the contract
    with retention — so an unusable value falls back to the default and says so.
    """
    raw = getattr(getattr(cfg, 'generator', None), 'backfill_window_days', None)
    try:
        value = int(raw)
    except (TypeError, ValueError):
        if raw is not None:
            log.warning("generator.backfill_window_days=%r is not an integer — "
                        "using the default %d", raw, DEFAULT_BACKFILL_WINDOW_DAYS)
        return DEFAULT_BACKFILL_WINDOW_DAYS
    if value < 1:
        log.warning("generator.backfill_window_days=%d is not a window — using "
                    "the default %d", value, DEFAULT_BACKFILL_WINDOW_DAYS)
        return DEFAULT_BACKFILL_WINDOW_DAYS
    return value


def backfill_floor(today: date, window_days_value: int) -> date:
    """The oldest day a backfill may write, inclusive."""
    return today - timedelta(days=int(window_days_value))


def oldest_writable_day(cfg, today: Optional[date] = None) -> date:
    return backfill_floor(today or date.today(), window_days(cfg))


def min_source_retention_days(window_days_value: int) -> int:
    """The smallest ``--days`` a source-DB retention run may use.

    window + 1, because the retention cutoff is an instant and the floor is
    midnight: equal windows would delete the morning of the floor day.
    """
    return int(window_days_value) + 1


def clamp_start(start: date, floor: date) -> date:
    """`start`, raised to `floor` when it is older. Never lowers it."""
    return floor if start < floor else start


# --------------------------------------------------------------------------- #
# The published values
# --------------------------------------------------------------------------- #
def contract_values(cfg, today: Optional[date] = None) -> Dict[str, dict]:
    """Every row this generator publishes, as ``key -> {value, detail}``."""
    today = today or date.today()
    days = window_days(cfg)
    floor = backfill_floor(today, days)
    minimum = min_source_retention_days(days)
    return {
        KEY_VERSION: {
            'value': CONTRACT_VERSION,
            'detail': 'shape of this table; bump on a meaning change',
        },
        KEY_WINDOW: {
            'value': str(days),
            'detail': ('oldest day a backfill will create = today - this '
                       '(generator.backfill_window_days / '
                       f'{ENV_WINDOW})'),
        },
        KEY_FLOOR: {
            'value': floor.isoformat(),
            'detail': 'computed at publish time; moves forward every day',
        },
        KEY_MIN_RETENTION: {
            'value': str(minimum),
            'detail': ('minimum retention --days for the source DB: a smaller '
                       'window deletes a day this generator may still write'),
        },
    }


# --------------------------------------------------------------------------- #
# The table
# --------------------------------------------------------------------------- #
def ensure_table(conn) -> None:
    """Create the contract table if it is not there. Idempotent; does not commit.

    The image's boot migration (``standalone/migrations/004_*.sql``) creates it
    as ``postgres``; this is the same DDL for a data dir that predates that file
    and for the generator's own test harness. The app role owns the control
    schema's CREATE privilege (the entrypoint grants ``ALL ON SCHEMA``), so this
    succeeds without a superuser.
    """
    with conn.cursor() as cur:
        cur.execute(CREATE_TABLE_SQL)


def publish(conn, cfg, today: Optional[date] = None) -> Dict[str, dict]:
    """Upsert every contract row. Returns what was written.

    Called on boot and whenever the computed values change (the floor moves at
    midnight), so the table always describes the running process rather than
    the checkout.
    """
    values = contract_values(cfg, today)
    ensure_table(conn)
    with conn.cursor() as cur:
        for key, item in values.items():
            cur.execute(
                f"""
                INSERT INTO {TABLE} (contract_key, contract_value, detail)
                VALUES (%s, %s, %s)
                ON CONFLICT (contract_key) DO UPDATE
                   SET contract_value = EXCLUDED.contract_value,
                       detail         = EXCLUDED.detail,
                       updated_at     = NOW()
                """,
                (key, item['value'], item['detail']),
            )
    conn.commit()
    log.info("Backfill window contract published: window=%s floor=%s "
             "min_source_retention_days=%s",
             values[KEY_WINDOW]['value'], values[KEY_FLOOR]['value'],
             values[KEY_MIN_RETENTION]['value'])
    return values


def read(conn) -> Dict[str, str]:
    """The published contract as ``key -> value``; ``{}`` when unavailable.

    A missing table is not an error here (an install booted before this card
    has none until the generator publishes) and neither is a dead connection:
    callers fall back to the default window, which is the conservative value.
    The rollback matters — a failed statement otherwise leaves the connection
    aborted for every later caller on the same pool slot.
    """
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT contract_key, contract_value FROM {TABLE}")
            return {row[0]: row[1] for row in cur.fetchall()}
    except Exception:
        conn.rollback()
        return {}


def read_min_retention_days(conn) -> Optional[int]:
    """``min_source_retention_days`` as published, or None when unavailable."""
    raw = read(conn).get(KEY_MIN_RETENTION)
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None
