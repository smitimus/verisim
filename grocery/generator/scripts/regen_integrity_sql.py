"""Regenerate grocery/generator/sql/check_cross_schema_integrity.sql from ASSERTIONS.

The committed .sql file is a human-readable/psql-runnable copy of the Python
harness. ``test_committed_sql_spec_is_exactly_what_the_generator_emits`` renders
this module and asserts the result is byte-identical to the committed file, so the
copy cannot drift in either direction — comments included:

    python3 scripts/regen_integrity_sql.py

Anything typed into the .sql by hand is deleted by the next regeneration. A reason
that belongs beside a check belongs in that AssertionSpec's ``note=``, which this
script prints directly under the check's title (t_2c90619c: the prose blocks that
lived only in the .sql did exactly that, and a routine regeneration dropped ~200 of
them while the old id-only sync test stayed green).
"""
import os
import sys
from typing import Iterable, List

HERE = os.path.dirname(os.path.abspath(__file__))
GEN = os.path.abspath(os.path.join(HERE, ".."))
if GEN not in sys.path:
    sys.path.insert(0, GEN)

from tests.cross_schema_integrity import ASSERTIONS, AssertionSpec  # noqa: E402

HEADER = """-- =============================================================================
-- Verisim Grocery — Cross-schema referential integrity checks (Verisim #11)
-- =============================================================================
--
-- Each block returns the OFFENDING child rows for one cross-schema link.
-- Zero rows returned == integrity holds.
--
-- Three classes:
--   hard_fk      : child key references a parent row that does not exist
--                  (Postgres FK constraints normally prevent these).
--   semantic_type: key exists but points at the WRONG KIND of parent
--                  (NOT FK-enforced — highest-risk gaps).
--   temporal     : key and parent both exist but the parent's validity window
--                  does not cover the child's timestamp (coupon/deal-tagged
--                  line items outside valid_from..valid_until).
--
-- Partial-day tolerance: time-bounded tables filter to completed days
-- (col::date < CURRENT_DATE) because the supply-chain block only runs at
-- the hour-0 midnight boundary; a partial backfill day legitimately lacks
-- downstream rows.
--
-- This file is generated from grocery/generator/tests/cross_schema_integrity.py
-- (ASSERTIONS). Do not edit by hand — edit the module and regenerate:
--     python3 grocery/generator/scripts/regen_integrity_sql.py
-- A test compares this file byte for byte with this script's output, so a hand
-- edit fails the suite instead of surviving until the next regeneration.
-- =============================================================================
"""

TARGET = os.path.join(GEN, "sql", "check_cross_schema_integrity.sql")


def note_lines(note: str) -> List[str]:
    """A spec's ``note`` as SQL comments, wrapped in bare ``--`` rules.

    A blank line inside the note becomes a bare ``--``, so a paragraph break is
    preserved without trailing whitespace.
    """
    out = ["--"]
    for line in note.strip().splitlines():
        out.append(("-- " + line).rstrip() if line.strip() else "--")
    out.append("--")
    return out


def render(assertions: Iterable[AssertionSpec] = ASSERTIONS) -> str:
    """The exact text the committed .sql must contain.

    A section banner opens each id family (HARD / SEMA / TIME) and names the
    class its checks belong to. The family — not ``spec.dimension`` — is the
    trigger: four semantic checks carry a HARD- id (HARD-40..43), so splitting on
    the dimension alone opens a second SEMANTIC_TYPE banner mid-HARD and leaves
    SEMA-01 without one.
    """
    out: List[str] = [HEADER]
    last_family = None
    for spec in assertions:
        family = spec.id.split("-", 1)[0]
        if family != last_family:
            out.append("")
            out.append("-- " + "-" * 74)
            out.append(f"-- {spec.dimension.upper()} — {spec.title}")
            out.append("-- " + "-" * 74)
            last_family = family
        out.append("")
        out.append(f"-- [{spec.id}] {spec.title}")
        if spec.note.strip():
            out.extend(note_lines(spec.note))
        out.append(spec.sql.strip().rstrip(";") + ";")
    out.append("")
    return "\n".join(out)


def main() -> int:
    text = render()
    os.makedirs(os.path.dirname(TARGET), exist_ok=True)
    with open(TARGET, "w", encoding="utf-8") as fh:
        fh.write(text)
    print(f"Wrote {TARGET} — {len(ASSERTIONS)} assertions")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
