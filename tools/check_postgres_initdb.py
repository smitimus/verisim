#!/usr/bin/env python3
"""Only $POSTGRES_DB may be auto-applied from a postgres initdb directory.

WHY THIS EXISTS (t_66c4819b)
    The official postgres entrypoint (`docker_process_init_files`) makes one
    lexicographic pass over the TOP LEVEL of /docker-entrypoint-initdb.d: it runs
    each `*.sh`, and for each `*.sql` it runs

        psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" \
             --dbname "$POSTGRES_DB" -f <file>

    It cannot know that a `.sql` belongs to a different database, and it does not
    recurse — a subdirectory is reported as `ignoring …`. A `.sh` is the only
    place a file can name its own database.

    base/db/ got this wrong: `02_grocery.sh` applied `03_grocery_schema.sql` to
    `grocery`, but the file also sat at the top level, so the entrypoint applied
    it to `$POSTGRES_DB` = gas_station as well. init.sql ran next in the same
    database and died on its first `CREATE TABLE hr.locations` ("relation already
    exists"); `ON_ERROR_STOP` killed the init, `restart: always` came back onto a
    non-empty data dir, the entrypoint printed "Skipping initialization", and the
    volume was permanently wrong. Measured on the pre-fix layout — postgres:18,
    empty data dir, counting relations (`relkind='r'` outside the system
    schemas), not psql output lines, which carry a header and a `(24 rows)`
    trailer:

        gas_station: 0 fuel tables, all 24 of 03's tables (set-equal to its
        24 `CREATE TABLE`s)
        GET /gas-station/fuel/transactions?start_dt=…&end_dt=… -> 500
        (`relation "fuel.transactions" does not exist`) while /health said
        healthy

    Three rules, each of which fails on that layout:

      1. a `*.sql` that a top-level `*.sh` applies by path must NOT also sit at
         the top level — the entrypoint would run it against $POSTGRES_DB as well;
      2. every top-level `*.sql` must declare the database it targets
         (`-- Database: <name>`) and that must be the service's POSTGRES_DB, so
         "this file is for $POSTGRES_DB" is checked rather than assumed;
      3. no two top-level `*.sql` files may CREATE TABLE the same qualified
         table — the collision that aborted the init, whatever the headers say.

    Run from the repo root: ``python tools/check_postgres_initdb.py``.
    Exit 0 = clean, 1 = an initdb directory would apply a schema to the wrong DB.
"""

from __future__ import annotations

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
INITDB = "/docker-entrypoint-initdb.d"

# `-f <path>` / `--file <path>` / `--file=<path>` inside an init script.
PSQL_FILE_ARG = re.compile(r"(?:^|\s)(?:-f|--file)[=\s]+([^\s'\";]+)")
# The declared target database in a schema file's header, e.g.
#   -- Database: gas_station  (one DB per industry in the verisim-base postgres)
DATABASE_HEADER = re.compile(r"^--\s*Database:\s*([A-Za-z0-9_][A-Za-z0-9_-]*)", re.MULTILINE)
CREATE_TABLE = re.compile(
    r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    r"([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)",
    re.IGNORECASE)
ENV_REF = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


def compose_files(root: pathlib.Path = ROOT) -> list[pathlib.Path]:
    files = []
    for path in sorted(root.rglob("compose*.y*ml")):
        if any(part in {".git", "node_modules"} for part in path.parts):
            continue
        files.append(path)
    return files


def _env(name: str, spec: dict) -> str:
    """One env var from a compose service, in either mapping or list form."""
    entries = spec.get("environment") or {}
    if isinstance(entries, dict):
        value = entries.get(name)
        return "" if value is None else str(value)
    for entry in entries:                       # ["POSTGRES_DB=${X}", "TZ=UTC"]
        key, _, value = str(entry).partition("=")
        if key == name:
            return value
    return ""


def _dotenv(compose_path: pathlib.Path) -> dict[str, str]:
    """The compose file's own .env, then .env.example, later files winning."""
    values: dict[str, str] = {}
    for name in (".env.example", ".env"):      # .env (if present) wins
        path = compose_path.parent / name
        if not path.is_file():
            continue
        for line in path.read_text().splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def resolve_database(compose_path: pathlib.Path, spec: dict) -> tuple[str | None, str | None]:
    """(database the entrypoint would apply top-level *.sql to, why not)."""
    expr = _env("POSTGRES_DB", spec)
    if not expr:
        return None, (f"{compose_path.name}: the service sets no POSTGRES_DB, so the "
                      f"entrypoint applies top-level *.sql to the default `postgres`")
    if "$" not in expr:
        return expr, None
    values = _dotenv(compose_path)
    resolved = ENV_REF.sub(
        lambda m: values.get(m.group(1)) or (m.group(2) or ""), expr)
    if "$" in resolved or not resolved:
        return None, (f"{compose_path.name}: cannot resolve POSTGRES_DB `{expr}` — "
                      f"no value in {compose_path.parent.name}/.env or "
                      f"{compose_path.parent.name}/.env.example")
    return resolved, None


def _volume_pairs(spec: dict):
    for volume in spec.get("volumes") or []:
        if isinstance(volume, str):
            parts = volume.split(":")
            if len(parts) >= 2:
                yield parts[0], parts[1]
        elif isinstance(volume, dict):
            if volume.get("type") == "bind" and volume.get("source"):
                yield str(volume["source"]), str(volume.get("target", ""))


def initdb_mounts(root: pathlib.Path = ROOT):
    """[(compose path, service name, service spec, host dir or None, problem)]."""
    import yaml  # local import: the failure mode without PyYAML is reported below

    mounts = []
    for compose_path in compose_files(root):
        doc = yaml.safe_load(compose_path.read_text()) or {}
        for name, spec in (doc.get("services") or {}).items():
            spec = spec or {}
            for source, target in _volume_pairs(spec):
                if target.rstrip("/") != INITDB:
                    continue
                if "$" in source:
                    mounts.append((compose_path, name, spec, None,
                                   f"{compose_path.name}: service {name} mounts "
                                   f"`{source}` at {INITDB} — a variable in the host "
                                   f"path cannot be checked"))
                    continue
                host = (compose_path.parent / source).resolve()
                mounts.append((compose_path, name, spec, host, None))
    return mounts


def check_scripts(mount: pathlib.Path, rel: pathlib.Path,
                  problems: list[str]) -> None:
    """(1) No `.sh` may apply a `.sql` that the entrypoint also runs by itself."""
    for script in sorted(mount.glob("*.sh")):
        for arg in PSQL_FILE_ARG.findall(script.read_text()):
            arg = arg.strip("'\"")
            if arg.startswith(INITDB + "/"):
                inside = arg[len(INITDB) + 1:]
            elif arg.startswith("/"):
                problems.append(
                    f"{rel}/{script.name}: applies `{arg}`, which is outside "
                    f"{INITDB} — this check cannot map it to the mounted directory")
                continue
            else:
                inside = arg                       # relative to the script's own dir
            if "/" not in inside:
                problems.append(
                    f"{rel}: {script.name} applies {INITDB}/{inside}, but that file "
                    f"ALSO sits at the top level — the entrypoint runs every "
                    f"top-level *.sql against $POSTGRES_DB as well, and a second "
                    f"application of a schema is what aborted init.sql (t_66c4819b). "
                    f"Move it into a subdirectory the entrypoint ignores")
            elif not (mount / inside).is_file():
                problems.append(
                    f"{rel}: {script.name} applies {INITDB}/{inside}, but the mount "
                    f"has no such file — the grocery database would be created "
                    f"without its schema")


def check_declared_database(mount: pathlib.Path, rel: pathlib.Path,
                            top_sql: list[pathlib.Path], database: str | None,
                            problems: list[str]) -> None:
    """(2) Every top-level `*.sql` must declare $POSTGRES_DB as its target."""
    for path in top_sql:
        match = DATABASE_HEADER.search(path.read_text())
        if not match:
            problems.append(
                f"{rel}/{path.name}: no `-- Database: <name>` header — a top-level "
                f"*.sql is applied to $POSTGRES_DB"
                + (f" ({database})" if database else "")
                + ", so the file has to say which database it is for")
            continue
        declared = match.group(1)
        if database is None:
            continue                            # already reported as unresolvable
        if declared != database:
            problems.append(
                f"{rel}/{path.name}: declares `Database: {declared}`, but the "
                f"entrypoint applies every top-level *.sql to $POSTGRES_DB "
                f"({database}) — that file belongs in a subdirectory")


def check_collisions(rel: pathlib.Path, top_sql: list[pathlib.Path],
                     problems: list[str]) -> None:
    """(3) Two top-level schemas may not CREATE TABLE the same qualified table."""
    owners: dict[str, list[str]] = {}
    for path in top_sql:
        for schema, table in CREATE_TABLE.findall(path.read_text()):
            owners.setdefault(f"{schema.lower()}.{table.lower()}", []).append(path.name)

    # One line per pair of files, not per table: the pair IS the defect, and the
    # pre-fix layout collides on fourteen tables at once — fourteen copies of the
    # same sentence bury the two rules that say what to do about it.
    clashing: dict[tuple[str, ...], list[str]] = {}
    for qualified, files in sorted(owners.items()):
        if len(files) > 1:
            clashing.setdefault(tuple(sorted(set(files))), []).append(qualified)
    for files, tables in sorted(clashing.items()):
        shown = ", ".join(tables[:4]) + (", …" if len(tables) > 4 else "")
        problems.append(
            f"{rel}: {' and '.join(files)} create {len(tables)} of the same "
            f"tables ({shown}) — the second file to run aborts with `relation "
            f"already exists`. Only one of them can belong to $POSTGRES_DB; the "
            f"other needs a subdirectory")


def main(root: pathlib.Path = ROOT) -> int:
    try:
        mounts = initdb_mounts(root)
    except ImportError:
        print("FAIL: PyYAML is not installed — cannot read the compose files")
        return 1

    problems: list[str] = []
    if not mounts:
        problems.append(
            f"no compose service mounts a directory at {INITDB} — this check has "
            f"nothing to read, so it would pass vacuously if the mount moved")
    checked_sql = 0
    for compose_path, service, spec, mount, problem in mounts:
        if problem:
            problems.append(problem)
            continue
        assert mount is not None
        try:
            rel = mount.relative_to(root)
        except ValueError:
            rel = mount
        if not mount.is_dir():
            problems.append(f"{rel}: the directory `{service}` mounts at {INITDB} "
                            f"does not exist")
            continue
        top_sql = sorted(p for p in mount.iterdir()
                         if p.is_file() and p.suffix == ".sql")
        checked_sql += len(top_sql)
        database, why = resolve_database(compose_path, spec)
        if why:
            problems.append(why)
        check_scripts(mount, rel, problems)
        check_declared_database(mount, rel, top_sql, database, problems)
        check_collisions(rel, top_sql, problems)

    if mounts and not checked_sql:
        problems.append(
            f"no top-level *.sql in any {INITDB} mount — this check would pass "
            f"vacuously; every stack is supposed to apply at least one schema to "
            f"$POSTGRES_DB")

    if problems:
        print("FAIL: a postgres initdb directory would apply a schema to the "
              "wrong database\n")
        for problem in problems:
            print(f"  - {problem}")
        print(
            "\nThe postgres entrypoint applies every TOP-LEVEL *.sql in "
            f"{INITDB}\nto $POSTGRES_DB; it does not recurse, and a *.sh is the "
            "only place a file can\nname its own database. A schema for another "
            "database belongs in a subdirectory,\napplied by the script that "
            "creates that database.")
        return 1
    print(f"OK: every {INITDB} mount applies only $POSTGRES_DB's own schema")
    return 0


if __name__ == "__main__":
    sys.exit(main())
