#!/usr/bin/env python3
"""No verisim standalone stack may contradict the image's own health probe.

WHY THIS EXISTS (t_709508da)
    The grocery, gas-station and support standalone images bake a generator-aware
    HEALTHCHECK (`/usr/local/bin/verisim-healthcheck`: postgres reachable, a
    `control.generation_stats` row inside 300 s, supervisord not reporting the
    generator FATAL/BACKOFF). A `healthcheck:` block in a compose file REPLACES
    that probe — it does not extend it — so a stack that declares `pg_isready`
    reads `healthy` for as long as anyone watches it while the generator is
    FATAL, which is the exact lie t_59aff4a9/t_03d2f5c1/t_709508da chased:

        pre-fix grocery/compose.test.yaml, poisoned /config, gate=warn:
            docker ps            -> Up (healthy)
            .State.Health        -> exit 0, "… accepting connections"
            supervisorctl status -> generator  FATAL

    Both directions of the invariant are checked here, because either half can
    silently regress:

      1. every standalone Dockerfile declares the probe;
      2. every industry's standalone image has a compose stack that runs it, and
         no stack overrides the question (a stack may declare a healthcheck only
         if it runs the image's binary);

WHY IT ALSO COVERS THE FROM-SOURCE DEV STACKS (t_68838050)
    The same silence came back one layer over, in the mode a developer actually
    runs: `verisim-{grocery,gas-station,support}-dev-generator` builds
    `<industry>/generator/Dockerfile` and declared NO healthcheck at all, so
    `docker ps` printed `Up` with no annotation while nothing was generated. The
    dev container runs a bare `python main.py` (no supervisord, no local postgres,
    no psql), so the standalone probe cannot be dropped in unchanged — each dev
    stack now runs `/app/dev_healthcheck.py`, the same question asked with
    psycopg2 against the stack's postgres:

      3. every dev generator service declares a healthcheck, and that healthcheck
         runs the dev probe (never `pg_isready` — that covers the wrong process);
      4. the three copies of the dev probe are byte-identical, because the database
         name comes from the environment and nothing in it is industry-specific.

    Run from the repo root: ``python tools/check_compose_health_probe.py``.
    Exit 0 = clean, 1 = a stack and its image disagree about what healthy means.
"""

from __future__ import annotations

import hashlib
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
INDUSTRIES = ("grocery", "gas-station", "support")

# The images that carry the probe. Anything else in these files (postgres:18,
# the from-source dev builds) is out of scope: `pg_isready` is the right question
# for a postgres service.
STANDALONE_IMAGE = re.compile(
    r"^(?:smiti/)?verisim-(" + "|".join(INDUSTRIES) + r")(?::.+)?$")
PROBE = "/usr/local/bin/verisim-healthcheck"

# The from-source dev stacks. Their generator service is a bare `python main.py`
# (no supervisord, no local postgres, no psql), so it runs the dev probe — a
# separate file, because none of the standalone probe's three legs exist there.
DEV_GENERATOR = re.compile(
    r"^verisim-(?:" + "|".join(INDUSTRIES) + r")-dev-generator$")
DEV_PROBE = "/app/dev_healthcheck.py"
DEV_QUESTION = "control.generation_stats"


def dev_probe_sources(root: pathlib.Path = ROOT) -> dict:
    return {i: root / i / "generator" / "dev_healthcheck.py" for i in INDUSTRIES}


def compose_files(root: pathlib.Path = ROOT) -> list[pathlib.Path]:
    files = []
    for path in sorted(root.rglob("compose*.y*ml")):
        if any(part in {".git", "node_modules"} for part in path.parts):
            continue
        files.append(path)
    return files


def standalone_dockerfiles(root: pathlib.Path = ROOT) -> list[pathlib.Path]:
    return [root / i / "standalone" / "Dockerfile" for i in INDUSTRIES]


def check_image_probe(root: pathlib.Path = ROOT) -> list[str]:
    """(1) Each standalone image must declare the probe, using its own binary."""
    problems = []
    for path in standalone_dockerfiles(root):
        rel = path.relative_to(root)
        if not path.is_file():
            problems.append(f"{rel}: missing standalone Dockerfile")
            continue
        text = path.read_text()
        if not re.search(r"^HEALTHCHECK\b", text, re.MULTILINE):
            problems.append(
                f"{rel}: no HEALTHCHECK — the stack that runs "
                f"`docker run` would have no probe at all")
        if PROBE not in text:
            problems.append(f"{rel}: HEALTHCHECK does not run {PROBE}")
    return problems


def check_stacks(root: pathlib.Path = ROOT) -> list[str]:
    """(2) No stack running a standalone image may replace the image's probe.

    The count is asserted, not just the overrides: the support image had no
    in-repo stack at all until t_14a824f8, so its probe was exercised by nothing
    and this check's stack half silently covered two of three images. A missing
    stack is as much a gap as a stack that overrides the question.
    """
    import yaml  # local import: the failure mode without PyYAML is reported below

    problems = []
    checked = 0
    with_stack = set()
    for path in compose_files(root):
        doc = yaml.safe_load(path.read_text()) or {}
        services = doc.get("services") or {}
        for name, spec in services.items():
            image = str((spec or {}).get("image", ""))
            match = STANDALONE_IMAGE.match(image)
            if not match:
                continue
            checked += 1
            with_stack.add(match.group(1))
            health = (spec or {}).get("healthcheck")
            if not health:
                continue                      # image probe applies — the point
            flat = _flatten_test(health)
            if PROBE in flat:
                continue                      # same question, one spelling
            problems.append(
                f"{path.relative_to(root)}: service {name} (image {image}) "
                f"declares healthcheck `{flat.strip()}`, which REPLACES the "
                f"image's generator-aware probe — delete the block, or run {PROBE}")
    missing = [i for i in INDUSTRIES if i not in with_stack]
    if missing:
        problems.append(
            f"only {checked} of {len(INDUSTRIES)} compose services run a verisim "
            f"standalone image — no in-repo stack exercises the "
            f"{', '.join(missing)} image's probe, so it is unverified until a "
            f"deploy runs it for real")
    return problems


def _flatten_test(health) -> str:
    test = (health or {}).get("test") or []
    return " ".join(str(t) for t in test) if isinstance(test, list) else str(test)


def check_dev_stacks(root: pathlib.Path = ROOT) -> list[str]:
    """(3) Every dev generator service asks the generator question.

    `pg_isready` is deliberately a FAILURE here even though it is the right probe
    for the postgres service in the same file: a dev stack that probes only its
    database is exactly the arrangement that let a wedged generator read `Up`.
    """
    import yaml

    problems = []
    checked = 0
    for path in compose_files(root):
        doc = yaml.safe_load(path.read_text()) or {}
        services = doc.get("services") or {}
        for name, spec in services.items():
            if not DEV_GENERATOR.match(str(name)):
                continue
            checked += 1
            health = (spec or {}).get("healthcheck")
            if not health:
                problems.append(
                    f"{path.relative_to(root)}: service {name} declares no healthcheck — "
                    f"a generator that crashed or wedged reads `Up` with no annotation "
                    f"at all, which is the defect this file exists for")
                continue
            flat = _flatten_test(health)
            if "pg_isready" in flat:
                problems.append(
                    f"{path.relative_to(root)}: service {name} healthcheck "
                    f"`{flat.strip()}` asks postgres whether it is up, not whether the "
                    f"generator is generating — run {DEV_PROBE}")
            elif DEV_PROBE not in flat:
                problems.append(
                    f"{path.relative_to(root)}: service {name} healthcheck "
                    f"`{flat.strip()}` does not run {DEV_PROBE}")
    if checked < len(INDUSTRIES):
        problems.append(
            f"only {checked} of {len(INDUSTRIES)} dev generator services found across "
            f"the compose files — a dev stack changed shape under this check")
    return problems


def _probe_sql(probe_source: str) -> str:
    """The probe's SQL as the CODE spells it, not as its docstring mentions it.

    Grepping the whole file for `control.generation_stats` would pass on a probe
    whose comment still said the word while its query had been changed to
    something else — the checker has to read the constant that runs.
    """
    import ast

    tree = ast.parse(probe_source)
    for node in ast.walk(tree):
        if not isinstance(node, ast.Assign):
            continue
        if not any(isinstance(t, ast.Name) and t.id == "STALE_SQL" for t in node.targets):
            continue
        return "".join(
            part.value for part in ast.walk(node.value)
            if isinstance(part, ast.Constant) and isinstance(part.value, str))
    return ""


def check_dev_probe_sources(root: pathlib.Path = ROOT) -> list[str]:
    """(4) The dev probe exists per industry, asks the question, and cannot fork."""
    problems = []
    texts = {}
    for industry, path in dev_probe_sources(root).items():
        rel = path.relative_to(root)
        if not path.is_file():
            problems.append(
                f"{rel}: missing — the probe declared in "
                f"{industry}/compose.yaml would fail on every healthcheck")
            continue
        texts[industry] = path.read_text()
        sql = _probe_sql(texts[industry])
        if not sql:
            problems.append(
                f"{rel}: no STALE_SQL constant — the probe's question is not in a "
                f"shape this check can read")
        elif DEV_QUESTION not in sql:
            problems.append(
                f"{rel}: STALE_SQL never reads {DEV_QUESTION} — it is "
                f"not asking the generator question")
    digests = {hashlib.sha256(t.encode()).hexdigest() for t in texts.values()}
    if len(texts) == len(INDUSTRIES) and len(digests) > 1:
        problems.append(
            "the three dev probes are no longer byte-identical ("
            + ", ".join(sorted(texts))
            + ") — the database name comes from the environment, so a difference "
            "here is drift, not an industry difference")
    return problems


def main(root: pathlib.Path | None = None) -> int:
    root = ROOT if root is None else pathlib.Path(root)
    problems = (check_image_probe(root) + check_stacks(root)
                + check_dev_stacks(root) + check_dev_probe_sources(root))
    if problems:
        print("FAIL: a stack disagrees with its generator about what healthy means\n")
        for problem in problems:
            print(f"  - {problem}")
        print(
            "\nThe probe is the image's (`" + PROBE + "`) and the dev stack's\n"
            "(`" + DEV_PROBE + "`): postgres reachable, a\n"
            "control.generation_stats row inside the staleness window, supervisor not\n"
            "reporting the generator FATAL/BACKOFF. A compose `healthcheck:` REPLACES\n"
            "the image's, so overriding it with `pg_isready` changes the question.")
        return 1
    print("OK: every standalone image ships the probe, every image has a stack that")
    print("    runs it without overriding the question, and every dev generator")
    print(f"    service runs {DEV_PROBE} ({DEV_QUESTION} inside the staleness window)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
