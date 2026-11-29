#!/usr/bin/env python3
"""The three dev stacks must not share a host UI port, and must agree with switch.sh.

WHY THIS EXISTS (t_09b6db23)
    support/compose.yaml published `${VERISIM_SUPPORT_UI_PORT:-8502}:8501` and
    switch.sh's support branch defaulted `UI_PORT_DEFAULT=8502` — the same host
    port gas-station's dev UI already owns. `./switch.sh dev gas-station` then
    `./switch.sh dev support` died with:

        Bind for 0.0.0.0:8502 failed: port is already allocated

    which reads like a broken stack rather than a copy-pasted default. Every
    industry had a default; nothing ever compared them. The port is written in
    three places per industry and each copy can drift on its own:

      * `<industry>/compose.yaml`      — what `switch.sh dev` publishes
      * `<industry>/compose.test.yaml` — what `switch.sh test` publishes
      * `switch.sh`'s `UI_PORT_DEFAULT` — what the script prints and exports,
        which WINS over the compose default when it starts a stack

    So this gate compares all three, and it compares them ACROSS industries:

      1. every industry's dev UI host default is distinct (grocery 8501,
         gas-station 8502, support 8503 — industry order);
      2. switch.sh's `UI_PORT_DEFAULT` for that industry equals the compose
         default, so the URL it prints is the port the stack actually publishes;
      3. the standalone test stack defaults its UI to the same host port as its
         dev stack (compose.test.yaml says so in prose), so a test stack cannot
         re-introduce the collision while the dev stack looks fixed.

    base/compose.yaml is deliberately out of scope. It is the legacy shared
    stack, not an industry `switch.sh dev` target, and it publishes on the
    grocery port by design; the invariant here is about the three stacks
    `switch.sh` starts side by side.

    The hand-written `docker run` examples in each `*/standalone/Dockerfile`
    header are out of scope too, and deliberately so: this gate compares the
    *defaults* a stack starts with, and a prose example is not one. Those
    headers are not read here, so do not assume a green run means they are
    current — when you move an industry's port, grep its Dockerfile header by
    hand (support's example published 8502, gas-station's port, until
    t_58b1d189).

    Run from the repo root: ``python tools/check_dev_ports.py``.
    Exit 0 = clean, 1 = two stacks claim one port or a copy of a default drifted.
"""

from __future__ import annotations

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
INDUSTRIES = ("grocery", "gas-station", "support")

# The UI container port is streamlit's 8501 in every stack; the HOST side is the
# default that collides. The env-var name is per industry, and a copy-pasted one
# (gas-station's var in support's file) would read the wrong operator override.
UI_CONTAINER_PORT = 8501
UI_VAR = {
    "grocery": "VERISIM_UI_PORT",
    "gas-station": "VERISIM_GAS_UI_PORT",
    "support": "VERISIM_SUPPORT_UI_PORT",
}

_SHORT_PORT = re.compile(
    r"^\$\{(?P<var>[A-Z0-9_]+):-(?P<host>\d+)\}:(?P<target>\d+)$")
_PLAIN_PORT = re.compile(r"^(?P<host>\d+):(?P<target>\d+)$")
_SWITCH_BRANCH = re.compile(r"^\s*(?P<name>[a-z-]+)\)\s*$")
_SWITCH_UI_DEFAULT = re.compile(r"^\s*UI_PORT_DEFAULT=(?P<port>\d+)\s*$", re.M)
_SWITCH_UI_VAR = re.compile(r"^\s*UI_PORT_VAR=(?P<var>[A-Z0-9_]+)\s*$", re.M)


def _ui_publish(spec: dict, where: str, problems: list[str]):
    """(env var or None, host default) for the service's 8501 publish."""
    ports = (spec or {}).get("ports") or []
    for entry in ports:
        if isinstance(entry, dict):                       # compose long syntax
            if int(entry.get("target", 0)) != UI_CONTAINER_PORT:
                continue
            published = str(entry.get("published", ""))
            plain = _PLAIN_PORT.match(f"{published}:{UI_CONTAINER_PORT}")
            if not plain:
                problems.append(
                    f"{where}: ui publishes `{published}` for container port "
                    f"{UI_CONTAINER_PORT}, which this check cannot read as a "
                    f"literal host default")
                return None, None
            return None, int(plain.group("host"))
        text = str(entry)
        short = _SHORT_PORT.match(text)
        if short and int(short.group("target")) == UI_CONTAINER_PORT:
            return short.group("var"), int(short.group("host"))
        plain = _PLAIN_PORT.match(text)
        if plain and int(plain.group("target")) == UI_CONTAINER_PORT:
            return None, int(plain.group("host"))
    problems.append(
        f"{where}: no publish for container port {UI_CONTAINER_PORT} — the stack "
        f"has no ui port for this check to compare")
    return None, None


def _switch_branch(script: str, industry: str) -> str | None:
    """The text of switch.sh's `industry)` case branch."""
    lines = script.splitlines()
    start = None
    for index, line in enumerate(lines):
        match = _SWITCH_BRANCH.match(line)
        if match and match.group("name") == industry:
            start = index + 1
            break
    if start is None:
        return None
    for end in range(start, len(lines)):
        if lines[end].strip() == ";;":
            return "\n".join(lines[start:end])
    return None


def check_industry(root: pathlib.Path, industry: str,
                   problems: list[str]) -> dict | None:
    """Read the three copies of one industry's UI default; report drift."""
    result: dict[str, int | str] = {"industry": industry}

    # (a) the from-source dev stack — `switch.sh dev`
    dev_path = root / industry / "compose.yaml"
    dev_rel = dev_path.relative_to(root)
    if not dev_path.is_file():
        problems.append(f"{dev_rel}: missing — the dev stack has no ui port to compare")
    else:
        import yaml
        doc = yaml.safe_load(dev_path.read_text()) or {}
        service = (doc.get("services") or {}).get(f"verisim-{industry}-dev-ui")
        if service is None:
            problems.append(
                f"{dev_rel}: service verisim-{industry}-dev-ui is missing — a dev "
                f"stack without its ui service cannot be compared")
        else:
            var, port = _ui_publish(service, f"{dev_rel}:verisim-{industry}-dev-ui",
                                    problems)
            expected_var = UI_VAR[industry]
            if var is not None and var != expected_var:
                problems.append(
                    f"{dev_rel}: verisim-{industry}-dev-ui reads ${{{var}}}, but this "
                    f"industry's UI override is {expected_var} — a copy-pasted "
                    f"variable name ignores the operator's override")
            if port is not None:
                result["dev"] = port

    # (b) the standalone test stack — `switch.sh test`
    test_path = root / industry / "compose.test.yaml"
    test_rel = test_path.relative_to(root)
    if not test_path.is_file():
        problems.append(
            f"{test_rel}: missing — the standalone test stack's ui default is "
            f"uncompared")
    else:
        import yaml
        doc = yaml.safe_load(test_path.read_text()) or {}
        service = (doc.get("services") or {}).get(f"verisim-{industry}-test")
        if service is None:
            problems.append(
                f"{test_rel}: service verisim-{industry}-test is missing — the "
                f"standalone stack cannot be compared")
        else:
            var, port = _ui_publish(service, f"{test_rel}:verisim-{industry}-test",
                                    problems)
            expected_var = UI_VAR[industry]
            if var is not None and var != expected_var:
                problems.append(
                    f"{test_rel}: verisim-{industry}-test reads ${{{var}}}, but this "
                    f"industry's UI override is {expected_var}")
            if port is not None:
                result["test"] = port

    # (c) switch.sh — the default it prints and exports, which wins over compose
    switch_path = root / "switch.sh"
    if not switch_path.is_file():
        problems.append("switch.sh: missing — the port it prints cannot be compared")
    else:
        branch = _switch_branch(switch_path.read_text(), industry)
        if branch is None:
            problems.append(
                f"switch.sh: no `{industry})` branch — switch.sh cannot start this "
                f"industry, so its default is uncompared")
        else:
            default = _SWITCH_UI_DEFAULT.search(branch)
            var = _SWITCH_UI_VAR.search(branch)
            if default is None:
                problems.append(
                    f"switch.sh: the {industry} branch declares no UI_PORT_DEFAULT")
            else:
                result["switch"] = int(default.group("port"))
            if var is None:
                problems.append(
                    f"switch.sh: the {industry} branch declares no UI_PORT_VAR, so "
                    f"the port it prints is never exported to compose")
            elif var.group("var") != UI_VAR[industry]:
                problems.append(
                    f"switch.sh: the {industry} branch exports "
                    f"{var.group('var')}, but {industry}/compose.yaml reads "
                    f"${{{UI_VAR[industry]}}} — the exported override never reaches "
                    f"the stack")

    # The same industry's copies must agree. compose.test.yaml's own comment says
    # its ports are the industry's, "as in compose.yaml".
    dev, test, switch = result.get("dev"), result.get("test"), result.get("switch")
    if dev is not None and switch is not None and dev != switch:
        problems.append(
            f"{industry}: switch.sh UI_PORT_DEFAULT={switch} disagrees with "
            f"{industry}/compose.yaml's UI default {dev} — switch.sh prints and "
            f"exports a port the stack does not publish")
    if dev is not None and test is not None and dev != test:
        problems.append(
            f"{industry}: the standalone test stack defaults its ui to {test}, "
            f"unlike the dev stack's {dev} — `switch.sh test {industry}` can "
            f"collide with another industry while the dev stack looks fixed")
    return result


def check(root: pathlib.Path = ROOT) -> tuple[list[str], dict[str, int]]:
    problems: list[str] = []
    defaults: dict[str, int] = {}
    for industry in INDUSTRIES:
        result = check_industry(root, industry, problems)
        if result and "dev" in result:
            defaults[industry] = result["dev"]

    # 1. no two industries may own the same dev UI host port.
    by_port: dict[int, list[str]] = {}
    for industry, port in defaults.items():
        by_port.setdefault(port, []).append(industry)
    for port, owners in sorted(by_port.items()):
        if len(owners) > 1:
            stacks = " + ".join(f"./switch.sh dev {owner}" for owner in owners)
            problems.append(
                f"dev ui host port {port} is claimed by {' and '.join(owners)} — "
                f"{stacks} cannot both be up (the second dies with "
                f"`Bind for 0.0.0.0:{port} failed: port is already allocated`)")
    return problems, defaults


def main(root: pathlib.Path | None = None) -> int:
    root = ROOT if root is None else pathlib.Path(root)
    problems, defaults = check(root)
    if problems:
        print("FAIL: the dev stacks do not agree on their UI host ports\n")
        for problem in problems:
            print(f"  - {problem}")
        print(
            "\nEach industry writes its UI host port three times — in "
            "compose.yaml, in\ncompose.test.yaml, and as switch.sh's "
            "UI_PORT_DEFAULT. All three must\nagree, and no two industries may "
            "claim the same host port: grocery 8501,\ngas-station 8502, support "
            "8503.")
        return 1
    rendered = ", ".join(f"{industry} {port}"
                         for industry, port in defaults.items())
    print("OK: every industry's dev UI host port is distinct and all three copies")
    print(f"    of each default agree ({rendered})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
