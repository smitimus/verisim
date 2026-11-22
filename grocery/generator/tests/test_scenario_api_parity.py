"""The API's scenario whitelist must agree with what each engine actually honours.

A scenario name lives in three places that nothing tied together:

  * the engine's per-name switch (`_apply_single_scenario` in grocery/support,
    the branch chain in gas-station's `get_scenario_context`), which decides
    what the name *does*,
  * `VALID_SCENARIOS` in ``base/api/main.py``, which decides whether the name is
    *reachable* at all through `POST /{industry}/generator/scenarios`,
    `.../scenario-schedules` and `PATCH /{industry}/generator/config`, and
  * the Streamlit UI's per-industry catalogue in ``base/ui/app.py``, which
    decides whether the operator is ever offered it.

When the whitelist and the engine drift, the engine keeps honouring a name that
the API refuses with a 400. Nothing fails: the endpoint simply says the scenario
does not exist, and
the only way to arm it is a direct `INSERT INTO control.active_scenarios`.
That is exactly what happened to `redemption_rush` (t_74280120 added it to the
grocery engine; the whitelist never learned it, found by t_ec2f1107) — and the
drift went the other way too: `grocery/config.yaml`'s cross-domain scenarios
(`inflation_pressure`, `severe_weather`, `supplier_disruption`,
`regional_peak`, `deep_discount`) had been documented in README.md as available
since verisim#12 while the API refused every one of them.

This test compares the two by parsing the source, not by importing the app:
the blocking CI test job installs pytest/psycopg2/faker/pyyaml and has no
fastapi, so `import main` would fail there while passing on a dev box.

Run:  python -m pytest grocery/generator/tests/test_scenario_api_parity.py -v
"""
import ast
import pathlib

import pytest

REPO = pathlib.Path(__file__).resolve().parents[3]

# Each industry's scenario engine: the module that maps a scenario NAME to its
# effect. Only these files special-case a name.
ENGINES = {
    "grocery": "grocery/generator/scenarios/scenario_engine.py",
    "gas-station": "gas-station/generator/scenarios/scenario_engine.py",
    "support": "support/generator/scenarios/scenario_engine.py",
}

API_SOURCE = "base/api/main.py"

# The Streamlit UI keeps its own catalogue of scenario cards (`SCENARIOS_BY_INDUSTRY`)
# and renders an Activate button per entry against the same routes — a third
# copy of the same list, and the one a human actually presses. It drifted too:
# the grocery tab offered only the six original scenarios.
UI_SOURCE = "base/ui/app.py"
UI_CATALOGUES = {
    "grocery": "GROCERY_SCENARIOS",
    "gas-station": "GAS_STATION_SCENARIOS",
    "support": "SUPPORT_SCENARIOS",
}

# Names the UI deliberately does not offer, each with the reason. An entry must
# still be an engine-honoured, API-accepted name (asserted below), so a stale
# exemption cannot silently hide a drift.
#
# Grocery is empty on purpose: `regional_peak` was the last exemption, and it
# expired when the scenario got a consumer (t_0d4f0365). An omission is only
# honest while the name changes nothing — the moment the effect is wired, the
# card belongs in the catalogue or the lever is unreachable for a human.
UI_OMITS: dict = {}

# The parameter each engine passes the scenario name in. A comparison against
# one of these identifiers is a scenario-name switch; `ctx.scenario_tag ==
# 'normal'` (an attribute, not a name) is deliberately not collected.
#
# `base` is gas-station's: its branch chain resolves the regime once
# (`base = _base_scenario(active_scenario)`) and then compares it, so the switch
# is `base == 'weekend'` rather than `active_scenario == 'weekend'` (t_3cb838fe).
SCENARIO_PARAMS = {"scenario_name", "active_scenario", "name", "scenario", "base"}

# Names the engine never special-cases because they are applied outside the
# per-name switch — they must still be reachable through the API.
#   * `normal` is the no-op baseline (the engine's `else` branch),
#   * `rush_hour` is automatic and stacks from `simulation_dt.hour`, so it is
#     never a branch in the switch, but switching it on (or scheduling it) is
#     how an operator pins a rush regime.
SHARED_NAMES = {"normal", "rush_hour"}


# ---------------------------------------------------------------------------
# Source readers
# ---------------------------------------------------------------------------

def _scenario_names_in_engine(path: pathlib.Path) -> set:
    """Every string constant an engine compares a scenario-name parameter to.

    Handles both `if scenario_name == 'x'` branch chains and a membership test
    `if scenario_name in {'x', 'y'}`, so a future engine shape is covered
    rather than silently skipped.
    """
    tree = ast.parse(path.read_text())
    names = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Compare):
            continue
        if not (isinstance(node.left, ast.Name) and node.left.id in SCENARIO_PARAMS):
            continue
        for op, comparator in zip(node.ops, node.comparators):
            if isinstance(op, (ast.Eq, ast.In)):
                names |= _string_constants(comparator)
    return names


def _string_constants(node) -> set:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return {node.value}
    if isinstance(node, (ast.Set, ast.Tuple, ast.List)):
        found = set()
        for element in node.elts:
            found |= _string_constants(element)
        return found
    return set()


def _valid_scenarios(source: pathlib.Path) -> dict:
    """`VALID_SCENARIOS` parsed out of the API source, without importing it."""
    tree = ast.parse(source.read_text())
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id == "VALID_SCENARIOS" for t in node.targets
        ):
            return {
                key.value: _string_constants(value)
                for key, value in zip(node.value.keys, node.value.values)
            }
    raise AssertionError(f"no module-level VALID_SCENARIOS in {source}")


def _engine_names(industry: str, repo: pathlib.Path = REPO) -> set:
    return _scenario_names_in_engine(repo / ENGINES[industry])


def _api_names(industry: str, repo: pathlib.Path = REPO) -> set:
    return _valid_scenarios(repo / API_SOURCE)[industry]


def _ui_catalogue(industry: str, repo: pathlib.Path = REPO) -> set:
    """The scenario keys the industry's Streamlit tab renders cards for."""
    wanted = UI_CATALOGUES[industry]
    tree = ast.parse((repo / UI_SOURCE).read_text())
    for node in tree.body:
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id == wanted
        ):
            assert isinstance(node.value, ast.Dict)
            return {key.value for key in node.value.keys}
    raise AssertionError(f"no module-level {wanted} in {UI_SOURCE}")


def _missing_from_api(industry: str, repo: pathlib.Path = REPO) -> set:
    """Engine-honoured names the API would refuse with a 400."""
    return _engine_names(industry, repo) - _api_names(industry, repo)


# ---------------------------------------------------------------------------
# The contract
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("industry", sorted(ENGINES))
def test_every_engine_scenario_is_reachable_through_the_api(industry):
    """The whitelist may not be narrower than the engine.

    A name the engine special-cases but the whitelist refuses is a lever the
    documentation advertises and the API rejects — the redemption_rush defect.
    """
    missing = _missing_from_api(industry)
    assert not missing, (
        f"{industry}: the scenario engine honours {sorted(missing)} but "
        f"VALID_SCENARIOS[{industry!r}] in {API_SOURCE} does not list them, so "
        f"POST /{industry}/generator/scenarios would answer 400 for "
        f"{sorted(missing)}. Add them to the whitelist (the engine already "
        f"merges them) or delete the branch."
    )


@pytest.mark.parametrize("industry", sorted(ENGINES))
def test_every_whitelisted_scenario_has_an_engine_branch(industry):
    """The whitelist may not be wider than the engine either.

    An accepted name with no branch falls through to the engine's `else` and
    changes nothing while `control.generator_state` reports it as active — a
    lever that reports success and does nothing.
    """
    unhandled = _api_names(industry) - _engine_names(industry) - SHARED_NAMES
    assert not unhandled, (
        f"{industry}: VALID_SCENARIOS[{industry!r}] accepts {sorted(unhandled)} "
        f"but the engine has no branch for them, so they are silently inert. "
        f"Implement the scenario or drop it from the whitelist."
    )


def test_the_whitelist_covers_every_industry_that_has_an_engine():
    """A new industry's engine without a whitelist entry gets a KeyError → 500."""
    valid = _valid_scenarios(REPO / API_SOURCE)
    assert set(valid) == set(ENGINES), (
        f"VALID_SCENARIOS declares {sorted(valid)}, the scenario engines are "
        f"{sorted(ENGINES)} — every engine needs a whitelist entry and vice versa"
    )


def test_redemption_rush_is_reachable():
    """The card's own acceptance, pinned by name (t_ec2f1107).

    The generic parity test above covers the class; this one survives a
    refactor that accidentally empties the grocery engine's branch list by
    deleting the scenario it cannot see. `redemption_rush` is the heavy
    points-spend A/B regime (t_74280120) and must be armable through the API.
    """
    assert "redemption_rush" in _engine_names("grocery")
    assert "redemption_rush" in _api_names("grocery")


def test_regional_peak_is_reachable_and_offered():
    """The per-store peak must stay armable AND pressable (t_0d4f0365).

    This name was the last deliberate omission from the grocery UI catalogue,
    because the engine filled `ctx.per_store_multipliers` and no model read it.
    Wiring the consumer (both channels' store draw) is what makes a card honest,
    so the omission had to go in the same change — a lever nobody is offered is
    as inert as one that reports success and moves nothing.
    """
    assert "regional_peak" in _engine_names("grocery")
    assert "regional_peak" in _api_names("grocery")
    assert "regional_peak" in _ui_catalogue("grocery")


@pytest.mark.parametrize("industry", sorted(ENGINES))
def test_the_ui_offers_exactly_the_scenarios_the_api_accepts(industry):
    """The Streamlit tab is the surface a human arms a scenario from.

    It renders one card per catalogue key and calls the same POST/DELETE routes,
    so a name the API accepts but the UI omits is invisible in the product, and a
    name the UI offers but the API refuses is a button that 400s.
    """
    offered = _ui_catalogue(industry)
    expected = _api_names(industry) - set(UI_OMITS.get(industry, {}))
    assert offered == expected, (
        f"{industry}: the UI tab offers {sorted(offered)}, the API accepts "
        f"{sorted(expected)}. Add the missing scenarios to "
        f"{UI_CATALOGUES[industry]} in {UI_SOURCE} (or remove the stale card)."
    )


def test_ui_exemptions_are_justified_and_really_omitted():
    """An exemption may only hide a name that exists and is deliberately absent."""
    for industry, omitted in UI_OMITS.items():
        for name, reason in omitted.items():
            assert reason.strip(), f"{industry}/{name}: an exemption needs a reason"
            assert name in _engine_names(industry), name
            assert name in _api_names(industry), name
            assert name not in _ui_catalogue(industry), (
                f"{industry}/{name}: listed as omitted but the UI offers it — "
                f"delete the exemption"
            )


# ---------------------------------------------------------------------------
# Which industries may PATCH the state column (t_5f448f49)
# ---------------------------------------------------------------------------

STATE_COLUMN_SET = "STATE_COLUMN_SCENARIO_INDUSTRIES"


def _module_set(source: pathlib.Path, name: str) -> set:
    """A module-level `NAME = {...}` (string constants) parsed, never imported."""
    tree = ast.parse(source.read_text())
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id == name for t in node.targets
        ):
            return _string_constants(node.value)
    raise AssertionError(f"no module-level {name} in {source}")


def _calls_get_active_scenario_names(path: pathlib.Path) -> bool:
    """True if the engine DEFINES or CALLS it — a docstring mention is neither.

    Parsed, not grepped. Two reasons. gas-station's engine explains in prose that
    grocery and support feed the column from `get_active_scenario_names()`; a
    substring scan read that sentence as a read of the tables, so gas-station
    landed in the table-driven set — the exact complement of the industries
    `PATCH {"active_scenario": …}` must accept (t_3cb838fe). And the reader is
    normally DEFINED in the engine (`grocery/support scenario_engine.py`) and
    called from `main.py`, while gas-station has neither shape — so both a
    `def` and a call count, and nothing else does.
    """
    tree = ast.parse(path.read_text())
    for node in ast.walk(tree):
        if (isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                and node.name == "get_active_scenario_names"):
            return True
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if isinstance(func, ast.Name):
            called = func.id
        elif isinstance(func, ast.Attribute):
            called = func.attr
        else:
            continue
        if called == "get_active_scenario_names":
            return True
    return False


def _engines_reading_the_scenario_tables(repo: pathlib.Path = REPO) -> set:
    """Industries whose engine derives the tag from `control.active_scenarios`.

    An engine that calls `get_active_scenario_names` reads the TABLES and then
    overwrites `control.generator_state.active_scenario` with the merged tag, so for
    that industry the column is a report of the last tick. An engine with no such
    call reads `state['active_scenario']` as its INPUT. That difference is what makes
    `PATCH .../generator/config {"active_scenario": …}` live for one industry and a
    lie for the others, so the expectation is derived from the engine source here
    rather than restated as a second hand-written list.

    The call is located by parsing, not by substring: a comment naming the
    function is not a read of the tables.
    """
    return {
        industry
        for industry, relative in ENGINES.items()
        if _calls_get_active_scenario_names(repo / relative)
    }


def test_the_config_patch_accepts_the_scenario_only_where_the_engine_reads_it():
    """A scenario lever must run, or be refused with the route that works.

    `PATCH /{industry}/generator/config {"active_scenario": "weekend"}` answered 200
    on grocery and was overwritten by the next tick: measured 2026-11-16, the column
    read `weekend` and 30 s later `rush_hour`, with `control.active_scenarios` empty
    throughout, so no regime ever ran (t_5f448f49). The route now refuses the field
    for every industry whose engine derives the tag from the tables
    (`STATE_COLUMN_SCENARIO_INDUSTRIES` in the API source), and the set of refused
    industries is the complement of the engines that read the tables.
    """
    table_driven = _engines_reading_the_scenario_tables()
    patched = _module_set(REPO / API_SOURCE, STATE_COLUMN_SET)
    assert table_driven == set(ENGINES) - patched, (
        f"{sorted(table_driven)} derive their scenario from control.active_scenarios "
        f"and overwrite control.generator_state.active_scenario every tick, so PATCH "
        f"active_scenario must be REFUSED for them; {STATE_COLUMN_SET} in "
        f"{API_SOURCE} is {sorted(patched)}, which accepts it for "
        f"{sorted(patched & table_driven) or 'nobody'} and refuses it for "
        f"{sorted(set(ENGINES) - table_driven - patched)}. An accepted name whose "
        f"engine overwrites it is the defect this card closed — and a refused one "
        f"whose engine reads it is a broken gas-station lever."
    )


def test_the_table_driven_industries_are_the_ones_the_card_named():
    """Pinned by name, so a refactor that empties both sides cannot pass.

    The defect was measured on grocery; the card covers support too, and support has
    no API suite of its own (the grocery image strips its routes). Naming them here
    keeps the contract explicit rather than emergent from `ENGINES`.
    """
    assert _engines_reading_the_scenario_tables() == {"grocery", "support"}
    assert _module_set(REPO / API_SOURCE, STATE_COLUMN_SET) == {"gas-station"}


def test_the_table_reader_detector_answers_for_the_code_not_the_prose(tmp_path):
    """A docstring that names the function is not a read of the tables.

    This is not hypothetical: gas-station's `manual_scenario` docstring explains
    that grocery and support feed the column from `get_active_scenario_names()`,
    and a substring scan counted that sentence as a read — putting gas-station in
    the table-driven set and failing the two tests above for a PR that only
    touched its engine (t_3cb838fe). All three real shapes are pinned here: the
    engine that DEFINES the reader (grocery/support), the engine that only calls
    it, and the engine that merely mentions it.
    """
    docstring_only = tmp_path / "docstring_only.py"
    docstring_only.write_text(
        'def f(active_scenario):\n'
        '    """Grocery reads this from get_active_scenario_names() instead."""\n'
        '    return active_scenario\n'
    )
    defines = tmp_path / "defines.py"
    defines.write_text(
        'def get_active_scenario_names(conn, sim_dt):\n'
        '    return []\n'
    )
    calls = tmp_path / "calls.py"
    calls.write_text(
        'def f(conn, sim_dt):\n'
        '    return get_active_scenario_names(conn, sim_dt)\n'
    )
    qualified_call = tmp_path / "qualified_call.py"
    qualified_call.write_text(
        'def f(engine, conn, sim_dt):\n'
        '    return engine.get_active_scenario_names(conn, sim_dt)\n'
    )

    assert _calls_get_active_scenario_names(docstring_only) is False
    assert _calls_get_active_scenario_names(defines) is True
    assert _calls_get_active_scenario_names(calls) is True
    assert _calls_get_active_scenario_names(qualified_call) is True


# ---------------------------------------------------------------------------
# The guard has teeth
# ---------------------------------------------------------------------------

def test_the_ui_catalogue_check_fails_when_the_tab_is_stale(tmp_path):
    """The grocery tab as it stood before this card: six cards, six scenarios."""
    repo = _copy_sources(tmp_path)
    ui = repo / UI_SOURCE
    ui.write_text(_replace_assignment(
        ui.read_text(),
        "GROCERY_SCENARIOS",
        'GROCERY_SCENARIOS = {\n'
        '    "normal": {}, "rush_hour": {}, "weekend": {}, "promotion": {},\n'
        '    "holiday_week": {}, "double_coupons": {},\n'
        '}',
    ))
    missing = (
        _api_names("grocery", repo)
        - _ui_catalogue("grocery", repo)
        - set(UI_OMITS.get("grocery", {}))
    )
    assert missing == {
        "inflation_pressure",
        "severe_weather",
        "supplier_disruption",
        "regional_peak",
        "deep_discount",
        "redemption_rush",
    }


def test_the_parity_check_fails_when_the_whitelist_is_stale(tmp_path):
    """Reproduce the reported defect: the pre-t_ec2f1107 grocery whitelist.

    Planted verbatim from ``main.py`` as it stood when the card was filed, so
    the check is watched failing on the shape it exists for — not merely
    asserted to pass on the fixed tree.
    """
    repo = _copy_sources(tmp_path)
    api = repo / API_SOURCE
    api.write_text(replace_grocery_whitelist(
        api.read_text(),
        '{"normal", "rush_hour", "weekend", "promotion", "holiday_week", "double_coupons"}',
    ))

    # The defect as measured 2026-11-16 on dev/106: the engine honoured six
    # names the whitelist refused, so six documented levers were unreachable.
    assert _missing_from_api("grocery", repo) == {
        "redemption_rush",
        "inflation_pressure",
        "severe_weather",
        "supplier_disruption",
        "regional_peak",
        "deep_discount",
    }


def test_the_parity_check_fails_when_the_whitelist_invents_a_name(tmp_path):
    """The reverse drift: an accepted name nobody implements."""
    repo = _copy_sources(tmp_path)
    api = repo / API_SOURCE
    api.write_text(replace_grocery_whitelist(
        api.read_text(),
        '{"normal", "rush_hour", "weekend", "promotion", "holiday_week", '
        '"double_coupons", "inflation_pressure", "severe_weather", '
        '"supplier_disruption", "regional_peak", "deep_discount", '
        '"redemption_rush", "moon_phase"}',
    ))
    assert _api_names("grocery", repo) - _engine_names("grocery", repo) - SHARED_NAMES == {"moon_phase"}


def _replace_assignment(source: str, name: str, replacement: str) -> str:
    """Replace a module-level assignment statement by its exact source span."""
    tree = ast.parse(source)
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == name for target in node.targets
        ):
            lines = source.splitlines(keepends=True)
            start = sum(len(line) for line in lines[: node.lineno - 1]) + node.col_offset
            end = sum(len(line) for line in lines[: node.end_lineno - 1]) + node.end_col_offset
            return source[:start] + replacement + source[end:]
    raise AssertionError(f"no module-level {name} assignment")


def replace_grocery_whitelist(source: str, replacement: str) -> str:
    """Replace the grocery set in VALID_SCENARIOS, whatever it currently holds.

    The AST gives the literal's exact source span; a text search does not —
    ``"grocery":`` appears earlier in ``main.py`` (the industry→database map),
    so a naive brace scan edits the wrong dictionary.
    """
    tree = ast.parse(source)
    dict_node = None
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id == "VALID_SCENARIOS" for t in node.targets
        ):
            assert isinstance(node.value, ast.Dict)
            dict_node = node.value
            break
    assert dict_node is not None, "no module-level VALID_SCENARIOS"
    for key, value in zip(dict_node.keys, dict_node.values):
        if isinstance(key, ast.Constant) and key.value == "grocery":
            assert isinstance(value, ast.Set)
            lines = source.splitlines(keepends=True)
            start = sum(len(line) for line in lines[: value.lineno - 1]) + value.col_offset
            end = sum(len(line) for line in lines[: value.end_lineno - 1]) + value.end_col_offset
            return source[:start] + replacement + source[end:]
    raise AssertionError("the grocery whitelist entry is gone from VALID_SCENARIOS")


def _copy_sources(tmp_path: pathlib.Path) -> pathlib.Path:
    """A repo copy holding just what the checkers read."""
    repo = tmp_path / "repo"
    for relative in (*ENGINES.values(), API_SOURCE, UI_SOURCE):
        target = repo / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text((REPO / relative).read_text())
    return repo


# ---------------------------------------------------------------------------
# The PATCH contract's guard has teeth too
# ---------------------------------------------------------------------------

def _patch_contract_is_consistent(repo: pathlib.Path) -> bool:
    """The assertion under test, as a value, so a mutation can be watched failing."""
    table_driven = _engines_reading_the_scenario_tables(repo)
    patched = _module_set(repo / API_SOURCE, STATE_COLUMN_SET)
    return table_driven == set(ENGINES) - patched


def test_the_patch_contract_check_fails_when_the_api_accepts_a_table_driven_engine(tmp_path):
    """Watch the check fail on the defect it exists for: the pre-fix API accepted all.

    Before t_5f448f49 the route accepted `active_scenario` for every industry, i.e.
    `STATE_COLUMN_SCENARIO_INDUSTRIES` behaved like all three. Planted here so the
    guard is proven against that shape rather than only asserted to pass on the fix.
    """
    repo = _copy_sources(tmp_path)
    api = repo / API_SOURCE
    api.write_text(_replace_assignment(
        api.read_text(), STATE_COLUMN_SET,
        f'{STATE_COLUMN_SET} = {{"gas-station", "grocery", "support"}}',
    ))
    assert not _patch_contract_is_consistent(repo)


def test_the_patch_contract_check_fails_when_an_engine_stops_reading_the_tables(tmp_path):
    """The other direction: the expectation follows the ENGINE, not a second list.

    If support's engine ever read `state['active_scenario']` instead of the tables,
    its PATCH would become live and the API's refusal would be the broken lever — so
    the check has to notice without anyone editing the expected set.
    """
    repo = _copy_sources(tmp_path)
    engine = repo / ENGINES["support"]
    source = engine.read_text()
    assert "get_active_scenario_names(" in source
    engine.write_text(source.replace("get_active_scenario_names(", "_previous_names("))
    assert not _patch_contract_is_consistent(repo)
