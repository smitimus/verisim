"""
Which scenario cards the Scenarios tab should light.

gas-station keeps its scenario in ONE column,
`control.generator_state.active_scenario`, and `main.run_tick` overwrites it each
tick with the tag it derived — which is a COMPOSITE, '+'-joined string like
`weekend+rush_hour`. (Grocery and support do not have this shape: they keep one
row per scenario in `control.active_scenarios` / `control.scenario_schedules`,
so their sets arrive already split.)

So this column has to be split before it can be compared against a single
scenario key. Before this, `_scenarios()` wrapped the whole string in a
one-element set, so a composite matched nothing and NO card lit its "Active"
badge while the generator was running two regimes (t_3cb838fe).

It lives here rather than inline in `app.py` so it is importable without
Streamlit: `app.py` is a ~2800-line module that the generator test environment
cannot import (streamlit is deliberately not a generator dependency), and a test
that had to import it would skip in CI and pin nothing.
"""
from typing import Set


def active_scenario_names(active_scenario) -> Set[str]:
    """The scenario names an `active_scenario` value lights a badge for.

    Accepts the raw column value, which may be a composite (`'weekend+rush_hour'`),
    a single name, the legacy ratcheted value (`'rush_hour+rush_hour+...'`), or
    an absent/blank value — the column is `NOT NULL DEFAULT 'normal'`, but the
    API patch accepts anything in `VALID_SCENARIOS` and a pre-t_3cb838fe volume
    can hold the accumulated string, so the predicate cannot assume a
    well-formed tag.

    Duplicates collapse (it returns a set), padding is stripped, and an empty or
    unusable value resolves to `{'normal'}` so the tab still shows the baseline
    state instead of rendering with nothing lit.
    """
    if not active_scenario:
        return {'normal'}
    names = {name.strip() for name in str(active_scenario).split('+') if name.strip()}
    return names or {'normal'}
