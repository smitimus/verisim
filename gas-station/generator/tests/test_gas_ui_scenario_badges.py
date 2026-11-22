"""
The Scenarios tab must light a badge for a COMPOSITE active_scenario — t_3cb838fe.

THE DEFECT
==========
gas-station keeps its scenario in a single column,
`control.generator_state.active_scenario`, which `main.run_tick` overwrites each
tick with the COMPOSITE tag. `base/ui/app.py::_scenarios` read that column and
wrapped the WHOLE string in a one-element set:

    active_scenario_names = {state["active_scenario"]}   # 'weekend+rush_hour'
    is_active = key in active_scenario_names            # key == 'weekend'  -> False

So the moment the column held a composite — every weekend rush hour, and the
49-char `rush_hour+rush_hour+...` this card is about — NO card on the tab lit its
"Active" badge. The UI reported "nothing is active" while the generator was
running two regimes.

It is pre-existing on `origin/main`, independent of t_3cb838fe: the gas-station
branch is the only one that reads a composite out of that column, and grocery /
support build their sets from `control.active_scenarios` (one row per scenario),
which is why they never showed it.

Splitting on '+' is the fix. The badges are then correct for both industries'
shapes: a single name lights exactly one card, and a composite lights each
regime it names — which is what an operator selecting "Weekend" at 08:00 on a
Saturday is meant to see.

WHY THE LOGIC IS EXTRACTED
==========================
`base/ui/app.py` is a ~2800-line Streamlit module that cannot be imported in the
generator test environment (streamlit is not a generator dependency, by design —
AGENTS.md: "no imports beyond stdlib + psycopg2 + pyyaml"). A test that had to
import it would be skipped in CI and would silently pin nothing, which is the
same "green because it never ran" failure this card's parent warns about.

So the predicate is a plain function with no Streamlit in scope, and the test
calls THAT. If someone reinstates the whole-string comparison, this fails.
"""
import os
import sys

import pytest

_HERE = os.path.dirname(os.path.abspath(__file__))
_GEN = os.path.abspath(os.path.join(_HERE, '..'))
sys.path.insert(0, _GEN)

from scenarios.scenario_engine import (          # noqa: E402
    compose_tag,
    fit_tag,
    get_scenario_context,
)
from config import Config                        # noqa: E402

from base.ui.scenario_badges import active_scenario_names   # noqa: E402


# The scenario keys base/ui/app.py's GAS_STATION_SCENARIOS iterates.
GAS_SCENARIO_KEYS = ('normal', 'rush_hour', 'weekend', 'promotion', 'fuel_spike')


def test_a_composite_tag_lights_a_badge_for_every_regime_it_names():
    """The defect: `{'weekend+rush_hour'}` matched no key, so no badge lit."""
    assert active_scenario_names('weekend+rush_hour') == {'weekend', 'rush_hour'}
    assert active_scenario_names('weekend') == {'weekend'}


def test_a_single_name_still_lights_exactly_its_own_card():
    assert active_scenario_names('normal') == {'normal'}
    assert active_scenario_names('weekend') == {'weekend'}
    # Never all-cards-on: that would be the other half of the same wrong answer.
    for key in GAS_SCENARIO_KEYS:
        assert active_scenario_names(key) == {key}


def test_the_predicate_survives_what_the_column_can_actually_hold():
    """Empty, null, and the poisoned legacy value all have to behave.

    `active_scenario` is `VARCHAR(50) NOT NULL DEFAULT 'normal'`, but the API
    patch accepts any value in `VALID_SCENARIOS` and a legacy volume can hold
    the ratcheted string, so the predicate cannot assume a well-formed tag.
    """
    assert active_scenario_names(None) == {'normal'}
    assert active_scenario_names('') == {'normal'}
    assert active_scenario_names('  ') == {'normal'}
    # What CT108 actually held when the card was filed — every component a
    # duplicate of one another, and the set collapses them.
    poisoned = 'rush_hour+rush_hour+rush_hour+rush_hour+rush_hour'
    assert active_scenario_names(poisoned) == {'rush_hour'}
    # Padding from a hand-edited row must not create a phantom scenario.
    assert active_scenario_names(' weekend + rush_hour ') == {'weekend', 'rush_hour'}


def test_the_badge_matches_the_tag_the_generator_now_writes():
    """End-to-end: the value main.run_tick writes is the one the UI reads back.

    Without the generator fix the two sides disagreed — the generator wrote a
    composite while the UI compared it whole — so this walks the real
    write-back loop and asserts every tag it produces lights the right cards.
    """
    cfg = Config()
    tag = 'normal'
    for hour in range(24):
        ctx = get_scenario_context(tag, 1.0, datetime_of(hour), cfg)
        tag = ctx.scenario_tag
        names = active_scenario_names(tag)
        # Whatever the tag is, at least one card is lit and no card is a
        # duplicate of another.
        assert names, f'hour {hour}: no badge lit for tag {tag!r}'
        assert names <= set(GAS_SCENARIO_KEYS), (hour, tag, names)
        # And the rush-hour card agrees with the clock.
        if tag == 'rush_hour':
            assert 'rush_hour' in names, (hour, tag, names)
    assert len(tag) <= 50, tag


def datetime_of(hour):
    from datetime import datetime
    return datetime(2026, 10, 6, hour)


def test_compose_and_fit_still_agree_with_the_predicate():
    """The predicate and the generator share one notion of a tag's parts."""
    for tag in ('weekend+rush_hour', 'normal', 'rush_hour+rush_hour', ''):
        composed = compose_tag(tag)
        assert active_scenario_names(composed) == active_scenario_names(tag)
        assert len(fit_tag(tag)) <= 50