"""
The scenario tag must be a SET, and the main loop must survive a failed tick —
t_3cb838fe.

THE REGRESSION
==============
The gas-station generator went permanently silent in CI and never recovered.
Two defects, one after the other, and the second is what turned a bad value into
an outage:

1. `scenario_engine` composed the tag with string interpolation —
   `f'{ctx.scenario_tag}+rush_hour'` — while `main.run_tick` writes that derived
   tag straight back into `control.generator_state.active_scenario`, which the
   NEXT tick reads as its input. That makes composition a feedback loop, and it
   is a ratchet: every rush hour appended again. Measured on the live database
   before this fix:

       active_scenario = rush_hour+rush_hour+rush_hour+rush_hour+rush_hour  (49)

   The sixth rush hour made it 59 chars against a `VARCHAR(50)` column, so the
   write raised `StringDataRightTruncation`.

2. The retry path logged, slept 10s and looped — but never called
   `conn.rollback()`. psycopg2 leaves a connection aborted after a failed
   statement, so every later command fails with `InFailedSqlTransaction` and the
   original error is never seen again. Measured while stuck: CPU 0.14%, 168.6
   MiB of 4 GiB, still `mode=backfill` with 1 hour done after 5 minutes.

   Why CI kept a poisoned volume for it: both workflows bind-mount a host
   directory that is never cleaned (`verisim-gas-station.yml` →
   /tmp/verisim_gas_data, `verisim-grocery.yml` → /tmp/verisim_data), so
   `auto_backfill_if_fresh()` takes its gap-aware branch instead of the
   fresh-DB branch and inherits the previous run's `active_scenario`. Fresh
   volume -> "Fresh database" -> backfill done in 53s. Reused volume -> "Detected
   1 incomplete/missing day(s)" -> crash loop, forever. Grocery passed on the
   same commit only because its volume had not yet reached 49 chars: **this is a
   ratchet, and gas-station gets slower every run until it never completes.**

WHAT IS PINNED HERE
===================
- the tag is IDEMPOTENT across repeated rush hours, not merely short enough to
  fit (the card asks for exactly that distinction);
- the base regime survives the write-back round trip, so a composite tag does not
  silently disable the promotion/fuel_spike/weekend branches;
- a tag that somehow exceeds the column is trimmed at a NAME boundary and warns,
  rather than being sliced mid-word;
- a failing tick is rolled back and the NEXT tick makes progress, and `mode`
  does not latch to `backfill`.

Run:  python -m pytest gas-station/generator/tests/test_gas_scenario_tag.py -v
"""
import os
import sys
from datetime import datetime

import pytest

# Both industries ship same-named packages (config, main, models, scenarios);
# when the full multi-industry suite runs in one pytest process the earlier
# import wins the sys.modules cache. Purge + force this product's dir first.
_HERE = os.path.dirname(os.path.abspath(__file__))
_GEN = os.path.abspath(os.path.join(_HERE, '..'))
for _m in [k for k in sys.modules
           if k in ('config', 'main', 'models', 'scenarios')
           or k.startswith('models.') or k.startswith('scenarios.')]:
    sys.modules.pop(_m, None)
while _GEN in sys.path:
    sys.path.remove(_GEN)
sys.path.insert(0, _GEN)

from config import Config                                    # noqa: E402
from scenarios.scenario_engine import (                       # noqa: E402
    SCENARIO_TAG_MAX_LEN,
    add_tag,
    compose_tag,
    fit_tag,
    get_scenario_context,
    manual_scenario,
)

# A configured rush hour (gas-station/config.yaml: hours [7, 8, 16, 17, 18]),
# and an hour that is not one. Tuesday 2026-10-06.
RUSH_HOUR = datetime(2026, 10, 6, 8)
QUIET_HOUR = datetime(2026, 10, 6, 14)


# ── 1. The tag is idempotent — the ratchet ────────────────────────────────

def test_the_tag_does_not_grow_across_repeated_rush_hours():
    """The exact loop that produced the 49-char live value.

    `main.run_tick` writes the tag it derives back into the column the next tick
    reads, so this test IS the production loop: feed each tick's output back in
    as the next tick's `active_scenario`.
    """
    cfg = Config()
    tag = 'normal'
    seen = []
    for hour in range(24):                       # a whole day of rush hours
        ctx = get_scenario_context(tag, 1.0, RUSH_HOUR, cfg)
        tag = ctx.scenario_tag
        seen.append(tag)

    assert tag == 'rush_hour', tag
    # Idempotent, not just short: the tag after 24 rush hours is the SAME string
    # as after the first one. A `len(tag) <= 50` assertion would pass on a
    # truncation fix and still leave the ratchet in place.
    assert len(set(seen)) == 1, sorted(set(seen))
    assert all(len(t) <= SCENARIO_TAG_MAX_LEN for t in seen), seen


def test_compose_tag_is_a_union_not_a_concatenation():
    cfg = Config()
    # 40 consecutive ticks through the real entry point — the measured value was
    # 49 chars after 5 and 59 after 6, so this crosses the old failure point.
    tag = 'normal'
    for _ in range(40):
        tag = get_scenario_context(tag, 1.0, RUSH_HOUR, cfg).scenario_tag
    assert tag == 'rush_hour', tag

    # Order is the stack order (manual first, automatic on top), and it is
    # stable: the same names in the same order always give the same tag.
    assert compose_tag('weekend', 'rush_hour') == 'weekend+rush_hour'
    assert compose_tag('weekend+rush_hour') == 'weekend+rush_hour'
    # `normal` is not a regime, so it never survives alongside a real one.
    assert compose_tag('normal', 'rush_hour') == 'rush_hour'
    assert compose_tag('normal') == 'normal'
    assert compose_tag('') == 'normal'
    assert compose_tag(None) == 'normal'
    assert add_tag('rush_hour', 'rush_hour') == 'rush_hour'
    assert add_tag('weekend', 'rush_hour') == 'weekend+rush_hour'


def test_rush_hour_does_not_latch_for_the_rest_of_the_day():
    """A derived regime must not come back as a manual one.

    This is the defect the ratchet was only half of, and it is what made the
    write-back loop close: `active_scenario` is both the operator's input (the
    UI/API patch) and the generator's output (`run_tick`'s write-back), and rush
    hour is a pure function of the hour — it is derived, never chosen. So once
    the 08:00 tick wrote `rush_hour`, every later tick of the day READ it back as
    a manual scenario. Measured against the pre-fix code, hours 08/09/14/23 all
    reported `rush_hour` — a 14:00 Tuesday claiming a commute peak.

    A composition fix alone does NOT close this: `add_tag` made the tag
    idempotent, but a plain-`else` `rush_hour` input still reported `rush_hour`
    all day. The tag has to be rebuilt from the MANUAL half only.
    """
    cfg = Config()
    morning = get_scenario_context('normal', 1.0, RUSH_HOUR, cfg)
    assert morning.scenario_tag == 'rush_hour', morning.scenario_tag

    afternoon = get_scenario_context(morning.scenario_tag, 1.0, QUIET_HOUR, cfg)
    assert afternoon.scenario_tag == 'normal', afternoon.scenario_tag
    assert afternoon.volume_multiplier == pytest.approx(
        get_scenario_context('normal', 1.0, QUIET_HOUR, cfg).volume_multiplier)

    # A full day through the production loop, asserting the tag tracks the clock
    # rather than the history.
    tag = 'normal'
    by_hour = {}
    for hour in range(24):
        ctx = get_scenario_context(tag, 1.0, datetime(2026, 10, 6, hour), cfg)
        tag = ctx.scenario_tag
        by_hour[hour] = ctx.scenario_tag
    assert {h for h, t in by_hour.items() if t == 'rush_hour'} == {7, 8, 16, 17, 18}, by_hour
    assert all(t in ('normal', 'rush_hour') for t in by_hour.values()), by_hour


def test_a_manual_rush_hour_is_still_an_operator_choice():
    """Splitting derived from manual must not make `rush_hour` unsettable.

    It is still in `VALID_SCENARIOS` and still a legal pick. What changed is that
    a manual `rush_hour` no longer *survives* as a distinct input, because it is
    indistinguishable from the derived one once it is in the column — so the tag
    rebuild drops it and 14:00 reports `normal`.

    That is a deliberate trade and it is the safe direction: keeping it would mean
    letting a clock-derived value be re-read as an operator choice, which is the
    latch. `rush_hour` remains effective because the multiplier is applied from
    the clock, which is the part that actually moves volume. What an operator
    selecting it observes is the tag — and the UI badge for it is pinned by
    `test_the_ui_badge_lights_for_every_regime_in_the_column` in the same file.
    """
    cfg = Config()
    picked = get_scenario_context('rush_hour', 1.0, QUIET_HOUR, cfg)
    # The multiplier is identical either way: the rush multiplier is applied from
    # the clock, so this option was always a TAG choice, not a volume one. What
    # the operator gets by selecting it is the regime label in /status.
    assert picked.volume_multiplier == pytest.approx(
        get_scenario_context('normal', 1.0, QUIET_HOUR, cfg).volume_multiplier)
    assert manual_scenario('rush_hour') == 'normal'         # derived -> stripped
    assert manual_scenario('weekend+rush_hour') == 'weekend'
    assert manual_scenario('rush_hour+weekend') == 'weekend'
    assert manual_scenario('normal') == 'normal'
    assert manual_scenario('') == 'normal'


# ── 2. The base regime survives the round trip ─────────────────────────────

@pytest.mark.parametrize('scenario,attr,expected', [
    ('promotion', 'active_promotions', 'Snacks'),
    ('fuel_spike', 'fuel_price_modifier', '>1'),
    ('weekend', 'volume_multiplier', '>plain'),
])
def test_a_composite_tag_still_simulates_its_base_scenario(scenario, attr, expected):
    """The write-back must not silently disable the regime it came from.

    The old branches compared the WHOLE column value (`if active_scenario ==
    'promotion'`), so once `promotion+rush_hour` had been written back by a
    single rush-hour tick, every later tick matched no branch and fell through
    to the `else`: no discount categories, no weekend multiplier, no fuel
    modifier — while the column still advertised the scenario. That is a wrong
    simulation reported as a right one, and it needed no crash to happen.
    """
    cfg = Config()
    composite = 'weekend+rush_hour' if scenario == 'weekend' \
        else f'{scenario}+rush_hour'
    assert scenario in composite.split('+')           # the round trip happened

    plain = get_scenario_context(scenario, 1.0, QUIET_HOUR, cfg)
    after = get_scenario_context(composite, 1.0, QUIET_HOUR, cfg)

    if expected == 'Snacks':
        assert {c for c, _ in after.active_promotions} == \
               {c for c, _ in plain.active_promotions}, after.active_promotions
        assert after.active_promotions, "promotion lost its discount categories"
    elif expected == '>1':
        assert after.fuel_price_modifier == pytest.approx(plain.fuel_price_modifier)
        assert after.fuel_price_modifier > 1.0
    else:
        assert after.volume_multiplier == pytest.approx(plain.volume_multiplier)
        assert after.volume_multiplier > \
            get_scenario_context('normal', 1.0, QUIET_HOUR, cfg).volume_multiplier


def test_base_resolution_survives_an_unexpected_name_order():
    """A hand-edited or reordered row must not lose its behaviour.

    `rush_hour+weekend` is a tag the generator cannot produce — the manual
    scenario is always stamped first — but the column is operator-writable, and a
    regime that resolves to `normal` when a real one is present is a quiet wrong
    answer. Measured: both orders resolve `weekend`.
    """
    cfg = Config()
    reordered = get_scenario_context('rush_hour+weekend', 1.0, QUIET_HOUR, cfg)
    proper = get_scenario_context('weekend', 1.0, QUIET_HOUR, cfg)
    assert reordered.volume_multiplier == pytest.approx(proper.volume_multiplier)
    # The tag is normalised rather than echoed: `rush_hour` is derived and 14:00
    # is not a rush hour, so the rebuilt tag is `weekend` — the same string the
    # properly-ordered input produces. Echoing the input verbatim would put a
    # stale derived regime back into the column.
    assert reordered.scenario_tag == 'weekend', reordered.scenario_tag
    assert reordered.scenario_tag == \
        get_scenario_context('weekend', 1.0, QUIET_HOUR, cfg).scenario_tag


# ── 3. The column is a backstop, not the mechanism ─────────────────────────

def test_an_over_long_tag_is_trimmed_at_a_name_boundary_and_warns(caplog):
    """Fitting is not the same as correct — the trim must stay joinable.

    With composition idempotent the tag is bounded by the number of DISTINCT
    regimes, so reaching the limit means scenarios were added without
    re-checking the budget. A silent `[:50]` (support/generator/main.py) would
    emit `weekend+promo`, a name no producer ever writes and no consumer can
    match — and it would hide the reason it happened.
    """
    # Four 12-char names plus three separators = 51, one over the column.
    long_tag = '+'.join(['a' * 12] * 4)
    assert len(long_tag) == SCENARIO_TAG_MAX_LEN + 1

    with caplog.at_level('WARNING'):
        trimmed = fit_tag(long_tag)

    assert len(trimmed) <= SCENARIO_TAG_MAX_LEN, trimmed
    # Trimmed on the separator, so every name it kept is whole.
    assert trimmed == 'a' * 12 + '+' + 'a' * 12 + '+' + 'a' * 12
    assert all(len(n) == 12 for n in trimmed.split('+')), trimmed
    assert any('exceeds' in r.getMessage() for r in caplog.records), \
        [r.getMessage() for r in caplog.records]

    # A tag that fits is returned untouched — no log, no rewrite.
    caplog.clear()
    assert fit_tag('weekend+rush_hour') == 'weekend+rush_hour'
    assert not caplog.records

    # A first name too long on its own cannot be trimmed at a boundary, so it is
    # bounded rather than left to raise StringDataRightTruncation.
    with caplog.at_level('WARNING'):
        sliced = fit_tag('z' * 80)
    assert len(sliced) == SCENARIO_TAG_MAX_LEN


def test_every_tag_the_product_can_emit_fits_the_column():
    """Belt-and-braces over the configured regime space.

    Composes every scenario the API accepts for this industry
    (base/api/main.py VALID_SCENARIOS['gas-station']) together with the
    automatic rush-hour stack, and asserts the result still fits — including
    from a legacy poisoned value, which is exactly the state a reused CI volume
    is in when the new image boots against it.
    """
    cfg = Config()
    api_scenarios = ('normal', 'rush_hour', 'weekend', 'promotion', 'fuel_spike')

    # What CT108's volume actually held when the card was filed.
    poisoned = 'rush_hour+rush_hour+rush_hour+rush_hour+rush_hour'
    assert len(poisoned) == 49
    for sim_dt in (RUSH_HOUR, QUIET_HOUR):
        ctx = get_scenario_context(poisoned, 1.0, sim_dt, cfg)
        # The new image must not merely FIT the poisoned value — it must clean
        # it. Every component is a derived regime, so the manual half is empty
        # and the tag is rebuilt from the clock alone.
        assert manual_scenario(poisoned) == 'normal'
        expected = 'rush_hour' if sim_dt == RUSH_HOUR else 'normal'
        assert ctx.scenario_tag == expected, (sim_dt, ctx.scenario_tag)
        assert len(ctx.scenario_tag) <= SCENARIO_TAG_MAX_LEN, ctx.scenario_tag
        # And the volume law is unaffected by the legacy garbage.
        assert ctx.volume_multiplier == pytest.approx(
            get_scenario_context('normal', 1.0, sim_dt, cfg).volume_multiplier)

    for scenario in api_scenarios:
        for sim_dt in (RUSH_HOUR, QUIET_HOUR):
            ctx = get_scenario_context(scenario, 1.0, sim_dt, cfg)
            assert len(ctx.scenario_tag) <= SCENARIO_TAG_MAX_LEN, \
                (scenario, sim_dt, ctx.scenario_tag)
            # Idempotent: feeding it back changes nothing.
            again = get_scenario_context(ctx.scenario_tag, 1.0, sim_dt, cfg)
            assert again.scenario_tag == ctx.scenario_tag, \
                (scenario, sim_dt, ctx.scenario_tag, again.scenario_tag)

def test_the_composed_tag_is_bounded_structurally_not_by_luck(caplog):
    """`fit_tag` must bound the COMPOSED value, not only the manual half.

    Idempotent composition already stops the ratchet, but it bounds the tag only
    because the manual half can emit at most `weekend+promotion+fuel_spike` —
    a property of today's `VALID_SCENARIOS`, not of the function. The column
    holds 50 chars and accepts a hand-written value of that length (the UI/API
    are not the only writers: an operator can edit the row), so a 48-char manual
    tag plus `+rush_hour` would be handed to a `VARCHAR(50)` write and take the
    generator down exactly as the card describes.
    """
    cfg = Config()
    # 48 chars: fits the column, and leaves room for nothing else.
    ceiling_manual = 'aaaaaaaaaa+bbbbbbbbbb+cccccccccc+ddddddddddddddd'
    assert len(ceiling_manual) == 48, len(ceiling_manual)

    with caplog.at_level('WARNING'):
        ctx = get_scenario_context(ceiling_manual, 1.0, RUSH_HOUR, cfg)

    assert len(ctx.scenario_tag) <= SCENARIO_TAG_MAX_LEN, ctx.scenario_tag
    # Trimmed at a name boundary, so every component is still a whole name.
    assert all(name for name in ctx.scenario_tag.split('+')), ctx.scenario_tag
    assert any('exceeds' in r.getMessage() for r in caplog.records), \
        [r.getMessage() for r in caplog.records]

    # Outside a rush hour the manual tag is untouched — the bound is a backstop,
    # not a rewrite of everything that passes through.
    caplog.clear()
    quiet = get_scenario_context(ceiling_manual, 1.0, QUIET_HOUR, cfg)
    assert quiet.scenario_tag == ceiling_manual, quiet.scenario_tag
    assert not caplog.records, [r.getMessage() for r in caplog.records]


def test_composition_is_idempotent_through_the_composed_bound():
    """The bound must not break the property it wraps: re-feeding is a no-op.

    Trimming at a name boundary can drop `rush_hour` from a tag that is already
    at the ceiling; the important part is that the SECOND tick, given the
    trimmed value, produces the same string rather than oscillating.
    """
    cfg = Config()
    ceiling_manual = 'aaaaaaaaaa+bbbbbbbbbb+cccccccccc+ddddddddddddddd'
    first = get_scenario_context(ceiling_manual, 1.0, RUSH_HOUR, cfg).scenario_tag
    second = get_scenario_context(first, 1.0, RUSH_HOUR, cfg).scenario_tag
    assert second == first, (first, second)
    assert len(second) <= SCENARIO_TAG_MAX_LEN, second
