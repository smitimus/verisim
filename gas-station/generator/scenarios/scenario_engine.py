"""
Scenario engine — determines the active generation context for each tick.

A ScenarioContext bundles together:
  - volume_multiplier  : float applied to base transaction counts
  - active_promotions  : list of (category, discount_pct) for POS discounts
  - fuel_price_modifier: float applied on top of current DB fuel prices (1.0 = no change)
  - scenario_tag       : string written to every transaction for downstream analysis

The tag is a SET of names, composed — never accumulated (t_3cb838fe)
====================================================================
`control.generator_state.active_scenario` is not just an input: `main.run_tick`
writes the derived tag straight back into that column, so the *next* tick reads
back whatever the *previous* tick produced. That makes tag composition a
feedback loop, and the old `f'{tag}+rush_hour'` grew without bound inside it —
five rush hours produced `rush_hour+rush_hour+rush_hour+rush_hour+rush_hour`
(49 chars) and the sixth raised `StringDataRightTruncation` against the
`VARCHAR(50)` column, which (with no rollback in the retry path) killed the
generator for the life of the container.

So composition is now `add_tag`/`compose_tag`: a set union, idempotent and
order-stable. Re-stamping the same regime twice yields the same string, and the
write-back can never lengthen the value it was given.

Grocery and support feed this same column from `get_active_scenario_names()`
(`control.active_scenarios` + `control.scenario_schedules`) rather than from a
derived tag, so their composition is idempotent already — but they write back
the same merged tag with the same `+`-joins and the same `VARCHAR(50)` column,
so the guard belongs here as one shared helper rather than three private copies.
"""
from dataclasses import dataclass, field
from typing import List, Tuple
from datetime import datetime
import logging

from config import Config

log = logging.getLogger('gas-generator.scenarios')

# The widest tag any DEPLOYED column admits. `control.generator_state.active_scenario`,
# `pos.transactions.scenario_tag`, `fuel.transactions.scenario_tag` and
# `control.generation_stats.scenario_tag` are all `VARCHAR(50)`.
#
# This is deliberately the SCHEMA width, not a fresh number we would like.
# `schema.sql` only ever runs on a volume's first bootstrap (t_b17da778), so
# widening the column in the DDL would give a fresh volume headroom and leave
# every reused CI/deploy volume — the ones that actually accumulate the bad
# value — on `VARCHAR(50)` forever. The guarantee therefore has to live in the
# code, on the single value every writer shares.
SCENARIO_TAG_MAX_LEN = 50

_TAG_SEPARATOR = '+'


def compose_tag(*parts) -> str:
    """Union scenario names into one stable tag — idempotent, never cumulative.

    `compose_tag('rush_hour', 'rush_hour')` == `'rush_hour'`, and
    `compose_tag('weekend', 'rush_hour')` == `'weekend+rush_hour'` regardless of
    argument order, so a tag can be stamped from the same inputs as many times
    as there are rush hours without ever growing (t_3cb838fe).

    Empty and `'normal'` are dropped: a tag with any other name in it is not a
    normal day, so keeping `normal` alongside would claim otherwise. A tag that
    is only `normal` collapses to `'normal'`.

    Insertion order is preserved (not sorted) so the tag reads in the order the
    regimes stack, which is the order a reader would reason about them in; the
    first argument is the manual scenario and later arguments are the automatic
    ones stacked on top, exactly as the branch order has always applied them.
    """
    seen: List[str] = []
    for raw in parts:
        if raw is None:
            continue
        for name in str(raw).split(_TAG_SEPARATOR):
            name = name.strip()
            if not name or name == 'normal' or name in seen:
                continue
            seen.append(name)
    return _TAG_SEPARATOR.join(seen) if seen else 'normal'


def add_tag(current: str, name: str) -> str:
    """Stack one more regime onto `current` without duplicating it.

    The single call every 'rush hour stacks on top of whatever is active' branch
    makes. `add_tag('rush_hour', 'rush_hour')` == `'rush_hour'`, which is the
    property the write-back loop needed and did not have.
    """
    return compose_tag(current, name)


def fit_tag(tag: str) -> str:
    """Trim a tag to `SCENARIO_TAG_MAX_LEN` at a NAME boundary, loudly.

    Truncation happens on the separator, so a trimmed tag is still a set of whole
    scenario names — `weekend+promotion` rather than `weekend+promo`, which
    would be a name no producer ever emits and a consumer can never match. If the
    first name alone cannot fit, the value is replaced outright rather than
    sliced mid-word.

    This is a backstop, not the mechanism: with composition idempotent the tag
    is bounded by the number of DISTINCT regimes, so reaching this is a sign that
    scenarios were added without re-checking the budget. That is why it warns
    instead of truncating quietly — support's `ctx.scenario_tag[:50]`
    (support/generator/main.py) is the shape this deliberately does not copy,
    because a silently half-written regime name is a tag no reader can join on
    and no test can predict.
    """
    if len(tag) <= SCENARIO_TAG_MAX_LEN:
        return tag
    kept: List[str] = []
    for name in tag.split(_TAG_SEPARATOR):
        candidate = name if not kept else _TAG_SEPARATOR.join(kept + [name])
        if len(candidate) > SCENARIO_TAG_MAX_LEN:
            break
        kept.append(name)
    trimmed = _TAG_SEPARATOR.join(kept) if kept else tag[:SCENARIO_TAG_MAX_LEN]
    log.warning(
        "Scenario tag exceeds the %d-char column and was trimmed to %d chars: "
        "%r -> %r. Composition is a set union, so this means more distinct "
        "scenarios are live than the column can hold — either widen "
        "generator_state.active_scenario / *.scenario_tag in schema.sql (a "
        "FRESH bootstrap only, t_b17da778) or shorten the scenario names.",
        SCENARIO_TAG_MAX_LEN, len(trimmed), tag, trimmed)
    return trimmed


def manual_scenario(active_scenario: str) -> str:
    """Strip the DERIVED (hour-derived) regimes, leaving the operator's choice.

    This is the root-cause fix for the ratchet in t_3cb838fe.

    `control.generator_state.active_scenario` is both an INPUT (the UI/API patch
    that selects a regime, base/api/main.py `generator_config`) and an OUTPUT
    (`run_tick` writes the tag it derived there, so /status and the UI can show
    it). In gas-station the output is fed back as the next tick's input, which
    makes composition a closed feedback loop. Grocery and support do not have
    this loop: they read their inputs from `control.active_scenarios` /
    `control.scenario_schedules` via `get_active_scenario_names()` and only
    *mirror* the result into this display column.

    So the tag is split by ownership, and only the manual half is an input:

        manual  = what the operator selected (or the scenario in force when the
                  volume was backfilled)
        derived = what the CLOCK says: rush hour is a pure function of
                  `simulation_dt.hour in cfg.scenarios.rush_hour_hours`, applied
                  automatically below on every tick.

    Without this split, `rush_hour` latches: once the 08:00 tick writes
    `rush_hour` back, every later tick of the day reads it as a manual scenario,
    so 09:00, 14:00 and 23:00 all report `rush_hour` and — because a manual
    `rush_hour` matches no `elif` and falls through to the plain `else` — the
    column claims a commute peak that is not happening. Measured against the
    pre-fix code, hours 08/09/14/23 all reported `rush_hour`.

    `rush_hour` stays in `VALID_SCENARIOS` and stays selectable: it is still a
    legal operator choice, and selecting it at 14:00 tags the afternoon
    `rush_hour`. It simply no longer *arrives* there by itself.
    """
    manual = [name for name in compose_tag(active_scenario).split(_TAG_SEPARATOR)
              if name not in DERIVED_SCENARIOS]
    return _TAG_SEPARATOR.join(manual) if manual else 'normal'


def _base_scenario(tag: str) -> str:
    """The regime a composite tag was built FROM — the part with behaviour.

    A tag is ordered: the manual scenario is stamped first and the automatic
    regimes (rush hour) stack on after it, so the base is the first MANUAL name.
    Names the product can simulate (`SIMULATED_SCENARIOS`) win over descriptive
    ones, so a tag that somehow begins with `rush_hour` still resolves its base
    correctly when a manual scenario is also present — a tag like
    `rush_hour+weekend` is one the old code could not have produced, but a
    hand-edited row or a future reorder must not silently disable the weekend
    multiplier.

    Returns `'normal'` for an empty, `normal`, or unrecognised tag, so the
    caller's `else` branch handles all three identically.
    """
    for name in manual_scenario(tag).split(_TAG_SEPARATOR):
        if name in SIMULATED_SCENARIOS:
            return name
    return 'normal'


# The scenarios this generator actually simulates. A tag component outside this
# set is descriptive only — it is preserved in the tag, never branched on.
SIMULATED_SCENARIOS = frozenset({'normal', 'promotion', 'fuel_spike', 'weekend'})

# The regimes the CLOCK applies, not the operator. They are re-derived from
# `simulation_dt` on every tick, so they are stripped from the input before the
# manual branch selection — see `manual_scenario`.
DERIVED_SCENARIOS = frozenset({'rush_hour'})


@dataclass
class ScenarioContext:
    volume_multiplier: float = 1.0
    active_promotions: List[Tuple[str, float]] = field(default_factory=list)
    fuel_price_modifier: float = 1.0
    scenario_tag: str = 'normal'


def get_scenario_context(
    active_scenario: str,
    volume_multiplier_override: float,
    simulation_dt: datetime,
    cfg: Config,
) -> ScenarioContext:
    """
    Build a ScenarioContext for this tick.

    Arguments:
        active_scenario         : scenario name from control.generator_state
        volume_multiplier_override : raw multiplier from control.generator_state
        simulation_dt           : the datetime being simulated (wall clock in realtime)
        cfg                     : loaded Config object

    `active_scenario` may already be a composite tag, because `main.run_tick`
    writes the tag derived here straight back into `control.generator_state` and
    the next tick reads it again. The branches below therefore match the BASE
    regime — the part of the tag this product can actually simulate — and never
    the whole string: the old `if active_scenario == 'promotion'` compared
    against the full column value, so once `promotion+rush_hour` had been
    written back the very next tick matched no branch at all and silently fell
    through to the `else` — no discount categories, no weekend multiplier, no
    fuel modifier — while still reporting the stale tag. Base extraction is what
    makes the write-back loop closed.
    """
    ctx = ScenarioContext()
    base = _base_scenario(active_scenario)
    # The tag is rebuilt from the MANUAL half plus whatever the clock adds below
    # — never carried over from the incoming string. Rebuilding (rather than
    # appending to what arrived) is what makes the write-back idempotent: the
    # value written by the last tick cannot contribute anything the value written
    # by this tick would not also contribute, so the tag's length stops depending
    # on history. That is the whole of t_3cb838fe.
    #
    # `fit_tag` at the source, rather than at each of the four write sites: the
    # tag reaches `generator_state.active_scenario`,
    # `pos.transactions.scenario_tag`, `fuel.transactions.scenario_tag` and
    # `generation_stats.scenario_tag`, and bounding it here means none of those
    # can be handed a value their own `VARCHAR(50)` rejects. A
    # `StringDataRightTruncation` on any one of them took the whole generator
    # down, so the bound belongs where the value is built rather than at four
    # call sites that each have to remember.
    #
    # Applied to the manual half AND again to the composed result below, so the
    # invariant is structural rather than emergent: idempotent composition keeps
    # the tag short only because the manual half can emit at most
    # `weekend+promotion+fuel_spike`, which is a property of today's
    # `VALID_SCENARIOS` and not of this function. A hand-written 50-char
    # `active_scenario` (the column's own ceiling) plus `+rush_hour` would exceed
    # it otherwise.
    ctx.scenario_tag = fit_tag(manual_scenario(active_scenario))

    # --- Base scenario logic ---
    if base == 'promotion':
        ctx.volume_multiplier = volume_multiplier_override
        ctx.active_promotions = [
            (cat, cfg.scenarios.promotion_discount_pct)
            for cat in cfg.scenarios.promotion_categories
        ]

    elif base == 'fuel_spike':
        ctx.volume_multiplier = volume_multiplier_override
        ctx.fuel_price_modifier = 1.0 + cfg.scenarios.fuel_spike_increase_pct

    elif base == 'weekend':
        ctx.volume_multiplier = volume_multiplier_override * cfg.scenarios.weekend_multiplier

    else:
        # normal, rush_hour, or any custom scenario
        ctx.volume_multiplier = volume_multiplier_override

    # --- Compound: rush hour stacks on top of whatever is active ---
    # `add_tag`, not string interpolation: this branch runs on every rush hour
    # and its output is fed back into it on the next tick (t_3cb838fe).
    if simulation_dt.hour in cfg.scenarios.rush_hour_hours:
        ctx.volume_multiplier *= cfg.scenarios.rush_hour_multiplier
        # `fit_tag` around the composed value, not just the manual half, so the
        # `VARCHAR(50)` invariant holds for whatever arrives — including a
        # hand-edited `active_scenario` already sitting at the column's ceiling.
        ctx.scenario_tag = fit_tag(add_tag(ctx.scenario_tag, 'rush_hour'))

    # --- Time-of-day weight from hourly_weights list ---
    hour_weight = cfg.volumes.hourly_weights[simulation_dt.hour]
    ctx.volume_multiplier *= (hour_weight * 24)  # normalise: mean weight = 1/24, multiply back

    # --- Day-of-week multiplier ---
    dow = simulation_dt.strftime('%A').lower()
    ctx.volume_multiplier *= cfg.volumes.day_of_week_multipliers.get(dow, 1.0)

    return ctx
