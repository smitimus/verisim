"""
Scenario engine — determines the active generation context for each tick.

ScenarioContext bundles:
  - volume_multiplier    : applied to base transaction counts
  - active_promotions    : list of (department_name, discount_pct)
  - coupon_multiplier    : scalar applied to coupon savings (double coupon events)
  - scenario_tag         : written to every transaction for downstream analysis

Multiple scenarios can be active simultaneously. Their effects are merged:
  - volume_multiplier : multiplicative across all active scenarios
  - active_promotions : union of all departments
  - coupon_multiplier : max across all active scenarios
  - scenario_tag      : joined with '+' (e.g. 'promotion+holiday_week')

AUTOMATIC CALENDAR. Two automatic layers, both computed from `simulation_dt`
rather than from a human switching a scenario on:

  - the holiday calendar (`_get_holiday_multiplier`, below)
  - the synthetic weather series (t_2ab1fb0a), passed in as
    `weather_effect` — the day's aggregate read back from `weather.daily` by
    `models.weather.day_effect`. It is a parameter, not a database read: this
    is the one volume law both channels sample from, and the covariate must be
    the row an analyst joins on, not a second derivation of it.
"""
from dataclasses import dataclass, field
from typing import List, Optional, Tuple, Dict
from datetime import datetime, date

import psycopg2.extras

from config import Config


# How far a day's demand modifier must sit below 1.0 before the day is worth
# tagging as weather-driven (t_2ab1fb0a). A front's edge days land at ~0.9 and
# the heat term nudges even a clear summer day off 1.0, so an exact test would
# tag most of the calendar and make the tag useless for isolating real storms.
WEATHER_TAG_EPSILON = 0.05


# ---------------------------------------------------------------------------
# Automatic seasonal calendar
# ---------------------------------------------------------------------------

def _nth_weekday_of_month(year: int, month: int, weekday: int, n: int) -> date:
    """Return the nth occurrence of weekday (0=Mon … 6=Sun) in a given month."""
    count = 0
    for day in range(1, 32):
        try:
            d = date(year, month, day)
        except ValueError:
            break
        if d.weekday() == weekday:
            count += 1
            if count == n:
                return d
    raise ValueError(f"No {n}th weekday {weekday} in {year}-{month:02d}")


def _last_weekday_of_month(year: int, month: int, weekday: int) -> date:
    """Return the last occurrence of weekday in a given month."""
    result = None
    for day in range(1, 32):
        try:
            d = date(year, month, day)
        except ValueError:
            break
        if d.weekday() == weekday:
            result = d
    return result


def _get_holiday_multiplier(sim_dt: datetime) -> Tuple[float, str]:
    """
    Returns (multiplier, tag) for automatic US grocery seasonal events.
    Stacks on top of whatever manual scenario is active.
    Returns (1.0, '') when no holiday applies.
    """
    d = sim_dt.date()
    y, m, day = d.year, d.month, d.day

    # Thanksgiving week (4th Thursday of November ± 3 days) — biggest grocery week
    try:
        thanksgiving = _nth_weekday_of_month(y, 11, 3, 4)
        if abs((d - thanksgiving).days) <= 3:
            return 2.0, 'thanksgiving_week'
    except ValueError:
        pass

    # Christmas Eve & Day (Dec 23–25)
    if m == 12 and day in (23, 24, 25):
        return 1.9, 'christmas'

    # Pre-Christmas shopping week (Dec 20–22)
    if m == 12 and 20 <= day <= 22:
        return 1.6, 'pre_christmas'

    # New Year's Eve (Dec 31)
    if m == 12 and day == 31:
        return 1.6, 'new_years_eve'

    # Super Bowl Sunday (1st Sunday of February)
    try:
        super_bowl = _nth_weekday_of_month(y, 2, 6, 1)
        if d == super_bowl:
            return 1.7, 'super_bowl'
    except ValueError:
        pass

    # Memorial Day weekend (last Monday of May ± 2 days)
    try:
        mem_day = _last_weekday_of_month(y, 5, 0)
        if mem_day and abs((d - mem_day).days) <= 2:
            return 1.4, 'memorial_day_weekend'
    except ValueError:
        pass

    # Independence Day (Jul 3–4)
    if m == 7 and day in (3, 4):
        return 1.5, 'independence_day'

    # Labor Day weekend (1st Monday of September ± 2 days)
    try:
        labor_day = _nth_weekday_of_month(y, 9, 0, 1)
        if labor_day and abs((d - labor_day).days) <= 2:
            return 1.4, 'labor_day_weekend'
    except ValueError:
        pass

    # Halloween (Oct 30–31) — candy season
    if m == 10 and day in (30, 31):
        return 1.3, 'halloween'

    return 1.0, ''


# ---------------------------------------------------------------------------
# DB helpers — fetch active scenarios for a given sim_dt
# ---------------------------------------------------------------------------

def get_active_scenario_names(conn, sim_dt: datetime) -> List[str]:
    """
    Return the combined list of manually activated scenarios plus any
    scenario_schedules that cover sim_dt's date.
    """
    sim_date = sim_dt.date()
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT scenario_name FROM control.active_scenarios ORDER BY activated_at")
        manual = [r['scenario_name'] for r in cur.fetchall()]

        cur.execute(
            """
            SELECT DISTINCT scenario_name
            FROM control.scenario_schedules
            WHERE start_date <= %s AND end_date >= %s
            ORDER BY scenario_name
            """,
            (sim_date, sim_date),
        )
        scheduled = [r['scenario_name'] for r in cur.fetchall()]

    # Merge: scheduled first, then manual (manual overrides if duplicate)
    seen = set()
    result = []
    for name in scheduled + manual:
        if name not in seen:
            seen.add(name)
            result.append(name)
    return result if result else ['normal']


# ---------------------------------------------------------------------------
# Main scenario context
# ---------------------------------------------------------------------------

@dataclass
class ScenarioContext:
    volume_multiplier: float = 1.0
    active_promotions: List[Tuple[str, float]] = field(default_factory=list)
    coupon_multiplier: float = 1.0
    scenario_tag: str = 'normal'

    # Cross-domain effect modifiers (verisim#12)
    price_modifier: float = 1.0              # scale price change magnitude (inflation=1.15)
    attendance_modifier: float = 1.0          # scale timeclock attendance rate (weather=0.75)
    supply_disruption: bool = False           # trigger ordering shortfalls + transport delays
    labor_multiplier: float = 1.0             # scale scheduled headcount (holiday=1.2)
    shrinkage_modifier: float = 1.0           # scale shrinkage event rate (supplier_disruption=1.3)
    loyalty_engagement_modifier: float = 1.0  # scale coupon/deal usage probability
    # Scale the probability that a member spends points at the till
    # (t_74280120). Separate from `loyalty_engagement_modifier`, which moves
    # coupon/deal usage — a heavy-redemption regime must be measurable on its
    # own in the A/B harness, not inferred from a coupon lift.
    loyalty_redemption_modifier: float = 1.0
    # Per-store volume overrides (`regional_peak`): {store identifier ->
    # multiplier}. Read by `store_volume_weights` below, which is the ONE place
    # that turns this map into something a model draws from — both channels use
    # it for the store they pick for each transaction, so the peak reaches
    # `pos.transactions.location_id` and `online.orders.location_id` together.
    per_store_multipliers: Dict[str, float] = field(default_factory=dict)

    # Synthetic weather (t_2ab1fb0a). The day's WEATHER volume response, which
    # is NOT the same number as the manual `severe_weather` scenario's: a mild
    # front and a total storm both move demand, and the automatic series scales
    # it continuously where the scenario applies one flat factor. Kept in its
    # own field so the two effects stay distinguishable — folding weather into
    # volume_multiplier would make a weather day indistinguishable from a
    # promotion day in `scenario_tag`, and the covariate is the whole point of
    # the table.
    weather_volume_modifier: float = 1.0
    # The day's condition (`clear`, `rain`, `severe_storm`, …) and its mean
    # severity, kept for the scenario tag and for downstream attribution.
    weather_condition: str = ''
    weather_severity: float = 0.0


# ---------------------------------------------------------------------------
# Per-store volume — the consumer for `ctx.per_store_multipliers`
# ---------------------------------------------------------------------------

def store_volume_weights(
    scenario: ScenarioContext,
    store_locations: Optional[List[Dict]],
) -> Optional[List[float]]:
    """Per-store sampling weights for `regional_peak`, or None when unarmed.

    `regional_peak` merges `{identifier: multiplier}` into
    `ctx.per_store_multipliers` (t_0d4f0365); this function is the one place
    that turns that map into something a model can draw from. Both channels call
    it before their per-transaction store draw, so one tick's POS and online
    volume move to the same stores — they sell the same shelf, and a second copy
    of this arithmetic is how the two channels' volume laws drifted apart before
    t_94bbf1ce/t_eb31c99f.

    An identifier matches a store by its `location_id` (as a string — YAML
    cannot hold a UUID) or, case-insensitively, by its `name`. Names are what
    the shipped default uses: `hr.locations.location_id` is `gen_random_uuid()`,
    so a static `config.yaml` can never name a store by id.

    Returning None when nothing resolves is deliberate — the callers then keep
    their plain `random.choice`, so a generator with no peak armed consumes the
    RNG exactly as it did before this lever had a consumer, and an id map
    pointing at a previous data dir's stores degrades to "no effect" instead of
    a crash.

    A non-positive multiplier is clamped to 0.0 (a store the peak closed). If
    every store lands at 0.0 the regime would leave the chain with no traffic at
    all, which this generator cannot represent; the weights are then ignored
    rather than raising `ValueError` inside the tick loop.
    """
    multipliers = getattr(scenario, 'per_store_multipliers', None)
    if not isinstance(multipliers, dict) or not multipliers or not store_locations:
        # A non-mapping is "this caller's context has no per-store overrides" —
        # duck-typed contexts and stubs in the tests are free to answer any
        # unknown attribute with 1.0, and resolving that as a map would be a
        # crash inside the tick loop.
        return None

    by_id = {str(key): float(value) for key, value in multipliers.items()}
    by_name = {str(key).strip().lower(): float(value) for key, value in multipliers.items()}

    weights = []
    for store in store_locations:
        value = by_id.get(str(store.get('location_id')))
        if value is None:
            value = by_name.get(str(store.get('name', '')).strip().lower())
        weights.append(max(0.0, value) if value is not None else 1.0)

    if sum(weights) <= 0 or all(w == 1.0 for w in weights):
        # Nothing resolved, or everything resolved to "no change" — both are
        # the unarmed regime, and the caller must keep the plain random.choice.
        return None
    return weights


def per_store_volume_factor(
    scenario: ScenarioContext,
    store_locations: Optional[List[Dict]],
) -> float:
    """How much a per-store scenario multiplies the CHAIN's tick volume.

    The mean of the weight vector, and it is the mean rather than a sum for a
    reason: a peak at two of three stores must ADD demand, not take it from the
    third. The tick's count is scaled by this factor and each store then draws
    its normalised share, so a store's expected volume is
    `count / N * its_own_multiplier` — the named stores gain exactly their
    multiplier, an unnamed store is held at baseline, and the chain total rises
    by the average boost. (Without the factor a 1.4/1.2/1.0 peak would leave the
    unlisted store at 0.72x of its usual volume, reading as a regression at the
    store that simply was not in the region.)

    Returns 1.0 for the unarmed regime.
    """
    weights = store_volume_weights(scenario, store_locations)
    if not weights:
        return 1.0
    return sum(weights) / len(weights)


def _apply_single_scenario(
    scenario_name: str,
    cfg: Config,
    ctx: ScenarioContext,
) -> None:
    """Merge a single scenario's effects into ctx in-place.

    This function carries the scenario's OWN effects only. The operator's manual
    `volume_multiplier` lever (control.generator_state) is applied by
    `get_scenario_context` once, after every active scenario has merged, for two
    reasons: a regime with no volume effect of its own (`redemption_rush`,
    `supplier_disruption`, …) used to ignore the lever entirely — it reported
    through `/status` and changed nothing — and a compound regime
    (`promotion+weekend`) used to apply it once per active name. Attribution
    belongs to the scenario's effects, not to the manual override.
    """
    if scenario_name == 'promotion':
        ctx.labor_multiplier = max(ctx.labor_multiplier, cfg.scenarios.promotion_labor_multiplier)
        for dept in cfg.scenarios.promotion_departments:
            if not any(p[0] == dept for p in ctx.active_promotions):
                ctx.active_promotions.append((dept, cfg.scenarios.promotion_discount_pct))

    elif scenario_name == 'holiday_week':
        ctx.volume_multiplier *= cfg.scenarios.holiday_week_multiplier
        ctx.labor_multiplier = max(ctx.labor_multiplier, cfg.scenarios.holiday_labor_multiplier)
        ctx.coupon_multiplier = max(ctx.coupon_multiplier, 1.5)

    elif scenario_name == 'double_coupons':
        ctx.coupon_multiplier = max(ctx.coupon_multiplier, cfg.scenarios.double_coupon_multiplier)
        ctx.loyalty_engagement_modifier = max(ctx.loyalty_engagement_modifier, 1.5)

    elif scenario_name == 'weekend':
        ctx.volume_multiplier *= cfg.scenarios.weekend_multiplier
        ctx.labor_multiplier = max(ctx.labor_multiplier, cfg.scenarios.weekend_labor_multiplier)

    elif scenario_name == 'inflation_pressure':
        ctx.price_modifier = max(ctx.price_modifier, cfg.scenarios.inflation_price_modifier)
        ctx.loyalty_engagement_modifier = min(ctx.loyalty_engagement_modifier, cfg.scenarios.inflation_loyalty_modifier)

    elif scenario_name == 'severe_weather':
        ctx.volume_multiplier *= cfg.scenarios.weather_volume_multiplier
        ctx.attendance_modifier = min(ctx.attendance_modifier, cfg.scenarios.weather_attendance_modifier)
        ctx.supply_disruption = True

    elif scenario_name == 'supplier_disruption':
        ctx.supply_disruption = True
        ctx.shrinkage_modifier = max(ctx.shrinkage_modifier, cfg.scenarios.supply_disruption_shrinkage_modifier)

    elif scenario_name == 'regional_peak':
        # Identifiers, not resolved weights: which store an identifier names is
        # a property of the data dir, so `store_volume_weights` resolves this
        # against the store list the caller passes to `get_scenario_context`.
        ctx.per_store_multipliers = {**ctx.per_store_multipliers, **cfg.scenarios.regional_peak_stores}

    elif scenario_name == 'deep_discount':
        ctx.price_modifier = min(ctx.price_modifier, cfg.scenarios.deep_discount_price_modifier)
        ctx.loyalty_engagement_modifier = max(ctx.loyalty_engagement_modifier, 1.3)

    elif scenario_name == 'redemption_rush':
        # Points-spend-heavy regime (t_74280120). Only the redemption
        # probability moves: volume, price and coupon behavior stay at the
        # baseline, so an A/B run attributes the change to points redemption.
        ctx.loyalty_redemption_modifier = max(
            ctx.loyalty_redemption_modifier, cfg.scenarios.redemption_rush_modifier)

    else:
        # 'normal', 'rush_hour', or an unknown name — no effect of its own.
        # The manual volume override is applied by the caller for every regime.
        pass


def get_scenario_context(
    scenario_names: List[str],
    volume_multiplier_override: float,
    simulation_dt: datetime,
    cfg: Config,
    weather_effect: Optional[Dict[str, float]] = None,
    store_locations: Optional[List[Dict]] = None,
) -> ScenarioContext:
    """
    Build a ScenarioContext for this tick from a list of active scenario names.
    Scenarios are merged multiplicatively for volume; promotions are unioned.

    `weather_effect` is the day's aggregate read back from `weather.daily`
    (`models.weather.day_effect`, or None when the series is off or the day has
    no rows). It is a PARAMETER rather than a database read because this
    function is the single volume law both channels sample from and every
    caller already holds a connection: reading the covariate here would put a
    second source of it in the scenario layer, and the row that scales a tick
    must be the row an analyst joins on. main.py reads it once per tick and
    passes it down, exactly as it passes `volume_multiplier_override`.

    `store_locations` is the same rule for the same reason: a per-store scenario
    (`regional_peak`) holds identifiers, and only the caller's store list can say
    which store one names. Passing it here keeps `volume_multiplier` one number
    for the whole chain — the models get the per-store SPLIT from
    `store_volume_weights`, which they cannot apply to a count they have already
    been handed.
    """
    ctx = ScenarioContext()

    # Filter out 'normal' before processing; add back if nothing else present
    active = [s for s in scenario_names if s != 'normal']
    if not active:
        active = ['normal']

    for name in active:
        _apply_single_scenario(name, cfg, ctx)

    # The manual `volume_multiplier` lever (control.generator_state, set through
    # PATCH /{industry}/generator/config) scales EVERY regime exactly once. It
    # lives here rather than in `_apply_single_scenario` because that function
    # merges a scenario's own effects: while it owned the lever, a regime with no
    # volume effect (redemption_rush, supplier_disruption, inflation_pressure, …)
    # silently ignored it — `/status` reported 8 and the tick stayed at baseline —
    # and a compound regime multiplied it once per active name. This is the same
    # shape `support/generator/scenarios/scenario_engine.py` has always used.
    ctx.volume_multiplier *= volume_multiplier_override

    # A per-store regime's effect on the CHAIN total (t_0d4f0365). The models
    # apply the per-store split themselves via `store_volume_weights`; this is
    # the other half of the pair, and both halves are needed or the peak would
    # either steal traffic from the unnamed stores or change nothing at all.
    # Applied here, beside the manual lever, because it scales the tick's count
    # exactly once for the same reason that lever does.
    ctx.volume_multiplier *= per_store_volume_factor(ctx, store_locations)

    # Build scenario tag from all non-normal scenarios
    non_normal = [s for s in active if s != 'normal']
    ctx.scenario_tag = '+'.join(non_normal) if non_normal else 'normal'

    # Automatic seasonal calendar — stacks on top of manual scenarios
    holiday_mult, holiday_tag = _get_holiday_multiplier(simulation_dt)
    if holiday_mult > 1.0:
        ctx.volume_multiplier *= holiday_mult
        if ctx.scenario_tag == 'normal':
            ctx.scenario_tag = holiday_tag
        else:
            ctx.scenario_tag = f'{ctx.scenario_tag}+{holiday_tag}'

    # Rush hour stacks on top
    if simulation_dt.hour in cfg.scenarios.rush_hour_hours:
        ctx.volume_multiplier *= cfg.scenarios.rush_hour_multiplier
        if ctx.scenario_tag == 'normal':
            ctx.scenario_tag = 'rush_hour'
        else:
            ctx.scenario_tag = f'{ctx.scenario_tag}+rush_hour'

    # Hourly weight normalisation
    hour_weight = cfg.volumes.hourly_weights[simulation_dt.hour]
    ctx.volume_multiplier *= (hour_weight * 24)

    # Day-of-week multiplier
    dow = simulation_dt.strftime('%A').lower()
    ctx.volume_multiplier *= cfg.volumes.day_of_week_multipliers.get(dow, 1.0)

    # Automatic weather (t_2ab1fb0a) — stacks on top of everything above, and
    # multiplicative like the rest. The persisted row's own modifier is
    # authoritative: recomputing it here would be exactly the second source of
    # truth the row exists to prevent, and the number that scales a tick must
    # be the number an analyst joins on.
    if weather_effect:
        demand = float(weather_effect.get('demand_modifier', 1.0))
        ctx.weather_volume_modifier = demand
        ctx.volume_multiplier *= demand
        # `min`, not assignment: a day can only remove attendance, and a
        # manual scenario already on the books (severe_weather → 0.75) must
        # win over a milder automatic day.
        ctx.attendance_modifier = min(
            ctx.attendance_modifier,
            float(weather_effect.get('attendance_modifier', 1.0)))
        ctx.weather_condition = str(weather_effect.get('condition_code', ''))
        ctx.weather_severity = float(weather_effect.get('severity_index', 0.0))
        # Only a day that actually cost footfall is tagged, so a reader can
        # still isolate real weather days with one string test. A clear day
        # stays `normal` — the covariate lives in weather.daily, not in a tag,
        # and tagging every day would drown the tag column.
        if demand < 1.0 - WEATHER_TAG_EPSILON and weather_effect.get('is_severe_day'):
            ctx.scenario_tag = (
                'weather_severe' if ctx.scenario_tag == 'normal'
                else f'{ctx.scenario_tag}+weather_severe')

    return ctx
