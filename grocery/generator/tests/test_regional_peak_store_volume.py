"""`regional_peak` must MOVE ROWS, not only stamp a tag (t_0d4f0365).

The scenario filled `ctx.per_store_multipliers` and every store kept generating
at baseline volume: the name was whitelisted, armed, tagged onto
`pos.transactions.scenario_tag`, and a no-op. This module pins the consumer, and
it is written so that deleting the consumer fails it — the shape t_ec2f1107 was
filed for ("a lever that reports success and changes nothing") is only closed by
a test that can go red.

The law, and why it is two halves:

  * `store_volume_weights()` is the per-store SPLIT — the store draw each
    channel already makes (`random.choice(store_locations)`) is weighted by the
    store's multiplier;
  * `per_store_volume_factor()` is the CHAIN total — the mean of those weights,
    folded into `ctx.volume_multiplier`.

Together they mean a store's expected volume is `count / store_count * its own
multiplier`: named stores gain exactly their multiplier, an UNNAMED store stays
at baseline (a peak in one region must not read as a sales collapse in another),
and the chain total rises by the average boost.

Run:  python -m pytest grocery/generator/tests/test_regional_peak_store_volume.py -v
"""
import os
import random
import sys
from datetime import datetime
from unittest.mock import patch

import pytest

# `models/` is the generator's own import root inside the image (`from models
# import pos`), so the real modules have to be imported this way — a
# re-implementation would pin the test, not the code.
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from config import Config  # noqa: E402
from models import online, pos  # noqa: E402
from scenarios.scenario_engine import (  # noqa: E402
    per_store_volume_factor,
    store_volume_weights,
    get_scenario_context,
)

SIM_DT = datetime(2026, 3, 11, 12, 0, 0)   # a Wednesday midday

STORES = [
    {'location_id': '11111111-1111-1111-1111-111111111111', 'name': 'Mega Lo Mart #1'},
    {'location_id': '22222222-2222-2222-2222-222222222222', 'name': 'Mega Lo Mart #2'},
    {'location_id': '33333333-3333-3333-3333-333333333333', 'name': 'Mega Lo Mart #3'},
]

# The shipped default (config.yaml -> scenarios.regional_peak.stores).
PEAK = {'Mega Lo Mart #2': 1.4, 'Mega Lo Mart #3': 1.2}


# ---------------------------------------------------------------------------
# Harness — generate real rows, count them by store
# ---------------------------------------------------------------------------

class _FakeConn:
    """Enough connection for the two generators: no reads, writes captured."""

    def __init__(self):
        self.written = []

    def cursor(self, *args, **kwargs):
        outer = self

        class _C:
            def __enter__(self_inner):
                return self_inner

            def __exit__(self_inner, exc_type, exc, tb):
                return False

            def execute(self_inner, sql, *a, **k):
                outer.written.append((sql, None))

            def fetchone(self_inner):
                return None

            def fetchall(self_inner):
                return []

        return _C()

    def commit(self):
        pass


def _fake_execute_values(captured):
    def _call(cur, sql, records, template=None):
        captured.append((sql, list(records)))
    return _call


def _products(n=12):
    return [
        {
            'product_id': f'00000000-0000-0000-0000-{i:012d}',
            'department': 'Produce',
            'uom': 'each',
            'price': 2.0 + i,
            'current_price': 2.0 + i,
        }
        for i in range(1, n + 1)
    ]


def _employees():
    return [
        {
            'employee_id': f'emp-{store["name"][-1]}',
            'location_id': store['location_id'],
            'department': 'store',
            'location_type': 'store',
        }
        for store in STORES
    ]


def _pos_rows_by_store(count, scenario):
    """Run the real POS generator and return {location_id: rows} from its INSERT."""
    captured = []
    with patch.object(pos, 'execute_values', side_effect=_fake_execute_values(captured)):
        pos.generate_pos_transactions(
            _FakeConn(), Config(), SIM_DT, count, scenario,
            STORES, _products(), _employees(), [], [], [],
        )
    txn_batch = next(
        records for sql, records in captured if 'INSERT INTO pos.transactions' in sql)
    assert len(txn_batch) == count, "the harness must count the rows the model wrote"
    counts = {store['location_id']: 0 for store in STORES}
    for row in txn_batch:
        counts[row[1]] += 1
    return counts


def _online_rows_by_store(count, scenario):
    """Same, for the e-commerce channel (`online.orders.location_id`)."""
    captured = []
    with patch.object(online, 'execute_values', side_effect=_fake_execute_values(captured)):
        online.generate_online_orders(
            _FakeConn(), Config(), SIM_DT, count, scenario,
            STORES, _products(), [],
        )
    order_batch = next(
        records for sql, records in captured if 'INSERT INTO online.orders' in sql)
    counts = {store['location_id']: 0 for store in STORES}
    for row in order_batch:
        counts[row[1]] += 1
    return counts


def _armed(volume_multiplier=1.0, peak=None):
    """The context an armed `regional_peak` produces, stores resolved."""
    cfg = Config()
    cfg.volumes.hourly_weights = [1.0 for _ in range(24)]
    cfg.volumes.day_of_week_multipliers = {
        day: 1.0 for day in ('monday', 'tuesday', 'wednesday', 'thursday',
                             'friday', 'saturday', 'sunday')
    }
    cfg.scenarios.regional_peak_stores = dict(PEAK if peak is None else peak)
    return get_scenario_context(
        ['regional_peak'], volume_multiplier, SIM_DT, cfg, store_locations=STORES)


# ---------------------------------------------------------------------------
# Resolution — an identifier is a location_id OR a store name
# ---------------------------------------------------------------------------

def test_weights_resolve_by_store_name():
    assert store_volume_weights(_armed(), STORES) == [1.0, 1.4, 1.2]


def test_weights_resolve_by_location_id():
    """A UUID is what `hr.locations` holds — it must work as a key too."""
    ctx = _armed(peak={STORES[1]['location_id']: 1.4, STORES[2]['location_id']: 1.2})
    assert store_volume_weights(ctx, STORES) == [1.0, 1.4, 1.2]


def test_names_match_case_insensitively():
    ctx = _armed(peak={'mega lo mart #2': 1.4, '  MEGA LO MART #3  ': 1.2})
    assert store_volume_weights(ctx, STORES) == [1.0, 1.4, 1.2]


def test_an_unarmed_context_returns_none():
    """None is the unarmed regime — the models keep their plain `random.choice`.

    Returning a vector of 1.0s instead would be statistically identical but
    would replace the RNG call, so it is worth pinning: a generator with no peak
    armed must consume the random stream exactly as it did before this lever had
    a consumer.
    """
    ctx = _armed(peak={})
    assert store_volume_weights(ctx, STORES) is None
    assert per_store_volume_factor(ctx, STORES) == 1.0


def test_identifiers_from_another_data_dir_are_inert():
    """Ids are per-seed; a stale config must degrade to "no effect", not crash."""
    ctx = _armed(peak={'AAAAAAAA-1111-2222-3333-444444444444': 1.9})
    assert store_volume_weights(ctx, STORES) is None


def test_a_closed_store_is_clamped_and_all_zero_falls_back_to_uniform():
    """A 0 multiplier means "no traffic here"; all-zero is not representable.

    `random.choices` raises on a non-positive total, and a tick must not die
    over a config value — so the all-zero map is ignored (the unarmed regime).
    """
    clamped = _armed(peak={'Mega Lo Mart #2': 0, 'Mega Lo Mart #3': -3})
    assert store_volume_weights(clamped, STORES) == [1.0, 0.0, 0.0]
    assert per_store_volume_factor(clamped, STORES) == pytest.approx(1.0 / 3.0)

    all_zero = _armed(peak={'Mega Lo Mart #1': 0, 'Mega Lo Mart #2': 0,
                            'Mega Lo Mart #3': 0})
    assert store_volume_weights(all_zero, STORES) is None


def test_a_duck_typed_context_is_tolerated():
    """A stub whose unknown attributes answer 1.0 must not crash the tick.

    `tests/test_stockout_lost_sales.py` models a scenario that way on purpose, and
    a non-mapping reaching this resolver has to read as "no per-store overrides"
    rather than `AttributeError` in the middle of generation.
    """
    class _Stub:
        def __getattr__(self, name):
            return 1.0

    assert store_volume_weights(_Stub(), STORES) is None


# ---------------------------------------------------------------------------
# The chain total — the peak ADDS demand
# ---------------------------------------------------------------------------

def test_the_peak_raises_chain_volume_by_the_mean_boost():
    cfg = Config()
    cfg.volumes.hourly_weights = [1.0 for _ in range(24)]
    cfg.volumes.day_of_week_multipliers = {
        day: 1.0 for day in ('monday', 'tuesday', 'wednesday', 'thursday',
                             'friday', 'saturday', 'sunday')
    }
    baseline = get_scenario_context(['normal'], 1.0, SIM_DT, cfg,
                                    store_locations=STORES)
    cfg.scenarios.regional_peak_stores = dict(PEAK)
    armed = get_scenario_context(['regional_peak'], 1.0, SIM_DT, cfg,
                                 store_locations=STORES)
    assert armed.volume_multiplier == pytest.approx(
        baseline.volume_multiplier * (1.4 + 1.2 + 1.0) / 3.0)


def test_the_manual_volume_lever_and_the_peak_still_multiply_once():
    """The operator lever scales the already-peaked chain exactly once."""
    quiet = _armed(volume_multiplier=1.0)
    boosted = _armed(volume_multiplier=8.0)
    assert boosted.volume_multiplier == pytest.approx(quiet.volume_multiplier * 8.0)


# ---------------------------------------------------------------------------
# The rows — the whole point of the card
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('channel,rows_by_store', [
    ('pos', _pos_rows_by_store),
    ('online', _online_rows_by_store),
])
def test_generated_rows_are_proportional_to_the_peak(channel, rows_by_store):
    """Two named stores generate proportionally more than the unnamed third.

    This is the card's acceptance: over N transactions, `#2` and `#3` must carry
    ~1.4x and ~1.2x what `#1` carries. `count` is derived the way main.py derives
    it (`volume_multiplier` already carries `per_store_volume_factor`), so the
    assertions below are the end-to-end law and not the split in isolation: the
    chain grows ~20%, the named stores take their exact multipliers, and the
    unnamed store holds its baseline share. An unarmed control is asserted in the
    same test so the tolerance cannot pass on a uniform draw by luck.
    """
    total = 3000

    random.seed(20261116)
    control = rows_by_store(total, _armed(peak={}))
    control_counts = [control[store['location_id']] for store in STORES]
    # Control: uniform — the three stores within 15% of each other.
    assert max(control_counts) / min(control_counts) < 1.15, control

    random.seed(20261116)
    scenario = _armed()
    count = round(total * per_store_volume_factor(scenario, STORES))
    counts = rows_by_store(count, scenario)
    assert sum(counts.values()) == count, counts
    base = counts[STORES[0]['location_id']]
    assert counts[STORES[1]['location_id']] == pytest.approx(base * 1.4, rel=0.10), counts
    assert counts[STORES[2]['location_id']] == pytest.approx(base * 1.2, rel=0.10), counts
    # The unlisted store keeps its baseline share — the peak does not steal.
    assert base == pytest.approx(total / 3, rel=0.10), counts
    # ...and the chain total rises by the average boost (1.4 + 1.2 + 1.0) / 3.
    assert count == pytest.approx(total * 1.2)


def test_the_proportionality_test_has_teeth(monkeypatch):
    """Neuter the consumer and the assertion above must stop holding.

    A distribution test can pass for the wrong reason (a lucky seed, or a stale
    row). This pins that the numbers come from `store_volume_weights`: with it
    forced to return None, the same seed produces a flat split and the 1.4x
    assertion would fail.
    """
    monkeypatch.setattr(pos, 'store_volume_weights', lambda scenario, stores: None)
    random.seed(20261116)
    counts = _pos_rows_by_store(3000, _armed())
    base = counts[STORES[0]['location_id']]
    assert counts[STORES[1]['location_id']] != pytest.approx(base * 1.4, rel=0.10)
    assert max(counts.values()) / min(counts.values()) < 1.15


def test_both_channels_consult_the_consumer():
    """A source guard, so neither channel can lose the draw silently.

    The behavioural tests above cover POS and online; this catches the refactor
    that deletes one call while the other keeps the module's tests green.
    """
    source_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'models')
    for name in ('pos.py', 'online.py'):
        with open(os.path.join(source_dir, name), encoding='utf-8') as handle:
            assert 'store_volume_weights(' in handle.read(), (
                f'{name} no longer consults store_volume_weights — the per-store '
                f'scenario would be inert again (t_0d4f0365)'
            )
