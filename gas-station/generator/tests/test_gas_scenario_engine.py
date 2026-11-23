"""
Scenario-engine tests for the gas-station generator — pure logic, no DB.
"""
import os
import sys
import unittest
from datetime import datetime

_HERE = os.path.dirname(os.path.abspath(__file__))
_GEN = os.path.abspath(os.path.join(_HERE, '..'))
for _m in [k for k in sys.modules
           if k == 'config' or k == 'models' or k == 'scenarios'
           or k.startswith('models.') or k.startswith('scenarios.')]:
    sys.modules.pop(_m, None)
while _GEN in sys.path:
    sys.path.remove(_GEN)
sys.path.insert(0, _GEN)

from config import Config  # noqa: E402
from scenarios.scenario_engine import (  # noqa: E402
    get_scenario_context, ScenarioContext, _base_scenario,
)


class TestGasScenarioEngine(unittest.TestCase):
    def setUp(self):
        self.cfg = Config()

    def test_rush_hour_stacks(self):
        peak = get_scenario_context('normal', 1.0, datetime(2026, 3, 10, 8), self.cfg)
        off = get_scenario_context('normal', 1.0, datetime(2026, 3, 10, 14), self.cfg)
        self.assertGreater(peak.volume_multiplier, off.volume_multiplier)
        self.assertIn('rush_hour', peak.scenario_tag)

    def test_fuel_spike_modifier(self):
        ctx = get_scenario_context('fuel_spike', 1.0, datetime(2026, 3, 10, 14), self.cfg)
        self.assertAlmostEqual(ctx.fuel_price_modifier,
                               1.0 + self.cfg.scenarios.fuel_spike_increase_pct)
        self.assertIn('fuel_spike', ctx.scenario_tag)

    def test_promotion_sets_categories(self):
        ctx = get_scenario_context('promotion', 1.0, datetime(2026, 3, 10, 14), self.cfg)
        cats = {c for c, _ in ctx.active_promotions}
        self.assertEqual(cats, set(self.cfg.scenarios.promotion_categories))

    def test_weekend_multiplier(self):
        ctx = get_scenario_context('weekend', 1.0, datetime(2026, 3, 10, 14), self.cfg)
        self.assertGreater(ctx.volume_multiplier,
                           get_scenario_context('normal', 1.0,
                                                datetime(2026, 3, 10, 14),
                                                self.cfg).volume_multiplier)

    def test_multiplier_override_scales(self):
        a = get_scenario_context('normal', 1.0, datetime(2026, 3, 10, 14), self.cfg)
        b = get_scenario_context('normal', 2.0, datetime(2026, 3, 10, 14), self.cfg)
        self.assertAlmostEqual(b.volume_multiplier / a.volume_multiplier, 2.0)

    def test_commute_shape(self):
        """Morning commute (8am Tue) beats mid-afternoon (14:00) for fuel volume."""
        am = get_scenario_context('normal', 1.0, datetime(2026, 3, 10, 8), self.cfg)
        pm_mid = get_scenario_context('normal', 1.0, datetime(2026, 3, 10, 14), self.cfg)
        self.assertGreater(am.volume_multiplier, pm_mid.volume_multiplier)

    def test_unknown_scenario_passthrough(self):
        ctx = get_scenario_context('totally_bogus', 1.0, datetime(2026, 3, 10, 14), self.cfg)
        self.assertGreater(ctx.volume_multiplier, 0)
        self.assertEqual(ctx.fuel_price_modifier, 1.0)

    def test_the_manual_half_survives_the_clock_half_at_every_hour(self):
        """The PATCH's scenario is the tag's BASE; only the clock's own regime joins it.

        This is the deterministic form of the gas-station contract test
        `test_patch_active_scenario_is_the_live_lever`. That test compared the tag
        the tick reported with the manual scenario for EQUALITY, so it was green or
        red depending on the hour the push happened: run 510 (job 1365) ticked at
        17:3x UTC, hour 17 is a rush hour, and the clock legitimately stacked
        `rush_hour` on top of the manual `weekend` (t_1f0ebe7d).

        Driving `simulation_dt` instead of the wall clock pins every hour of the
        day, including the two daily windows (07:00-08:59 and 16:00-18:59 UTC) in
        which the live test can only ever see a composed tag.
        """
        # The hour that made run 510 red. Asserted explicitly so moving it out of
        # `rush_hour_hours` cannot quietly stop covering the reported defect.
        self.assertIn(17, self.cfg.scenarios.rush_hour_hours)

        for hour in range(24):
            ctx = get_scenario_context('weekend', 1.0,
                                       datetime(2026, 3, 10, hour), self.cfg)
            clock_half = ['rush_hour'] if hour in self.cfg.scenarios.rush_hour_hours else []
            expected = '+'.join(['weekend'] + clock_half)
            self.assertEqual(ctx.scenario_tag, expected, f'hour {hour}')
            # The manual half is what the lever is: the base regime the tag was
            # built from survives the clock's composition at every hour.
            self.assertEqual(_base_scenario(ctx.scenario_tag), 'weekend',
                             f'hour {hour}')


if __name__ == '__main__':
    unittest.main()
