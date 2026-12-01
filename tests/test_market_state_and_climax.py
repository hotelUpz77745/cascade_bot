# ============================================================
# FILE: tests/test_market_state_and_climax.py
# ROLE: Unit tests for O(1) SymbolMarketState and 2-phase CascadeClimaxDetector
# ============================================================

from __future__ import annotations

import json
import os
import unittest
from pathlib import Path

os.environ["CASCADE_SILENT_MODE"] = "1"

from CORE.config_models import StrategyPassport
from CORE.models import AggTrade, DepthSnapshot, LiquidationEvent, SpotTick
from CORE.SIGNAL.climax_detector import CascadeClimaxDetector
from CORE.SIGNAL.market_state import SymbolMarketState

PROJECT_ROOT = Path(__file__).resolve().parent.parent


class TestMarketStateAndClimaxDetector(unittest.TestCase):
    def setUp(self) -> None:
        raw = json.loads((PROJECT_ROOT / "CFG" / "strategies" / "cascade_climax_v1.json").read_text(encoding="utf-8"))
        self.passport = StrategyPassport.from_dict(raw)
        self.state = SymbolMarketState("SUIUSDT", self.passport.windows_ms)
        self.detector = CascadeClimaxDetector(self.passport)
        self.t0 = 1_700_000_000_000

    def _warmup_normal_market(self) -> int:
        """Feeds 40 seconds of calm trades around $100.0 ($2,000/s baseline)."""
        ts = self.t0
        for sec in range(40):
            ts = self.t0 + sec * 1000
            self.state.on_spot_tick(SpotTick("SUIUSDT", 99.99, 100.01, 100.0, ts))
            self.state.on_depth(DepthSnapshot("SUIUSDT", [(99.98, 20.0)], [(100.02, 20.0)], ts))
            self.state.on_agg_trade(AggTrade("SUIUSDT", 100.0, 10.0, 1000.0, True, ts))
            self.state.on_agg_trade(AggTrade("SUIUSDT", 100.0, 10.0, 1000.0, False, ts + 200))
        return ts + 500

    def test_rejects_before_warmup_and_on_spot_rug(self) -> None:
        self.state.on_spot_tick(SpotTick("SUIUSDT", 99.99, 100.01, 100.0, self.t0))
        self.state.on_depth(DepthSnapshot("SUIUSDT", [(99.98, 20.0)], [(100.02, 20.0)], self.t0))
        self.state.on_agg_trade(AggTrade("SUIUSDT", 100.0, 10.0, 1000.0, True, self.t0))
        sig, reason = self.detector.evaluate(self.state, self.t0 + 100)
        self.assertIsNone(sig)
        self.assertEqual(reason, "NOT_WARMED_UP")

        # After warmup, simulate Spot itself crashing 3% (fundamental rug/news -> MUST REJECT)
        now = self._warmup_normal_market()
        self.state.on_spot_tick(SpotTick("SUIUSDT", 96.9, 97.1, 97.0, now))
        self.state.on_depth(DepthSnapshot("SUIUSDT", [(95.5, 20.0)], [(95.6, 20.0)], now))
        self.state.on_agg_trade(AggTrade("SUIUSDT", 95.5, 500.0, 47750.0, True, now))
        self.state.on_liquidation(LiquidationEvent("SUIUSDT", "SELL", 95.5, 100.0, 9550.0, now))
        sig2, reason2 = self.detector.evaluate(self.state, now)
        self.assertIsNone(sig2)
        self.assertEqual(reason2, "SPOT_UNSTABLE_RUG_GUARD")

    def test_full_two_phase_long_cascade_arming_to_trigger(self) -> None:
        now = self._warmup_normal_market()
        # Spot stays anchored at ~99.8 (0.2% move), Perp liquidates down to 97.8 (-2.0% basis, -2.2% from VWAP)
        self.state.on_spot_tick(SpotTick("SUIUSDT", 99.79, 99.81, 99.8, now))
        self.state.on_depth(DepthSnapshot("SUIUSDT", [(97.75, 10.0), (97.70, 20.0)], [(97.85, 15.0), (97.90, 20.0)], now))
        self.state.on_liquidation(LiquidationEvent("SUIUSDT", "SELL", 97.8, 120.0, 11736.0, now))
        self.state.on_agg_trade(AggTrade("SUIUSDT", 97.8, 400.0, 39120.0, True, now))

        # Phase 1: ARMING
        sig1, reason1 = self.detector.evaluate(self.state, now)
        self.assertIsNone(sig1)
        self.assertEqual(reason1, "ARMED_LONG")
        self.assertIsNotNone(self.detector.get_armed_context("SUIUSDT"))

        # Still heavy selling 200ms later -> DECEL_WAIT
        t_decel = now + 200
        self.state.on_spot_tick(SpotTick("SUIUSDT", 99.79, 99.81, 99.8, t_decel))
        self.state.on_depth(DepthSnapshot("SUIUSDT", [(97.70, 10.0)], [(97.80, 15.0)], t_decel))
        self.state.on_agg_trade(AggTrade("SUIUSDT", 97.70, 300.0, 29310.0, True, t_decel))
        sig2, reason2 = self.detector.evaluate(self.state, t_decel)
        self.assertIsNone(sig2)
        self.assertEqual(reason2, "DECEL_WAIT")

        # 1200ms later: selling dries up, price rebounds +0.25% from 97.70 extreme -> 97.95, bids absorb (OBI favorable)
        t_trig = t_decel + 1200
        self.state.on_spot_tick(SpotTick("SUIUSDT", 99.79, 99.81, 99.8, t_trig))
        self.state.on_depth(
            DepthSnapshot(
                "SUIUSDT",
                [(97.92, 40.0), (97.90, 40.0)],
                [(97.98, 10.0), (98.00, 10.0)],
                t_trig,
            )
        )
        self.state.on_agg_trade(AggTrade("SUIUSDT", 97.95, 25.0, 2448.75, False, t_trig))

        sig3, reason3 = self.detector.evaluate(self.state, t_trig)
        self.assertEqual(reason3, "TRIGGERED")
        self.assertIsNotNone(sig3)
        assert sig3 is not None
        self.assertEqual(sig3.side, "LONG")
        self.assertAlmostEqual(sig3.extreme_price, 97.70)
        self.assertLess(sig3.basis_ratio, -0.015)

        # Cooldown blocks immediate re-arming
        self.detector.set_cooldown("SUIUSDT", t_trig)
        sig4, reason4 = self.detector.evaluate(self.state, t_trig + 500)
        self.assertIsNone(sig4)
        self.assertEqual(reason4, "COOLDOWN")

    def test_short_squeeze_cascade_and_arm_expiry(self) -> None:
        now = self._warmup_normal_market()
        self.state.on_spot_tick(SpotTick("SUIUSDT", 100.19, 100.21, 100.2, now))
        self.state.on_depth(DepthSnapshot("SUIUSDT", [(102.15, 20.0)], [(102.25, 20.0)], now))
        self.state.on_liquidation(LiquidationEvent("SUIUSDT", "BUY", 102.2, 100.0, 10220.0, now))
        self.state.on_agg_trade(AggTrade("SUIUSDT", 102.2, 400.0, 40880.0, False, now))

        sig1, reason1 = self.detector.evaluate(self.state, now)
        self.assertIsNone(sig1)
        self.assertEqual(reason1, "ARMED_SHORT")

        # Expire after arm_ttl_ms (5000ms) while keeping oracle fresh
        t_exp = now + self.passport.windows_ms.arm_ttl_ms + 100
        self.state.on_spot_tick(SpotTick("SUIUSDT", 100.19, 100.21, 100.2, t_exp))
        self.state.on_depth(DepthSnapshot("SUIUSDT", [(102.15, 20.0)], [(102.25, 20.0)], t_exp))
        sig2, reason2 = self.detector.evaluate(self.state, t_exp)
        self.assertIsNone(sig2)
        self.assertEqual(reason2, "ARM_EXPIRED")


if __name__ == "__main__":
    unittest.main()
