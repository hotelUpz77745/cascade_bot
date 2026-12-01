# ============================================================
# FILE: tests/test_market_state_and_climax.py
# ROLE: Unit tests for O(1) SymbolMarketState and Hedge-aware 2-phase CascadeClimaxDetector
# ============================================================

from __future__ import annotations

import copy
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
        self.raw = json.loads(
            (PROJECT_ROOT / "CFG" / "strategies" / "cascade_climax_ioc_v1.json").read_text(encoding="utf-8")
        )
        self.passport = StrategyPassport.from_dict(self.raw)
        self.state = SymbolMarketState("SUIUSDT", self.passport.windows_ms)
        self.detector = CascadeClimaxDetector(self.passport)
        self.t0 = 1_700_000_000_000

    def _warmup_normal_market(self, state: SymbolMarketState) -> int:
        ts = self.t0
        for sec in range(40):
            ts = self.t0 + sec * 1000
            state.on_spot_tick(SpotTick("SUIUSDT", 99.99, 100.01, 100.0, ts))
            state.on_depth(DepthSnapshot("SUIUSDT", [(99.98, 20.0)], [(100.02, 20.0)], ts))
            state.on_agg_trade(AggTrade("SUIUSDT", 100.0, 10.0, 1000.0, True, ts))
            state.on_agg_trade(AggTrade("SUIUSDT", 100.0, 10.0, 1000.0, False, ts + 200))
        return ts + 500

    def test_rejects_before_warmup_and_on_spot_rug(self) -> None:
        self.state.on_spot_tick(SpotTick("SUIUSDT", 99.99, 100.01, 100.0, self.t0))
        self.state.on_depth(DepthSnapshot("SUIUSDT", [(99.98, 20.0)], [(100.02, 20.0)], self.t0))
        self.state.on_agg_trade(AggTrade("SUIUSDT", 100.0, 10.0, 1000.0, True, self.t0))
        sig, reason = self.detector.evaluate(self.state, self.t0 + 100)
        self.assertIsNone(sig)
        self.assertEqual(reason, "NOT_WARMED_UP")

        now = self._warmup_normal_market(self.state)
        self.state.on_spot_tick(SpotTick("SUIUSDT", 96.9, 97.1, 97.0, now))
        self.state.on_depth(DepthSnapshot("SUIUSDT", [(95.5, 20.0)], [(95.6, 20.0)], now))
        self.state.on_agg_trade(AggTrade("SUIUSDT", 95.5, 500.0, 47750.0, True, now))
        self.state.on_liquidation(LiquidationEvent("SUIUSDT", "SELL", 95.5, 100.0, 9550.0, now))
        sig2, reason2 = self.detector.evaluate(self.state, now)
        self.assertIsNone(sig2)
        self.assertEqual(reason2, "SPOT_UNSTABLE_RUG_GUARD")

    def test_full_two_phase_long_cascade_arming_to_trigger(self) -> None:
        now = self._warmup_normal_market(self.state)
        self.state.on_spot_tick(SpotTick("SUIUSDT", 99.79, 99.81, 99.8, now))
        self.state.on_depth(DepthSnapshot("SUIUSDT", [(97.75, 10.0), (97.70, 20.0)], [(97.85, 15.0), (97.90, 20.0)], now))
        self.state.on_liquidation(LiquidationEvent("SUIUSDT", "SELL", 97.8, 120.0, 11736.0, now))
        self.state.on_agg_trade(AggTrade("SUIUSDT", 97.8, 400.0, 39120.0, True, now))

        sig1, reason1 = self.detector.evaluate(self.state, now)
        self.assertIsNone(sig1)
        self.assertEqual(reason1, "ARMED_LONG")

        t_decel = now + 200
        self.state.on_spot_tick(SpotTick("SUIUSDT", 99.79, 99.81, 99.8, t_decel))
        self.state.on_depth(DepthSnapshot("SUIUSDT", [(97.70, 10.0)], [(97.80, 15.0)], t_decel))
        self.state.on_agg_trade(AggTrade("SUIUSDT", 97.70, 300.0, 29310.0, True, t_decel))
        sig2, reason2 = self.detector.evaluate(self.state, t_decel)
        self.assertIsNone(sig2)
        self.assertEqual(reason2, "DECEL_WAIT")

        t_trig = t_decel + 1200
        self.state.on_spot_tick(SpotTick("SUIUSDT", 99.79, 99.81, 99.8, t_trig))
        self.state.on_depth(
            DepthSnapshot("SUIUSDT", [(97.92, 40.0), (97.90, 40.0)], [(97.98, 10.0), (98.00, 10.0)], t_trig)
        )
        self.state.on_agg_trade(AggTrade("SUIUSDT", 97.95, 25.0, 2448.75, False, t_trig))

        sig3, reason3 = self.detector.evaluate(self.state, t_trig)
        self.assertEqual(reason3, "TRIGGERED")
        self.assertIsNotNone(sig3)
        assert sig3 is not None
        self.assertEqual(sig3.side, "LONG")
        self.assertAlmostEqual(sig3.extreme_price, 97.70)

        self.detector.set_cooldown("SUIUSDT", "LONG", t_trig)
        sig4, reason4 = self.detector.evaluate(self.state, t_trig + 500)
        self.assertIsNone(sig4)
        self.assertEqual(reason4, "COOLDOWN")

    def test_short_squeeze_and_side_mode_gating(self) -> None:
        raw_long_only = copy.deepcopy(self.raw)
        raw_long_only["sides"]["mode"] = "long_only"
        det_long = CascadeClimaxDetector(StrategyPassport.from_dict(raw_long_only))
        st = SymbolMarketState("SUIUSDT", self.passport.windows_ms)
        now = self._warmup_normal_market(st)

        st.on_spot_tick(SpotTick("SUIUSDT", 100.19, 100.21, 100.2, now))
        st.on_depth(DepthSnapshot("SUIUSDT", [(102.15, 20.0)], [(102.25, 20.0)], now))
        st.on_liquidation(LiquidationEvent("SUIUSDT", "BUY", 102.2, 100.0, 10220.0, now))
        st.on_agg_trade(AggTrade("SUIUSDT", 102.2, 400.0, 40880.0, False, now))

        # long_only must reject SHORT squeeze
        sig_dis, reason_dis = det_long.evaluate(st, now)
        self.assertIsNone(sig_dis)
        self.assertEqual(reason_dis, "SIDE_DISABLED_SHORT")

        # single mode arms SHORT and expires cleanly after arm_ttl_ms
        sig1, reason1 = self.detector.evaluate(st, now)
        self.assertIsNone(sig1)
        self.assertEqual(reason1, "ARMED_SHORT")

        t_exp = now + self.passport.windows_ms.arm_ttl_ms + 100
        st.on_spot_tick(SpotTick("SUIUSDT", 100.19, 100.21, 100.2, t_exp))
        st.on_depth(DepthSnapshot("SUIUSDT", [(102.15, 20.0)], [(102.25, 20.0)], t_exp))
        sig2, reason2 = self.detector.evaluate(st, t_exp)
        self.assertIsNone(sig2)
        self.assertEqual(reason2, "ARM_EXPIRED")

    def test_oracle_freshness_uses_stream_heartbeat_when_spot_quiet(self) -> None:
        st = SymbolMarketState("KAVAUSDT", self.passport.windows_ms)
        now = self._warmup_normal_market(st)
        # Spot calmly unchanged for 5 seconds while Futures dumps -> alive Spot WS must allow arming!
        t_dump = now + 5000
        st.on_depth(DepthSnapshot("KAVAUSDT", [(97.75, 10.0)], [(97.85, 15.0)], t_dump))
        st.on_liquidation(LiquidationEvent("KAVAUSDT", "SELL", 97.8, 120.0, 11736.0, t_dump))
        st.on_agg_trade(AggTrade("KAVAUSDT", 97.8, 400.0, 39120.0, True, t_dump))

        sig_ok, reason_ok = self.detector.evaluate(st, t_dump, spot_stream_age_ms=80)
        self.assertIsNone(sig_ok)
        self.assertEqual(reason_ok, "ARMED_LONG")

        # If global Spot WS stalls (> 1500ms) -> immediately clears arm and returns ORACLE_DESYNC
        sig_bad, reason_bad = self.detector.evaluate(st, t_dump + 100, spot_stream_age_ms=2000)
        self.assertIsNone(sig_bad)
        self.assertEqual(reason_bad, "ORACLE_DESYNC")
        self.assertIsNone(self.detector.get_armed_context("KAVAUSDT", "LONG"))


if __name__ == "__main__":
    unittest.main()
