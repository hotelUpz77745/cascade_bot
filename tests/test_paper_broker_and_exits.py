# ============================================================
# FILE: tests/test_paper_broker_and_exits.py
# ROLE: Unit and integration tests for Hedge PaperExecutionBroker, 4 side modes, pure notional sizing, exits, and recovery
# ============================================================

from __future__ import annotations

import copy
import json
import os
import tempfile
import unittest
from pathlib import Path

os.environ["CASCADE_SILENT_MODE"] = "1"

from ANALYTICS.live_analytics import LiveAnalyticsManager
from CORE.config_models import SlotConfig, StrategyPassport
from CORE.EXECUTION.exit_engine import CascadeExitEngine
from CORE.EXECUTION.paper_broker import PaperExecutionBroker
from CORE.EXECUTION.runtime_state_store import RuntimeStateStore
from CORE.models import AggTrade, CascadeSignal, DepthSnapshot, SymbolSpec

PROJECT_ROOT = Path(__file__).resolve().parent.parent


class TestPaperBrokerAndExits(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.app_cfg = json.loads((PROJECT_ROOT / "CFG" / "app.json").read_text(encoding="utf-8"))
        self.ioc_raw = json.loads(
            (PROJECT_ROOT / "CFG" / "strategies" / "cascade_climax_ioc_v1.json").read_text(encoding="utf-8")
        )
        self.maker_raw = json.loads(
            (PROJECT_ROOT / "CFG" / "strategies" / "cascade_climax_maker_v1.json").read_text(encoding="utf-8")
        )
        self.slot_cfg = SlotConfig.from_dict(
            "cascade_climax_ioc_paper", self.app_cfg["active_strategies"]["cascade_climax_ioc_paper"]
        )
        self.spec = SymbolSpec("SUIUSDT", 0.0001, 0.1, 0.1, 5.0, 4, 1)
        self.t0 = 1_700_000_000_000

    def _make_signal(self, side: str = "LONG") -> CascadeSignal:
        return CascadeSignal(
            symbol="SUIUSDT",
            side=side,  # type: ignore[arg-type]
            signal_ts_ms=self.t0,
            entry_ref_price=98.0 if side == "LONG" else 102.0,
            extreme_price=97.7 if side == "LONG" else 102.3,
            spot_price=100.0,
            vwap_price=100.2,
            basis_ratio=-0.02 if side == "LONG" else 0.02,
            vwap_dev_ratio=-0.022 if side == "LONG" else 0.018,
            burst_usd=45000.0,
            volume_surge_mult=7.5,
            liq_usd=12000.0,
            obi_ratio=0.62 if side == "LONG" else 0.38,
            spread_ratio=0.0005,
        )

    async def test_post_only_strict_trade_through_breakeven_and_restart_recovery(self) -> None:
        passport = StrategyPassport.from_dict(self.maker_raw)
        engine = CascadeExitEngine(passport, qty_zero_epsilon=1e-8)

        with tempfile.TemporaryDirectory() as tmp:
            store = RuntimeStateStore(Path(tmp) / "runtime")
            analytics = LiveAnalyticsManager("test_slot", "PAPER", 200.0, Path(tmp) / "an", 300, 30.0)
            broker = PaperExecutionBroker(self.slot_cfg, passport, engine, store, analytics=analytics)
            broker.restore_and_sync(["SUIUSDT"])

            depth = DepthSnapshot("SUIUSDT", [(97.98, 50.0)], [(98.02, 50.0)], self.t0)
            plan = engine.build_entry_plan(self._make_signal("LONG"), depth, self.spec, self.slot_cfg)
            assert plan is not None
            ok, status = await broker.submit_entry(plan, depth)
            self.assertTrue(ok)
            self.assertEqual(status, "PENDING_POST_ONLY")

            # Trade AT exact limit price must NOT fill
            self.assertEqual(len(broker.on_agg_trade(AggTrade("SUIUSDT", plan.limit_price or 0.0, 5.0, 490.0, True, self.t0 + 200))), 0)

            # Trade strictly BELOW limit fills with maker fee
            filled = broker.on_agg_trade(AggTrade("SUIUSDT", (plan.limit_price or 0.0) - 0.01, 5.0, 490.0, True, self.t0 + 400))
            self.assertEqual(len(filled), 1)
            pos = broker.get_open_position("SUIUSDT", "LONG")
            assert pos is not None
            self.assertAlmostEqual(pos.entry_fee_usd, pos.qty * pos.entry_price * passport.execution.maker_fee_rate, places=6)

            # Restart recovery
            broker2 = PaperExecutionBroker(self.slot_cfg, passport, engine, store, analytics=analytics)
            self.assertEqual(broker2.restore_and_sync(["SUIUSDT"]), 1)
            self.assertAlmostEqual(broker2.balance_usd, broker.balance_usd, places=5)

            # Breakeven promotion + trigger
            be_px = pos.entry_price * 1.007
            broker2.on_depth_update(DepthSnapshot("SUIUSDT", [(be_px, 50.0)], [(be_px + 0.02, 50.0)], self.t0 + 2000))
            await broker2.evaluate_maintenance(self.t0 + 2000)
            pos_after = broker2.get_open_position("SUIUSDT", "LONG")
            assert pos_after is not None
            self.assertTrue(pos_after.breakeven_activated)

            pullback_px = (pos_after.stop_loss or 0.0) - 0.02
            broker2.on_depth_update(
                DepthSnapshot("SUIUSDT", [(pullback_px - 0.01, 50.0)], [(pullback_px + 0.01, 50.0)], self.t0 + 3000)
            )
            _, closed = await broker2.evaluate_maintenance(self.t0 + 3000)
            self.assertEqual(len(closed), 1)
            self.assertEqual(closed[0].exit_reason, "BREAKEVEN_STOP")

    async def test_hedge_side_modes_single_vs_both_and_dual_leg_persistence(self) -> None:
        # 1. single mode blocks simultaneous opposite leg on same coin
        p_single = StrategyPassport.from_dict(self.ioc_raw)
        eng_s = CascadeExitEngine(p_single, qty_zero_epsilon=1e-8)
        depth_l = DepthSnapshot("SUIUSDT", [(97.95, 20.0)], [(98.00, 20.0)], self.t0)
        depth_s = DepthSnapshot("SUIUSDT", [(102.00, 20.0)], [(102.05, 20.0)], self.t0)

        with tempfile.TemporaryDirectory() as tmp:
            store = RuntimeStateStore(Path(tmp) / "rt_single")
            brk_s = PaperExecutionBroker(self.slot_cfg, p_single, eng_s, store)
            plan_l = eng_s.build_entry_plan(self._make_signal("LONG"), depth_l, self.spec, self.slot_cfg)
            plan_s = eng_s.build_entry_plan(self._make_signal("SHORT"), depth_s, self.spec, self.slot_cfg)
            assert plan_l is not None and plan_s is not None

            ok1, _ = await brk_s.submit_entry(plan_l, depth_l)
            self.assertTrue(ok1)
            ok2, reason2 = await brk_s.submit_entry(plan_s, depth_s)
            self.assertFalse(ok2)
            self.assertEqual(reason2, "SIDE_BLOCKED:single")

        # 2. both mode allows simultaneous LONG & SHORT on same coin + full Hedge restart recovery
        raw_both = copy.deepcopy(self.ioc_raw)
        raw_both["sides"]["mode"] = "both"
        p_both = StrategyPassport.from_dict(raw_both)
        eng_b = CascadeExitEngine(p_both, qty_zero_epsilon=1e-8)

        with tempfile.TemporaryDirectory() as tmp:
            store = RuntimeStateStore(Path(tmp) / "rt_both")
            brk_b = PaperExecutionBroker(self.slot_cfg, p_both, eng_b, store)
            plan_l = eng_b.build_entry_plan(self._make_signal("LONG"), depth_l, self.spec, self.slot_cfg)
            plan_s = eng_b.build_entry_plan(self._make_signal("SHORT"), depth_s, self.spec, self.slot_cfg)
            assert plan_l is not None and plan_s is not None

            ok_l, _ = await brk_b.submit_entry(plan_l, depth_l)
            ok_s, _ = await brk_b.submit_entry(plan_s, depth_s)
            self.assertTrue(ok_l and ok_s)
            self.assertEqual(brk_b.open_positions_count(), 2)
            self.assertTrue(brk_b.has_open_position("SUIUSDT", "LONG"))
            self.assertTrue(brk_b.has_open_position("SUIUSDT", "SHORT"))

            # Reload from disk restores BOTH hedged legs
            brk_b2 = PaperExecutionBroker(self.slot_cfg, p_both, eng_b, store)
            self.assertEqual(brk_b2.restore_and_sync(["SUIUSDT"]), 2)
            self.assertIsNotNone(brk_b2.get_open_position("SUIUSDT", "LONG"))
            self.assertIsNotNone(brk_b2.get_open_position("SUIUSDT", "SHORT"))

            # Closing LONG keeps SHORT open
            await brk_b2.submit_close("SUIUSDT", "LONG", "MANUAL", now_ms=self.t0 + 1000)
            self.assertFalse(brk_b2.has_open_position("SUIUSDT", "LONG"))
            self.assertTrue(brk_b2.has_open_position("SUIUSDT", "SHORT"))

    async def test_limit_ioc_hunter_tp_stop_loss_and_ttl(self) -> None:
        passport = StrategyPassport.from_dict(self.ioc_raw)
        engine = CascadeExitEngine(passport, qty_zero_epsilon=1e-8)

        with tempfile.TemporaryDirectory() as tmp:
            store = RuntimeStateStore(Path(tmp) / "runtime")
            broker = PaperExecutionBroker(self.slot_cfg, passport, engine, store)
            depth = DepthSnapshot("SUIUSDT", [(97.95, 20.0)], [(98.00, 10.0), (98.05, 10.0)], self.t0)
            plan = engine.build_entry_plan(self._make_signal("LONG"), depth, self.spec, self.slot_cfg)
            assert plan is not None
            # 100.0 / 98.0 = 1.0204 -> quantized to step_size=0.1 -> qty=1.0, notional=98.0 <= order_size_usd
            self.assertAlmostEqual(plan.qty, 1.0, places=4)
            self.assertAlmostEqual(plan.notional_usd, 98.0, places=4)
            self.assertLessEqual(plan.notional_usd, self.slot_cfg.order_size_usd)
            ok, status = await broker.submit_entry(plan, depth)
            self.assertTrue(ok)
            self.assertEqual(status, "FILLED_IOC")

            pos = broker.get_open_position("SUIUSDT", "LONG")
            assert pos is not None
            self.assertAlmostEqual(pos.qty * pos.entry_price, pos.notional_usd, places=4)
            tp = pos.take_profit or 100.0
            broker.on_depth_update(DepthSnapshot("SUIUSDT", [(tp + 0.15, 2.0), (tp + 0.05, 5.0)], [(tp + 0.25, 5.0)], self.t0 + 5000))
            _, closed_tp = await broker.evaluate_maintenance(self.t0 + 5000)
            self.assertEqual(len(closed_tp), 1)
            self.assertEqual(closed_tp[0].exit_reason, "TAKE_PROFIT_HUNTER")
            self.assertGreater(closed_tp[0].trade_roi_ratio, 0.0)

            # Stop-Loss trigger on sharp drop (pure notional PnL, no synthetic liquidation)
            bal_before = broker.balance_usd
            await broker.submit_entry(plan, depth)
            pos_sl = broker.get_open_position("SUIUSDT", "LONG")
            assert pos_sl is not None and pos_sl.stop_loss is not None
            sl_drop = pos_sl.stop_loss - 0.15
            broker.on_depth_update(DepthSnapshot("SUIUSDT", [(sl_drop - 0.01, 50.0)], [(sl_drop + 0.01, 50.0)], self.t0 + 9000))
            _, closed_sl = await broker.evaluate_maintenance(self.t0 + 9000)
            self.assertEqual(len(closed_sl), 1)
            self.assertEqual(closed_sl[0].exit_reason, "STOP_LOSS")
            self.assertLess(closed_sl[0].net_pnl_usd, 0.0)
            self.assertLess(closed_sl[0].trade_roi_ratio, 0.0)
            self.assertAlmostEqual(broker.balance_usd, bal_before + closed_sl[0].net_pnl_usd, places=5)

            # TTL close after max_hold_ms
            await broker.submit_entry(plan, depth)
            t_ttl = self.t0 + passport.exit.max_hold_ms + 100
            broker.on_depth_update(DepthSnapshot("SUIUSDT", [(98.05, 20.0)], [(98.10, 20.0)], t_ttl))
            _, closed_ttl = await broker.evaluate_maintenance(t_ttl)
            self.assertEqual(closed_ttl[0].exit_reason, "TTL_CLOSE")


if __name__ == "__main__":
    unittest.main()
