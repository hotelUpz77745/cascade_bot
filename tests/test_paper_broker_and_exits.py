# ============================================================
# FILE: tests/test_paper_broker_and_exits.py
# ROLE: Unit and integration tests for PaperExecutionBroker, ExitEngine, isolated liquidation, and recovery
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
        self.passport_raw = json.loads(
            (PROJECT_ROOT / "CFG" / "strategies" / "cascade_climax_v1.json").read_text(encoding="utf-8")
        )
        self.slot_cfg = SlotConfig.from_dict(
            "cascade_climax_paper", self.app_cfg["active_strategies"]["cascade_climax_paper"]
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
        passport = StrategyPassport.from_dict(self.passport_raw)
        engine = CascadeExitEngine(passport, qty_zero_epsilon=1e-8)

        with tempfile.TemporaryDirectory() as tmp:
            store = RuntimeStateStore(Path(tmp) / "runtime")
            analytics = LiveAnalyticsManager("test_slot", "PAPER", 200.0, Path(tmp) / "an", 300, 30.0)
            broker = PaperExecutionBroker(self.slot_cfg, passport, engine, store, analytics=analytics)
            broker.restore_and_sync(["SUIUSDT"])

            depth = DepthSnapshot("SUIUSDT", [(97.98, 50.0)], [(98.02, 50.0)], self.t0)
            plan = engine.build_entry_plan(self._make_signal("LONG"), depth, self.spec, self.slot_cfg)
            self.assertIsNotNone(plan)
            assert plan is not None
            self.assertEqual(plan.order_type, "POST_ONLY_LIMIT")
            self.assertAlmostEqual(plan.margin_usd, 10.0)

            ok, status = await broker.submit_entry(plan, depth)
            self.assertTrue(ok)
            self.assertEqual(status, "PENDING_POST_ONLY")
            self.assertTrue(broker.has_pending_order("SUIUSDT"))

            # Trade AT exact limit price must NOT fill (strict trade-through realism)
            filled_at = broker.on_agg_trade(AggTrade("SUIUSDT", plan.limit_price or 0.0, 5.0, 490.0, True, self.t0 + 200))
            self.assertEqual(len(filled_at), 0)
            self.assertFalse(broker.has_open_position("SUIUSDT"))

            # Trade strictly BELOW limit fills at limit_price with maker fee (0.0002)
            filled_below = broker.on_agg_trade(
                AggTrade("SUIUSDT", (plan.limit_price or 0.0) - 0.01, 5.0, 490.0, True, self.t0 + 400)
            )
            self.assertEqual(len(filled_below), 1)
            pos = broker.get_open_position("SUIUSDT")
            self.assertIsNotNone(pos)
            assert pos is not None
            self.assertAlmostEqual(pos.entry_fee_usd, pos.qty * pos.entry_price * passport.execution.maker_fee_rate, places=6)

            # Restart recovery test: fresh broker restores exact balance + open position
            broker2 = PaperExecutionBroker(self.slot_cfg, passport, engine, store, analytics=analytics)
            restored = broker2.restore_and_sync(["SUIUSDT"])
            self.assertEqual(restored, 1)
            self.assertAlmostEqual(broker2.balance_usd, broker.balance_usd, places=5)

            # Move price +0.7% -> promotes stop-loss to Breakeven
            be_trigger_px = pos.entry_price * 1.007
            broker2.on_depth_update(DepthSnapshot("SUIUSDT", [(be_trigger_px, 50.0)], [(be_trigger_px + 0.02, 50.0)], self.t0 + 2000))
            _, closed_none = await broker2.evaluate_maintenance(self.t0 + 2000)
            self.assertEqual(len(closed_none), 0)
            pos_after = broker2.get_open_position("SUIUSDT")
            assert pos_after is not None
            self.assertTrue(pos_after.breakeven_activated)
            self.assertGreater(pos_after.stop_loss or 0.0, pos_after.entry_price)

            # Pullback below BE stop triggers BREAKEVEN_STOP
            pullback_px = (pos_after.stop_loss or 0.0) - 0.02
            broker2.on_depth_update(
                DepthSnapshot("SUIUSDT", [(pullback_px - 0.01, 50.0)], [(pullback_px + 0.01, 50.0)], self.t0 + 3000)
            )
            _, closed = await broker2.evaluate_maintenance(self.t0 + 3000)
            self.assertEqual(len(closed), 1)
            self.assertEqual(closed[0].exit_reason, "BREAKEVEN_STOP")
            self.assertFalse(broker2.has_open_position("SUIUSDT"))

    async def test_post_only_ttl_expiry_unlocks_margin(self) -> None:
        passport = StrategyPassport.from_dict(self.passport_raw)
        engine = CascadeExitEngine(passport, qty_zero_epsilon=1e-8)

        with tempfile.TemporaryDirectory() as tmp:
            store = RuntimeStateStore(Path(tmp) / "runtime")
            broker = PaperExecutionBroker(self.slot_cfg, passport, engine, store)
            depth = DepthSnapshot("SUIUSDT", [(97.98, 50.0)], [(98.02, 50.0)], self.t0)
            plan = engine.build_entry_plan(self._make_signal("LONG"), depth, self.spec, self.slot_cfg)
            assert plan is not None
            await broker.submit_entry(plan, depth)
            self.assertEqual(broker.pending_orders_count(), 1)

            expired, closed = await broker.evaluate_maintenance(self.t0 + plan.entry_ttl_ms + 10)
            self.assertEqual(len(expired), 1)
            self.assertEqual(len(closed), 0)
            self.assertEqual(broker.pending_orders_count(), 0)

    async def test_limit_ioc_fill_orderbook_hunter_tp_and_isolated_liquidation(self) -> None:
        raw_ioc = copy.deepcopy(self.passport_raw)
        raw_ioc["execution"]["entry_order_type"] = "LIMIT_IOC"
        passport = StrategyPassport.from_dict(raw_ioc)
        engine = CascadeExitEngine(passport, qty_zero_epsilon=1e-8)

        with tempfile.TemporaryDirectory() as tmp:
            store = RuntimeStateStore(Path(tmp) / "runtime")
            broker = PaperExecutionBroker(self.slot_cfg, passport, engine, store)
            depth = DepthSnapshot("SUIUSDT", [(97.95, 20.0)], [(98.00, 10.0), (98.05, 10.0)], self.t0)
            plan = engine.build_entry_plan(self._make_signal("LONG"), depth, self.spec, self.slot_cfg)
            assert plan is not None
            ok, status = await broker.submit_entry(plan, depth)
            self.assertTrue(ok)
            self.assertEqual(status, "FILLED_IOC")

            pos = broker.get_open_position("SUIUSDT")
            assert pos is not None
            # OrderbookHunter finds dense bid pool above take_profit
            tp = pos.take_profit or 100.0
            hunter_depth = DepthSnapshot("SUIUSDT", [(tp + 0.15, 2.0), (tp + 0.05, 5.0)], [(tp + 0.25, 5.0)], self.t0 + 5000)
            broker.on_depth_update(hunter_depth)
            _, closed_tp = await broker.evaluate_maintenance(self.t0 + 5000)
            self.assertEqual(len(closed_tp), 1)
            self.assertEqual(closed_tp[0].exit_reason, "TAKE_PROFIT_HUNTER")
            self.assertGreater(closed_tp[0].net_pnl_usd, 0.0)

            # Isolated Liquidation Guard: flash crash caps loss strictly at -$10.00 isolated margin
            bal_before = broker.balance_usd
            ok2, _ = await broker.submit_entry(plan, depth)
            self.assertTrue(ok2)
            broker.on_depth_update(DepthSnapshot("SUIUSDT", [(50.0, 50.0)], [(50.1, 50.0)], self.t0 + 9000))
            _, closed_liq = await broker.evaluate_maintenance(self.t0 + 9000)
            self.assertEqual(len(closed_liq), 1)
            self.assertEqual(closed_liq[0].exit_reason, "ISOLATED_LIQUIDATION")
            self.assertAlmostEqual(closed_liq[0].net_pnl_usd, -10.0, places=5)
            self.assertAlmostEqual(broker.balance_usd, bal_before - 10.0, places=5)

    async def test_ttl_close_after_max_hold_ms(self) -> None:
        raw_ioc = copy.deepcopy(self.passport_raw)
        raw_ioc["execution"]["entry_order_type"] = "LIMIT_IOC"
        passport = StrategyPassport.from_dict(raw_ioc)
        engine = CascadeExitEngine(passport, qty_zero_epsilon=1e-8)

        with tempfile.TemporaryDirectory() as tmp:
            store = RuntimeStateStore(Path(tmp) / "runtime")
            broker = PaperExecutionBroker(self.slot_cfg, passport, engine, store)
            depth = DepthSnapshot("SUIUSDT", [(97.95, 20.0)], [(98.00, 10.0)], self.t0)
            plan = engine.build_entry_plan(self._make_signal("LONG"), depth, self.spec, self.slot_cfg)
            assert plan is not None
            ok, _ = await broker.submit_entry(plan, depth)
            self.assertTrue(ok)

            # Hold flat until max_hold_ms -> triggers TTL_CLOSE
            t_ttl = self.t0 + passport.exit.max_hold_ms + 100
            broker.on_depth_update(DepthSnapshot("SUIUSDT", [(98.05, 20.0)], [(98.10, 20.0)], t_ttl))
            _, closed_ttl = await broker.evaluate_maintenance(t_ttl)
            self.assertEqual(len(closed_ttl), 1)
            self.assertEqual(closed_ttl[0].exit_reason, "TTL_CLOSE")


if __name__ == "__main__":
    unittest.main()
