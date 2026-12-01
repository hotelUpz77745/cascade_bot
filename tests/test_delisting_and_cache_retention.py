# ============================================================
# FILE: tests/test_delisting_and_cache_retention.py
# ROLE: Integration tests for dual-contour anti-delisting guard and active-trade retention on cache rollover
# ============================================================

from __future__ import annotations

import copy
import json
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, Optional
from unittest.mock import AsyncMock

os.environ["CASCADE_SILENT_MODE"] = "1"

from API.BINANCE.cms_client import BinanceCmsNewsClient
from CORE.models import AggTrade, DepthSnapshot, LiquidationEvent, SpotTick, SymbolSpec
from CORE.orchestrator import BotOrchestrator
from CORE.SERVICES.delisting_detector import CascadeDelistingDetector, DelistingDetectorConfig

PROJECT_ROOT = Path(__file__).resolve().parent.parent


class TestDelistingAndCacheRetention(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.app_cfg = json.loads((PROJECT_ROOT / "CFG" / "app.json").read_text(encoding="utf-8"))
        self.spec = SymbolSpec("SUIUSDT", 0.0001, 0.1, 0.1, 5.0, 4, 1)
        self.spec_arb = SymbolSpec("ARBUSDT", 0.0001, 0.1, 0.1, 5.0, 4, 1)

    def _build_orch(self, root: Path, *, sides_mode: str = "single") -> BotOrchestrator:
        cfg = copy.deepcopy(self.app_cfg)
        cfg["telegram"]["enabled"] = False
        strat_dir = root / "CFG" / "strategies"
        strat_dir.mkdir(parents=True, exist_ok=True)
        for fname in ("cascade_climax_ioc_v1.json", "cascade_climax_maker_v1.json"):
            raw = json.loads((PROJECT_ROOT / "CFG" / "strategies" / fname).read_text(encoding="utf-8"))
            raw["sides"]["mode"] = sides_mode
            (strat_dir / fname).write_text(json.dumps(raw), encoding="utf-8")

        return BotOrchestrator(
            app_cfg=cfg,
            state_root=root,
            strategies_dir=strat_dir,
            runtime_dir=root / "runtime",
            analytics_dir=root / "analytics",
            cache_dir=root / "CACHE",
            logs_dir=root / "logs",
            api_key=None,
            api_secret=None,
            tg_token=None,
        )

    async def _trigger_ioc_long(self, orch: BotOrchestrator, symbol: str = "SUIUSDT", t0: int = 1_700_000_000_000) -> int:
        for sec in range(35):
            ts = t0 + sec * 1000
            await orch.handle_spot_tick(SpotTick(symbol, 99.99, 100.01, 100.0, ts))
            await orch.handle_depth(DepthSnapshot(symbol, [(99.98, 20.0)], [(100.02, 20.0)], ts))
            await orch.handle_agg_trade(AggTrade(symbol, 100.0, 10.0, 1000.0, True, ts))
            await orch.handle_agg_trade(AggTrade(symbol, 100.0, 10.0, 1000.0, False, ts + 200))

        t_arm = t0 + 36_000
        await orch.handle_spot_tick(SpotTick(symbol, 99.85, 99.87, 99.86, t_arm))
        await orch.handle_depth(DepthSnapshot(symbol, [(97.70, 20.0)], [(97.80, 20.0)], t_arm))
        await orch.handle_liquidation(LiquidationEvent(symbol, "SELL", 97.75, 150.0, 14662.5, t_arm))
        await orch.handle_agg_trade(AggTrade(symbol, 97.75, 450.0, 43987.5, True, t_arm))

        t_trig = t_arm + 1500
        await orch.handle_spot_tick(SpotTick(symbol, 99.85, 99.87, 99.86, t_trig))
        await orch.handle_depth(DepthSnapshot(symbol, [(97.96, 40.0)], [(98.02, 10.0)], t_trig))
        await orch.handle_agg_trade(AggTrade(symbol, 98.00, 10.0, 980.0, False, t_trig))
        return t_trig

    async def test_delisting_contour1_warn_then_hard_close_and_cache_prune(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            orch = self._build_orch(root)
            orch.discovery.save_cached_universe(["SUIUSDT", "ARBUSDT"])
            orch.initialize_universe(["SUIUSDT", "ARBUSDT"], {"SUIUSDT": self.spec, "ARBUSDT": self.spec_arb})
            await self._trigger_ioc_long(orch, "SUIUSDT")
            slot = orch.slots[0]
            self.assertTrue(slot.broker.has_open_position("SUIUSDT", "LONG"))

            fake_now = [1_700_000_000.0]
            delist_ts_ms = int((fake_now[0] + 10 * 3600) * 1000)  # 10h ahead -> WARN (> 4h threshold)
            fetcher = AsyncMock(return_value=[{"symbol": "SUIUSDT", "status": "TRADING", "deliveryDate": delist_ts_ms}])
            detector = CascadeDelistingDetector(
                cfg=DelistingDetectorConfig.from_dict(self.app_cfg["delisting_detector"]),
                orchestrator=orch,
                instruments_fetcher=fetcher,
                cms_client=None,
                now_fn=lambda: fake_now[0],
            )

            # Phase 1: WARN blocks NEW entries but preserves active trade until hard_close_sec
            act1 = await detector.check_once()
            self.assertEqual(act1, {"SUIUSDT": "WARN"})
            self.assertIn("SUIUSDT", orch.delisting_warned_symbols)
            self.assertNotIn("SUIUSDT", orch.entry_eligible_symbols)
            self.assertTrue(slot.broker.has_open_position("SUIUSDT", "LONG"))

            # Phase 2: 7 hours later (3h left <= 4h hard_close_sec) -> HARD_CLOSE + blacklist + cache prune
            fake_now[0] += 7 * 3600
            act2 = await detector.check_once()
            self.assertEqual(act2, {"SUIUSDT": "HARD_CLOSE"})
            self.assertFalse(slot.broker.has_open_position("SUIUSDT"))
            self.assertIn("SUIUSDT", orch.delisted_blacklist)
            self.assertNotIn("SUIUSDT", orch.symbols)
            cached = json.loads((root / "CACHE" / "filtered_symbols_cache.json").read_text(encoding="utf-8"))
            self.assertEqual(cached["symbols"], ["ARBUSDT"])

    async def test_delisting_contour2_cms_news_triggers_immediate_hard_close(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            orch = self._build_orch(root)
            orch.initialize_universe(["SUIUSDT", "ARBUSDT"], {"SUIUSDT": self.spec, "ARBUSDT": self.spec_arb})
            await self._trigger_ioc_long(orch, "SUIUSDT")

            async def fake_cms_http(url: str, params: Dict[str, Any], timeout_sec: float) -> Optional[Dict[str, Any]]:
                if "list/query" in url:
                    return {
                        "data": {
                            "articles": [
                                {"code": "ART_DELIST_1", "title": "Notice of Removal of USD-M Perpetual Futures Contracts"},
                            ]
                        }
                    }
                return {
                    "data": {
                        "title": "Notice of Removal of USD-M Perpetual Futures Contracts",
                        "body": "Binance Futures will close all positions and delist SUIUSDT perpetual contract.",
                    }
                }

            cms = BinanceCmsNewsClient("https://www.binance.com", http_get_fn=fake_cms_http)
            detector = CascadeDelistingDetector(
                cfg=DelistingDetectorConfig.from_dict(self.app_cfg["delisting_detector"]),
                orchestrator=orch,
                instruments_fetcher=AsyncMock(return_value=[]),
                cms_client=cms,
            )
            act = await detector.check_once()
            self.assertEqual(act, {"SUIUSDT": "HARD_CLOSE"})
            self.assertFalse(orch.slots[0].broker.has_open_position("SUIUSDT"))
            self.assertIn("SUIUSDT", orch.delisted_blacklist)

    async def test_active_trade_protection_retains_in_flight_coin_across_cache_rollover(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            orch = self._build_orch(root)
            orch.initialize_universe(["SUIUSDT", "ARBUSDT"], {"SUIUSDT": self.spec, "ARBUSDT": self.spec_arb})
            t_trig = await self._trigger_ioc_long(orch, "SUIUSDT")
            slot = orch.slots[0]
            self.assertTrue(slot.broker.has_open_position("SUIUSDT", "LONG"))

            # Universe cache expires and refreshes WITHOUT SUIUSDT (e.g. volume dropped < $20M)
            orch.apply_universe_refresh(["ARBUSDT"], {"ARBUSDT": self.spec_arb})

            # SUIUSDT MUST NOT be eligible for NEW entries, BUT MUST stay in monitored symbols & market_states!
            self.assertNotIn("SUIUSDT", orch.entry_eligible_symbols)
            self.assertIn("SUIUSDT", orch.symbols)
            self.assertIn("SUIUSDT", slot.market_states)

            # Engine carries the retained SUIUSDT trade cleanly to Take-Profit
            t_tp = t_trig + 10_000
            await orch.handle_depth(DepthSnapshot("SUIUSDT", [(99.90, 20.0)], [(99.95, 20.0)], t_tp))
            await orch.run_maintenance_step(t_tp)

            self.assertFalse(slot.broker.has_open_position("SUIUSDT"))
            self.assertEqual(slot.analytics.state["trades_total"], 1)
            self.assertGreater(slot.analytics.state["realized_pnl_usd"], 0.0)


if __name__ == "__main__":
    unittest.main()
