# ============================================================
# FILE: tests/test_tg_and_orchestrator.py
# ROLE: Integration tests for Telegram layer and end-to-end Hedge BotOrchestrator (LIMIT_IOC default)
# ============================================================

from __future__ import annotations

import copy
import json
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock

os.environ["CASCADE_SILENT_MODE"] = "1"

from CORE.models import AggTrade, DepthSnapshot, LiquidationEvent, SpotTick, SymbolSpec
from CORE.orchestrator import BotOrchestrator
from TG.log_export_service import LogExportService
from TG.router import CascadeTelegramRouter
from TG.tg_adapter import TelegramAdapter
from TG.tg_receiver import CascadeTelegramReceiver

PROJECT_ROOT = Path(__file__).resolve().parent.parent


class TestTelegramAndOrchestrator(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.app_cfg = json.loads((PROJECT_ROOT / "CFG" / "app.json").read_text(encoding="utf-8"))

    async def test_telegram_adapter_heartbeat_send_edit_and_autodelete(self) -> None:
        calls: List[tuple[str, Dict[str, Any]]] = []
        fake_now = [1000.0]

        async def fake_post(url: str, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
            calls.append((url.rsplit("/", 1)[-1], payload))
            return {"ok": True, "result": {"message_id": 777}}

        prev_silent = os.environ.get("CASCADE_SILENT_MODE")
        os.environ["CASCADE_SILENT_MODE"] = "0"
        try:
            adapter = TelegramAdapter(
                token="TEST_TOK",
                chat_ids=[610822492],
                http_timeout_sec=5.0,
                post_fn=fake_post,
                now_fn=lambda: fake_now[0],
            )
            self.assertTrue(await adapter.send_or_update_heartbeat("CascadeBot", autodelete_sec=600.0, status_line="OK1"))
            self.assertEqual(calls[-1][0], "sendMessage")

            fake_now[0] = 1300.0
            self.assertTrue(await adapter.send_or_update_heartbeat("CascadeBot", autodelete_sec=600.0, status_line="OK2"))
            self.assertEqual(calls[-1][0], "editMessageText")

            fake_now[0] = 1700.0
            self.assertTrue(await adapter.send_or_update_heartbeat("CascadeBot", autodelete_sec=600.0, status_line="OK3"))
            self.assertEqual([c[0] for c in calls[-2:]], ["deleteMessage", "sendMessage"])
        finally:
            if prev_silent is None:
                os.environ.pop("CASCADE_SILENT_MODE", None)
            else:
                os.environ["CASCADE_SILENT_MODE"] = prev_silent

    async def test_orchestrator_end_to_end_cascade_trade_and_tg_panels(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = copy.deepcopy(self.app_cfg)
            cfg["telegram"]["enabled"] = False
            cfg["analytics"]["cascade_forward_horizons_sec"] = [5, 15]

            orch = BotOrchestrator(
                app_cfg=cfg,
                state_root=root,
                strategies_dir=PROJECT_ROOT / "CFG" / "strategies",
                runtime_dir=root / "runtime",
                analytics_dir=root / "analytics",
                cache_dir=root / "CACHE",
                logs_dir=root / "logs",
                api_key=None,
                api_secret=None,
                tg_token=None,
            )
            spec = SymbolSpec("SUIUSDT", 0.0001, 0.1, 0.1, 5.0, 4, 1)
            orch.initialize_universe(["SUIUSDT"], {"SUIUSDT": spec})

            t0 = 1_700_000_000_000
            for sec in range(35):
                ts = t0 + sec * 1000
                await orch.handle_spot_tick(SpotTick("SUIUSDT", 99.99, 100.01, 100.0, ts))
                await orch.handle_depth(DepthSnapshot("SUIUSDT", [(99.98, 20.0)], [(100.02, 20.0)], ts))
                await orch.handle_agg_trade(AggTrade("SUIUSDT", 100.0, 10.0, 1000.0, True, ts))
                await orch.handle_agg_trade(AggTrade("SUIUSDT", 100.0, 10.0, 1000.0, False, ts + 200))

            t_arm = t0 + 36_000
            await orch.handle_spot_tick(SpotTick("SUIUSDT", 99.85, 99.87, 99.86, t_arm))
            await orch.handle_depth(DepthSnapshot("SUIUSDT", [(97.70, 20.0)], [(97.80, 20.0)], t_arm))
            await orch.handle_liquidation(LiquidationEvent("SUIUSDT", "SELL", 97.75, 150.0, 14662.5, t_arm))
            await orch.handle_agg_trade(AggTrade("SUIUSDT", 97.75, 450.0, 43987.5, True, t_arm))

            t_trig = t_arm + 1500
            await orch.handle_spot_tick(SpotTick("SUIUSDT", 99.85, 99.87, 99.86, t_trig))
            await orch.handle_depth(DepthSnapshot("SUIUSDT", [(97.96, 40.0)], [(98.02, 10.0)], t_trig))
            await orch.handle_agg_trade(AggTrade("SUIUSDT", 98.00, 10.0, 980.0, False, t_trig))

            # Default paper slot uses LIMIT_IOC -> fills immediately over L2 book
            slot = orch.slots[0]
            self.assertTrue(slot.broker.has_open_position("SUIUSDT", "LONG"))

            t_tp = t_trig + 16_000
            await orch.handle_depth(DepthSnapshot("SUIUSDT", [(99.90, 20.0)], [(99.95, 20.0)], t_tp))
            await orch.run_maintenance_step(t_tp)

            self.assertFalse(slot.broker.has_open_position("SUIUSDT"))
            self.assertEqual(slot.analytics.state["trades_total"], 1)
            self.assertGreater(slot.analytics.state["realized_pnl_usd"], 0.0)
            self.assertEqual(slot.recorder.recorded_count, 1)

            log_file = root / "logs" / "all.log"
            log_file.parent.mkdir(parents=True, exist_ok=True)
            log_file.write_text("line1\nline2\nline3\n", encoding="utf-8")
            log_svc = LogExportService(root / "logs", runtime_store=orch.runtime_store)
            tail_out = root / "logs" / "tail.log"
            self.assertTrue(log_svc.extract_log_tail(log_file, tail_out, max_lines=2))
            self.assertEqual(tail_out.read_text(encoding="utf-8").splitlines(), ["line2", "line3"])
            self.assertTrue(orch.runtime_store.export_backup().exists())

            router = CascadeTelegramRouter(orch, log_svc, log_tail_lines=100)
            status_txt = router.format_status_text()
            self.assertIn("CascadeClimax Control Panel", status_txt)
            self.assertIn("sides=<code>single</code>", status_txt)
            self.assertIn("Сайз: <code>$100.00</code>", status_txt)
            self.assertIn("Источник: <code>volume_filter</code>", status_txt)
            self.assertIn("Radar", status_txt)
            self.assertEqual(orch.radar.snapshot(reset=False).triggered_count, 1)
            self.assertIn("Аналитика CascadeClimax", router.format_primary_analytics_text())

            recv = CascadeTelegramReceiver(orch, None, [610822492], root / "logs", 100, 30.0, 10.0)
            self.assertTrue(recv.is_user_allowed(610822492))
            self.assertFalse(recv.is_user_allowed(999999))
            recv_open = CascadeTelegramReceiver(orch, None, [], root / "logs", 100, 30.0, 10.0)
            self.assertTrue(recv_open.is_user_allowed(999999))

    async def test_orchestrator_discovers_distinct_symbol_sources_per_slot(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = copy.deepcopy(self.app_cfg)
            cfg["telegram"]["enabled"] = False
            cfg["active_strategies"]["cascade_climax_ioc_paper"]["symbols"] = "volume_filter"
            cfg["active_strategies"]["cascade_climax_maker_paper"]["enabled"] = True
            cfg["active_strategies"]["cascade_climax_maker_paper"]["symbols"] = "top100"

            orch = BotOrchestrator(
                app_cfg=cfg,
                state_root=root,
                strategies_dir=PROJECT_ROOT / "CFG" / "strategies",
                runtime_dir=root / "runtime",
                analytics_dir=root / "analytics",
                cache_dir=root / "CACHE",
                logs_dir=root / "logs",
                api_key=None,
                api_secret=None,
                tg_token=None,
            )
            sp_sui = SymbolSpec("SUIUSDT", 0.0001, 0.1, 0.1, 5.0, 4, 1)
            sp_xrp = SymbolSpec("XRPUSDT", 0.0001, 0.1, 0.1, 5.0, 4, 1)

            async def fake_discover(source: str = "volume_filter", **_kw: Any):
                if source == "volume_filter":
                    return ["SUIUSDT"], {"SUIUSDT": sp_sui}
                return ["XRPUSDT"], {"XRPUSDT": sp_xrp}

            orch.discovery.discover = AsyncMock(side_effect=fake_discover)  # type: ignore[method-assign]
            union_syms, slot_map, specs = await orch._discover_for_slots(force_refresh=False)
            self.assertEqual(union_syms, ["SUIUSDT", "XRPUSDT"])
            self.assertEqual(slot_map["cascade_climax_ioc_paper"], ["SUIUSDT"])
            self.assertEqual(slot_map["cascade_climax_maker_paper"], ["XRPUSDT"])
            orch.initialize_universe(union_syms, specs, slot_symbols_map=slot_map)
            self.assertEqual(orch.slots[0].eligible_symbols, {"SUIUSDT"})
            self.assertEqual(orch.slots[1].eligible_symbols, {"XRPUSDT"})
            self.assertEqual(set(orch.symbols), {"SUIUSDT", "XRPUSDT"})


if __name__ == "__main__":
    unittest.main()
