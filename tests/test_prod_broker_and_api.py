# ============================================================
# FILE: tests/test_prod_broker_and_api.py
# ROLE: Unit tests for OrderValidator, HMAC signing, Hedge REST orders, and ProdExecutionBroker dry_run flow
# ============================================================

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock

os.environ["CASCADE_SILENT_MODE"] = "1"

from API.BINANCE.rest_client import BinanceFuturesRestClient
from API.BINANCE.validator import APIResponse, OrderValidator
from c_log import UnifiedLogger
from CORE.config_models import SlotConfig, StrategyPassport
from CORE.EXECUTION.exit_engine import CascadeExitEngine
from CORE.EXECUTION.prod_broker import ProdExecutionBroker
from CORE.EXECUTION.runtime_state_store import RuntimeStateStore
from CORE.models import DepthSnapshot, OrderPlan, SymbolSpec

PROJECT_ROOT = Path(__file__).resolve().parent.parent


class TestProdBrokerAndApi(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.app_cfg = json.loads((PROJECT_ROOT / "CFG" / "app.json").read_text(encoding="utf-8"))
        self.ioc_raw = json.loads(
            (PROJECT_ROOT / "CFG" / "strategies" / "cascade_climax_ioc_v1.json").read_text(encoding="utf-8")
        )
        self.spec = SymbolSpec("SUIUSDT", 0.001, 0.1, 0.1, 5.0, 3, 1)

    def test_order_validator_handles_market_ioc_post_only_and_cancel_2011(self) -> None:
        val = OrderValidator(UnifiedLogger("test_val"))
        self.assertTrue(
            val.validate_order_create(
                APIResponse(success=True, data={"status": "FILLED", "executedQty": "10.0"}),
                order_type="MARKET",
            ).success
        )
        self.assertFalse(
            val.validate_order_create(
                APIResponse(success=True, data={"status": "EXPIRED", "executedQty": "0.0"}),
                order_type="MARKET",
            ).success
        )
        self.assertTrue(
            val.validate_order_cancel(
                APIResponse(success=False, error_code=-2011, error_msg="Unknown order sent")
            ).success
        )

    def test_rest_client_hmac_signing_and_directional_quantization(self) -> None:
        rest = BinanceFuturesRestClient(self.app_cfg["binance"], api_key="k", api_secret="secret_key")
        q = rest.sign_params({"symbol": "SUIUSDT", "side": "BUY", "positionSide": "LONG"}, timestamp_ms=1700000000000)
        self.assertIn("recvWindow=5000", q)
        self.assertIn("positionSide=LONG", q)
        self.assertIn("&signature=", q)

        self.assertAlmostEqual(rest.quantize_price(1.2341, self.spec, is_buy=True), 1.235)
        self.assertAlmostEqual(rest.quantize_price(1.2349, self.spec, is_buy=False), 1.234)
        self.assertAlmostEqual(rest.quantize_qty(10.29, self.spec), 10.2)

    async def test_rest_client_hedge_orders_send_position_side_without_reduce_only(self) -> None:
        cfg = dict(self.app_cfg["binance"])
        cfg["dry_run"] = False
        rest = BinanceFuturesRestClient(cfg, api_key="k", api_secret="s")
        captured: list[dict] = []

        async def fake_req(method: str, path: str, params: dict) -> APIResponse:
            captured.append({"method": method, "path": path, "params": dict(params)})
            return APIResponse(success=True, data={"status": "FILLED", "executedQty": "10.0", "avgPrice": "2.0"})

        rest._signed_request = AsyncMock(side_effect=fake_req)  # type: ignore[method-assign]
        res = await rest.place_order("SUIUSDT", "SELL", "LONG", "MARKET", qty=10.0)
        self.assertTrue(res.success)
        self.assertEqual(captured[0]["params"]["positionSide"], "LONG")
        self.assertNotIn("reduceOnly", captured[0]["params"])

    async def test_prod_broker_dry_run_hedge_entry_never_modifies_leverage(self) -> None:
        passport = StrategyPassport.from_dict(self.ioc_raw)
        slot_cfg = SlotConfig.from_dict(
            "cascade_climax_ioc_paper", self.app_cfg["active_strategies"]["cascade_climax_ioc_paper"]
        )
        rest = BinanceFuturesRestClient(self.app_cfg["binance"], api_key=None, api_secret=None)
        self.assertTrue(rest.dry_run)
        rest.set_leverage = AsyncMock()  # type: ignore[method-assign]
        rest.set_isolated_margin = AsyncMock()  # type: ignore[method-assign]

        with tempfile.TemporaryDirectory() as tmp:
            store = RuntimeStateStore(Path(tmp) / "runtime")
            engine = CascadeExitEngine(passport, qty_zero_epsilon=1e-8)
            broker = ProdExecutionBroker(slot_cfg, passport, rest, engine, store)

            plan = OrderPlan(
                symbol="SUIUSDT",
                side="LONG",
                order_type="LIMIT_IOC",
                qty=50.0,
                limit_price=2.0,
                entry_ref_price=2.0,
                notional_usd=100.0,
                stop_loss=1.98,
                take_profit=2.05,
                signal_ts_ms=1_700_000_000_000,
                extreme_price=1.99,
                spot_price=2.06,
                vwap_price=2.07,
                entry_ttl_ms=2500,
                basis_ratio=-0.029,
            )
            ok, status = await broker.submit_entry(plan, DepthSnapshot("SUIUSDT", [(1.999, 100.0)], [(2.0, 100.0)], 1_700_000_000_000))
            self.assertTrue(ok)
            self.assertEqual(status, "PROD_FILLED")
            self.assertTrue(broker._hedge_mode_ready)
            rest.set_leverage.assert_not_called()
            rest.set_isolated_margin.assert_not_called()
            self.assertTrue(broker.has_open_position("SUIUSDT", "LONG"))

            trade = await broker.submit_close("SUIUSDT", "LONG", "TAKE_PROFIT", target_price=2.05, now_ms=1_700_000_020_000)
            self.assertIsNotNone(trade)
            self.assertFalse(broker.has_open_position("SUIUSDT"))


if __name__ == "__main__":
    unittest.main()
