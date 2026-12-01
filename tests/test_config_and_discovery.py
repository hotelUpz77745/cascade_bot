# ============================================================
# FILE: tests/test_config_and_discovery.py
# ROLE: Unit tests for strict config parsing, Futures∩Spot discovery, and WS message parsers
# ============================================================

from __future__ import annotations

import copy
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock

os.environ["CASCADE_SILENT_MODE"] = "1"

from API.BINANCE.discovery import BinanceUniverseDiscovery
from API.BINANCE.public import BinancePublicClient
from API.BINANCE.ws_depth_stream import FuturesDepthStream
from API.BINANCE.ws_flow_stream import FuturesAggTradeStream, FuturesLiquidationStream
from API.BINANCE.ws_spot_oracle import SpotOracleStream
from CORE.config_models import SlotConfig, StrategyPassport

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _sample_futures_info(symbol: str, status: str = "TRADING", contract_type: str = "PERPETUAL") -> dict:
    return {
        "symbol": symbol,
        "status": status,
        "contractType": contract_type,
        "quoteAsset": "USDT",
        "pricePrecision": 4,
        "quantityPrecision": 1,
        "filters": [
            {"filterType": "PRICE_FILTER", "tickSize": "0.0001"},
            {"filterType": "LOT_SIZE", "stepSize": "0.1", "minQty": "0.1"},
            {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
        ],
    }


class TestConfigAndDiscovery(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.app_cfg = json.loads((PROJECT_ROOT / "CFG" / "app.json").read_text(encoding="utf-8"))
        self.passport_raw = json.loads(
            (PROJECT_ROOT / "CFG" / "strategies" / "cascade_climax_v1.json").read_text(encoding="utf-8")
        )

    def test_strategy_passport_strict_load_and_fail_fast(self) -> None:
        passport = StrategyPassport.from_dict(self.passport_raw)
        self.assertEqual(passport.strategy_id, "cascade_climax_v1")
        self.assertEqual(passport.execution.entry_order_type, "POST_ONLY_LIMIT")

        broken = copy.deepcopy(self.passport_raw)
        del broken["arming"]["min_basis_divergence_ratio"]
        with self.assertRaises(KeyError):
            StrategyPassport.from_dict(broken)

        bad_bounds = copy.deepcopy(self.passport_raw)
        bad_bounds["exit"]["min_tp_ratio"] = 0.05
        bad_bounds["exit"]["max_tp_ratio"] = 0.02
        with self.assertRaises(ValueError):
            StrategyPassport.from_dict(bad_bounds)

    def test_slot_config_validation(self) -> None:
        raw_slot = self.app_cfg["active_strategies"]["cascade_climax_paper"]
        slot = SlotConfig.from_dict("cascade_climax_paper", raw_slot)
        self.assertEqual(slot.margin_per_trade_usd, 10.0)
        self.assertEqual(slot.leverage, 5)

        bad_slot = copy.deepcopy(raw_slot)
        bad_slot["leverage"] = 0
        with self.assertRaises(ValueError):
            SlotConfig.from_dict("bad", bad_slot)

    async def test_universe_discovery_intersects_futures_and_spot_and_caches_specs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            public = BinancePublicClient(self.app_cfg["binance"])
            public.get_futures_exchange_info = AsyncMock(
                return_value=[
                    _sample_futures_info("BTCUSDT"),
                    _sample_futures_info("SUIUSDT"),
                    _sample_futures_info("ARBUSDT"),
                    _sample_futures_info("ONLYFUTUSDT"),
                    _sample_futures_info("LOWVOLUSDT"),
                ]
            )
            public.get_spot_exchange_info = AsyncMock(
                return_value=[
                    {"symbol": "BTCUSDT", "status": "TRADING", "quoteAsset": "USDT"},
                    {"symbol": "SUIUSDT", "status": "TRADING", "quoteAsset": "USDT"},
                    {"symbol": "ARBUSDT", "status": "TRADING", "quoteAsset": "USDT"},
                    {"symbol": "LOWVOLUSDT", "status": "TRADING", "quoteAsset": "USDT"},
                ]
            )
            public.get_futures_24h_tickers = AsyncMock(
                return_value=[
                    {"symbol": "BTCUSDT", "quoteVolume": "9000000000"},
                    {"symbol": "SUIUSDT", "quoteVolume": "350000000"},
                    {"symbol": "ARBUSDT", "quoteVolume": "120000000"},
                    {"symbol": "ONLYFUTUSDT", "quoteVolume": "200000000"},
                    {"symbol": "LOWVOLUSDT", "quoteVolume": "1000000"},
                ]
            )

            disc = BinanceUniverseDiscovery(
                public_client=public,
                discovery_cfg=self.app_cfg["discovery"],
                binance_cfg=self.app_cfg["binance"],
                cache_dir=Path(tmp),
            )
            syms, specs = await disc.discover()
            # BTCUSDT excluded as major, ONLYFUTUSDT absent on Spot, LOWVOLUSDT < $15M
            self.assertEqual(syms, ["SUIUSDT", "ARBUSDT"])
            self.assertIn("SUIUSDT", specs)
            self.assertAlmostEqual(specs["SUIUSDT"].tick_size, 0.0001)

            cached = disc.load_cached_specs()
            self.assertIsNotNone(cached)
            assert cached is not None
            self.assertIn("ARBUSDT", cached)

    def test_ws_parsers_handle_canonical_binance_payloads(self) -> None:
        depth = FuturesDepthStream.parse_message(
            {
                "stream": "suiusdt@depth10@100ms",
                "data": {"s": "SUIUSDT", "E": 1700000001000, "b": [["2.000", "500"]], "a": [["2.002", "400"]]},
            }
        )
        self.assertIsNotNone(depth)
        assert depth is not None
        self.assertEqual(depth.symbol, "SUIUSDT")
        self.assertEqual(depth.bids[0], (2.0, 500.0))

        trade = FuturesAggTradeStream.parse_message(
            {
                "stream": "suiusdt@aggTrade",
                "data": {"s": "SUIUSDT", "p": "1.995", "q": "1000", "T": 1700000001200, "m": True},
            }
        )
        self.assertIsNotNone(trade)
        assert trade is not None
        self.assertTrue(trade.is_buyer_maker)
        self.assertAlmostEqual(trade.notional_usd, 1995.0)

        liq = FuturesLiquidationStream.parse_message(
            {"e": "forceOrder", "E": 1700000001300, "o": {"s": "SUIUSDT", "S": "SELL", "ap": "1.98", "z": "5000", "T": 1700000001290}}
        )
        self.assertIsNotNone(liq)
        assert liq is not None
        self.assertEqual(liq.side, "SELL")
        self.assertAlmostEqual(liq.notional_usd, 9900.0)

        spot = SpotOracleStream.parse_message(
            {"stream": "suiusdt@bookTicker", "data": {"s": "SUIUSDT", "b": "2.010", "a": "2.012"}},
            recv_ts_ms=1700000001350,
        )
        self.assertIsNotNone(spot)
        assert spot is not None
        self.assertAlmostEqual(spot.mid, 2.011)


if __name__ == "__main__":
    unittest.main()
