# ============================================================
# FILE: tests/test_config_and_discovery.py
# ROLE: Unit tests for A/B passports, 4 side modes, $20M cached discovery, top100 static list, and WS parsers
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
        self.ioc_raw = json.loads(
            (PROJECT_ROOT / "CFG" / "strategies" / "cascade_climax_ioc_v1.json").read_text(encoding="utf-8")
        )
        self.maker_raw = json.loads(
            (PROJECT_ROOT / "CFG" / "strategies" / "cascade_climax_maker_v1.json").read_text(encoding="utf-8")
        )

    def test_ab_passports_side_modes_and_fail_fast(self) -> None:
        ioc_p = StrategyPassport.from_dict(self.ioc_raw)
        maker_p = StrategyPassport.from_dict(self.maker_raw)
        self.assertEqual(ioc_p.execution.entry_order_type, "LIMIT_IOC")
        self.assertEqual(maker_p.execution.entry_order_type, "POST_ONLY_LIMIT")
        self.assertEqual(ioc_p.sides.mode, "single")
        self.assertEqual(ioc_p.arming.min_liq_usd, 5000.0)

        for mode, exp_l, exp_s, exp_h in [
            ("both", True, True, True),
            ("single", True, True, False),
            ("long_only", True, False, False),
            ("short_only", False, True, False),
        ]:
            mod = copy.deepcopy(self.ioc_raw)
            mod["sides"]["mode"] = mode
            p = StrategyPassport.from_dict(mod)
            self.assertEqual(p.sides.allows_long, exp_l)
            self.assertEqual(p.sides.allows_short, exp_s)
            self.assertEqual(p.sides.allows_simultaneous_hedge, exp_h)

        bad_mode = copy.deepcopy(self.ioc_raw)
        bad_mode["sides"]["mode"] = "invalid_mode"
        with self.assertRaises(ValueError):
            StrategyPassport.from_dict(bad_mode)

        broken = copy.deepcopy(self.ioc_raw)
        del broken["arming"]["min_basis_divergence_ratio"]
        with self.assertRaises(KeyError):
            StrategyPassport.from_dict(broken)

    def test_ab_slots_defaults_ioc_enabled_and_symbols_source_validation(self) -> None:
        ioc_slot = SlotConfig.from_dict(
            "cascade_climax_ioc_paper", self.app_cfg["active_strategies"]["cascade_climax_ioc_paper"]
        )
        maker_slot = SlotConfig.from_dict(
            "cascade_climax_maker_paper", self.app_cfg["active_strategies"]["cascade_climax_maker_paper"]
        )
        self.assertTrue(ioc_slot.enabled)
        self.assertFalse(maker_slot.enabled)
        self.assertEqual(ioc_slot.order_size_usd, 100.0)
        self.assertEqual(ioc_slot.symbols_source, "volume_filter")
        self.assertEqual(ioc_slot.explicit_symbols, [])
        self.assertEqual(self.app_cfg["discovery"]["min_daily_volume_usdt"], 20000000.0)

        # Valid string "top100"
        top_raw = copy.deepcopy(self.app_cfg["active_strategies"]["cascade_climax_ioc_paper"])
        top_raw["symbols"] = "top100"
        top_slot = SlotConfig.from_dict("top_slot", top_raw)
        self.assertEqual(top_slot.symbols_source, "top100")

        # Valid explicit non-empty list
        exp_raw = copy.deepcopy(self.app_cfg["active_strategies"]["cascade_climax_ioc_paper"])
        exp_raw["symbols"] = ["suiusdt", "DOGEUSDT"]
        exp_slot = SlotConfig.from_dict("exp_slot", exp_raw)
        self.assertEqual(exp_slot.symbols_source, "explicit")
        self.assertEqual(exp_slot.explicit_symbols, ["SUIUSDT", "DOGEUSDT"])

        # Empty list [] and unknown string MUST fail fast
        for bad_val in ([], "unknown_preset", 123):
            bad_raw = copy.deepcopy(self.app_cfg["active_strategies"]["cascade_climax_ioc_paper"])
            bad_raw["symbols"] = bad_val
            with self.assertRaises(ValueError):
                SlotConfig.from_dict("bad_slot", bad_raw)

    async def test_volume_filter_20m_caches_and_reuses_until_ttl_expires(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake_now = [10_000.0]
            public = BinancePublicClient(self.app_cfg["binance"])
            public.get_futures_exchange_info = AsyncMock(
                return_value=[
                    _sample_futures_info("BTCUSDT"),
                    _sample_futures_info("SUIUSDT"),
                    _sample_futures_info("ARBUSDT"),
                    _sample_futures_info("ONLYFUTUSDT"),
                    _sample_futures_info("BELOW20MUSDT"),
                ]
            )
            public.get_spot_exchange_info = AsyncMock(
                return_value=[
                    {"symbol": "BTCUSDT", "status": "TRADING", "quoteAsset": "USDT"},
                    {"symbol": "SUIUSDT", "status": "TRADING", "quoteAsset": "USDT"},
                    {"symbol": "ARBUSDT", "status": "TRADING", "quoteAsset": "USDT"},
                    {"symbol": "BELOW20MUSDT", "status": "TRADING", "quoteAsset": "USDT"},
                ]
            )
            public.get_futures_24h_tickers = AsyncMock(
                return_value=[
                    {"symbol": "BTCUSDT", "quoteVolume": "9000000000"},
                    {"symbol": "SUIUSDT", "quoteVolume": "350000000"},
                    {"symbol": "ARBUSDT", "quoteVolume": "25000000"},
                    {"symbol": "ONLYFUTUSDT", "quoteVolume": "200000000"},
                    {"symbol": "BELOW20MUSDT", "quoteVolume": "19500000"},
                ]
            )

            disc_cfg = copy.deepcopy(self.app_cfg["discovery"])
            disc_cfg["universe_cache_ttl_sec"] = 86400.0
            disc = BinanceUniverseDiscovery(
                public_client=public,
                discovery_cfg=disc_cfg,
                binance_cfg=self.app_cfg["binance"],
                cache_dir=root / "CACHE",
                state_root=root,
                now_fn=lambda: fake_now[0],
            )
            syms1, _ = await disc.discover()
            # BTC excluded, ONLYFUT absent on Spot, BELOW20M < $20M
            self.assertEqual(syms1, ["SUIUSDT", "ARBUSDT"])
            self.assertEqual(public.get_futures_24h_tickers.call_count, 1)
            self.assertTrue((root / "CACHE" / "filtered_symbols_cache.json").exists())

            # Second call within TTL reuses cache without hitting REST
            fake_now[0] += 3600.0
            syms2, _ = await disc.discover()
            self.assertEqual(syms2, ["SUIUSDT", "ARBUSDT"])
            self.assertEqual(public.get_futures_24h_tickers.call_count, 1)

            # After TTL expires (> 86400s), refreshes from REST
            fake_now[0] += 90_000.0
            self.assertTrue(disc.is_universe_cache_expired())
            syms3, _ = await disc.discover()
            self.assertEqual(syms3, ["SUIUSDT", "ARBUSDT"])
            self.assertEqual(public.get_futures_24h_tickers.call_count, 2)

    async def test_top100_source_explicit_source_and_active_retention_merge(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            disc_cfg = copy.deepcopy(self.app_cfg["discovery"])
            disc_cfg["static_symbols_file"] = str(PROJECT_ROOT / "CFG" / "top100_symbols.json")

            public = BinancePublicClient(self.app_cfg["binance"])
            public.get_futures_exchange_info = AsyncMock(
                return_value=[_sample_futures_info("SUIUSDT"), _sample_futures_info("XRPUSDT")]
            )
            public.get_spot_exchange_info = AsyncMock(
                return_value=[
                    {"symbol": "SUIUSDT", "status": "TRADING", "quoteAsset": "USDT"},
                    {"symbol": "XRPUSDT", "status": "TRADING", "quoteAsset": "USDT"},
                ]
            )
            disc = BinanceUniverseDiscovery(
                public_client=public,
                discovery_cfg=disc_cfg,
                binance_cfg=self.app_cfg["binance"],
                cache_dir=root / "CACHE",
                state_root=root,
            )
            syms, _ = await disc.discover(source="top100")
            self.assertEqual(syms, ["XRPUSDT", "SUIUSDT"])

            syms_exp, _ = await disc.discover(source="explicit", explicit_symbols=["SUIUSDT", "NONEXISTUSDT"])
            self.assertEqual(syms_exp, ["SUIUSDT"])

            # Active-Trade Protection merge
            eligible, monitored = BinanceUniverseDiscovery.merge_with_retained_active(
                eligible_symbols=["XRPUSDT"],
                active_position_symbols=["SUIUSDT", "DELISTUSDT"],
                hard_blocked_symbols=["DELISTUSDT"],
            )
            self.assertEqual(eligible, {"XRPUSDT"})
            self.assertEqual(monitored, ["XRPUSDT", "SUIUSDT"])

    def test_ws_parsers_handle_canonical_binance_payloads(self) -> None:
        depth_s = FuturesDepthStream(["SUIUSDT"], self.app_cfg["binance"])
        agg_s = FuturesAggTradeStream(["SUIUSDT"], self.app_cfg["binance"])
        liq_s = FuturesLiquidationStream(["SUIUSDT"], self.app_cfg["binance"])
        self.assertIn("/public/stream?streams=suiusdt@depth10@100ms", depth_s.make_url(["SUIUSDT"]))
        self.assertIn("/market/stream?streams=suiusdt@aggTrade", agg_s.make_url(["SUIUSDT"]))
        self.assertTrue(liq_s.make_url().endswith("/market/ws/!forceOrder@arr"))

        depth = FuturesDepthStream.parse_message(
            {"stream": "suiusdt@depth10@100ms", "data": {"s": "SUIUSDT", "E": 1700000001000, "b": [["2.0", "500"]], "a": [["2.002", "400"]]}}
        )
        self.assertIsNotNone(depth)
        trade = FuturesAggTradeStream.parse_message(
            {"stream": "suiusdt@aggTrade", "data": {"s": "SUIUSDT", "p": "1.995", "q": "1000", "T": 1700000001200, "m": True}}
        )
        self.assertIsNotNone(trade)
        liq = FuturesLiquidationStream.parse_message(
            {"e": "forceOrder", "E": 1700000001300, "o": {"s": "SUIUSDT", "S": "SELL", "ap": "1.98", "z": "5000", "T": 1700000001290}}
        )
        self.assertIsNotNone(liq)
        liq_comb = FuturesLiquidationStream.parse_message(
            {"stream": "!forceOrder@arr", "data": {"e": "forceOrder", "E": 1700000001300, "o": {"s": "SUIUSDT", "S": "BUY", "ap": "2.05", "z": "3000", "T": 1700000001295}}}
        )
        self.assertIsNotNone(liq_comb)
        spot = SpotOracleStream.parse_message(
            {"stream": "suiusdt@bookTicker", "data": {"s": "SUIUSDT", "b": "2.010", "a": "2.012"}},
            recv_ts_ms=1700000001350,
        )
        self.assertIsNotNone(spot)


if __name__ == "__main__":
    unittest.main()
