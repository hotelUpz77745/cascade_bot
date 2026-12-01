# ============================================================
# FILE: tests/test_orderbook_math.py
# ROLE: Unit tests for Numba @njit VWAP, limit fill simulation, OBI, and OrderbookHunter
# ============================================================

from __future__ import annotations

import os
import unittest

os.environ["CASCADE_SILENT_MODE"] = "1"

from CORE.MATH.orderbook_math import OrderbookHunter, OrderbookMath


class TestOrderbookMath(unittest.TestCase):
    def setUp(self) -> None:
        self.asks = [(100.0, 1.0), (100.5, 2.0), (101.0, 5.0)]
        self.bids = [(99.9, 2.0), (99.5, 3.0), (99.0, 6.0)]

    def test_vwap_by_usd_and_qty(self) -> None:
        # With discount=1.0: $100 at 100.0 (1 coin) + $100.5 at 100.5 (1 coin) => $200.5 / 2 = 100.25
        vwap_usd = OrderbookMath.calculate_vwap_by_usd(self.asks, target_usd=200.5, volatility_discount=1.0)
        self.assertIsNotNone(vwap_usd)
        assert vwap_usd is not None
        self.assertAlmostEqual(vwap_usd, 100.25, places=6)

        vwap_qty = OrderbookMath.calculate_vwap_by_qty(self.asks, target_qty=2.0, volatility_discount=1.0)
        self.assertIsNotNone(vwap_qty)
        assert vwap_qty is not None
        self.assertAlmostEqual(vwap_qty, 100.25, places=6)

        # Insufficient depth returns None (Protocol Rule 2.2)
        self.assertIsNone(OrderbookMath.calculate_vwap_by_qty(self.asks, target_qty=999.0, volatility_discount=1.0))

    def test_simulate_limit_ioc_fill_full_partial_and_zero(self) -> None:
        # Zero fill when buy limit below ask1
        px0, qty0 = OrderbookMath.simulate_limit_ioc_fill(
            self.asks, target_qty=2.0, limit_price=99.9, is_buy=True, volatility_discount=1.0
        )
        self.assertIsNone(px0)
        self.assertEqual(qty0, 0.0)

        # Partial fill with volatility_discount=0.5: only 0.5 coin available at 100.0
        px1, qty1 = OrderbookMath.simulate_limit_ioc_fill(
            self.asks, target_qty=1.0, limit_price=100.1, is_buy=True, volatility_discount=0.5
        )
        self.assertAlmostEqual(px1 or 0.0, 100.0)
        self.assertAlmostEqual(qty1, 0.5)

        # Sell IOC into bids down to 99.5
        px2, qty2 = OrderbookMath.simulate_limit_ioc_fill(
            self.bids, target_qty=4.0, limit_price=99.5, is_buy=False, volatility_discount=1.0
        )
        # 2@99.9 + 2@99.5 = 398.8 / 4 = 99.7
        self.assertAlmostEqual(px2 or 0.0, 99.7, places=6)
        self.assertAlmostEqual(qty2, 4.0)

    def test_spread_obi_and_qualified_level(self) -> None:
        spread = OrderbookMath.calc_spread_ratio(self.bids, self.asks)
        self.assertIsNotNone(spread)
        assert spread is not None
        self.assertAlmostEqual(spread, (100.0 - 99.9) / 99.95, places=6)

        obi = OrderbookMath.calc_obi_ratio(self.bids, self.asks, depth_levels=2)
        self.assertIsNotNone(obi)
        assert obi is not None
        # bids top2 = 199.8 + 298.5 = 498.3; asks top2 = 100 + 201 = 301.0
        self.assertAlmostEqual(obi, 498.3 / (498.3 + 301.0), places=5)

        adv_long = OrderbookMath.calc_adverse_obi_ratio(self.bids, self.asks, "LONG", depth_levels=2)
        self.assertAlmostEqual(adv_long or 0.0, 1.0 - obi, places=6)

        dust_asks = [(100.0, 0.05), (100.1, 2.0)]
        qual = OrderbookMath.find_first_qualified_level(dust_asks, min_usd=50.0)
        self.assertEqual(qual, (1, 100.1, 200.2))

    def test_orderbook_hunter_liquidity_pool_and_breakeven(self) -> None:
        bids = [(102.5, 0.5), (102.0, 5.0), (101.5, 10.0), (100.5, 20.0)]
        # Virtual TP = 101.4 -> densest level >= 101.4 with vol >= $100 is 101.5 ($1015)
        target_long = OrderbookHunter.find_liquidity_target(bids, virtual_tp=101.4, side="LONG", min_vol_usd=100.0)
        self.assertEqual(target_long, 101.5)

        asks = [(97.5, 0.5), (98.0, 4.0), (98.4, 8.0), (99.5, 20.0)]
        target_short = OrderbookHunter.find_liquidity_target(asks, virtual_tp=98.5, side="SHORT", min_vol_usd=100.0)
        self.assertEqual(target_short, 98.4)

        be_long = OrderbookHunter.calc_breakeven_price(100.0, roundtrip_fee_rate=0.0007, extra_profit_ratio=0.0005, side="LONG")
        self.assertAlmostEqual(be_long, 100.12, places=6)
        be_short = OrderbookHunter.calc_breakeven_price(100.0, roundtrip_fee_rate=0.0007, extra_profit_ratio=0.0005, side="SHORT")
        self.assertAlmostEqual(be_short, 99.88, places=6)


if __name__ == "__main__":
    unittest.main()
