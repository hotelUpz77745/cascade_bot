# ============================================================
# FILE: CORE/MATH/orderbook_math.py
# ROLE: Numba @njit L2 orderbook VWAP, limit-fill simulation, OBI, and OrderbookHunter
# ============================================================

from __future__ import annotations

from typing import List, Optional, Sequence, Tuple

import numpy as np
from numba import njit

from CORE.models import PriceLevel


@njit(fastmath=True, cache=True)
def calc_vwap_usd_jit(book_array: np.ndarray, target_usd: float, volatility_discount: float) -> float:
    """Calculates execution VWAP price for entering target_usd across L2 orderbook levels."""
    total_coins = 0.0
    needed_usd = target_usd

    for i in range(book_array.shape[0]):
        price = book_array[i, 0]
        qty = book_array[i, 1] * volatility_discount
        if price <= 0.0 or qty <= 0.0:
            continue
        level_usd = price * qty
        if needed_usd >= level_usd:
            total_coins += qty
            needed_usd -= level_usd
        else:
            total_coins += needed_usd / price
            needed_usd = 0.0
            break

    if needed_usd > 0.0 or total_coins <= 0.0:
        return 0.0
    return target_usd / total_coins


@njit(fastmath=True, cache=True)
def calc_vwap_qty_jit(book_array: np.ndarray, target_qty: float, volatility_discount: float) -> float:
    """Calculates execution VWAP price for absorbing target_qty across L2 orderbook levels."""
    total_usd = 0.0
    needed_qty = target_qty

    for i in range(book_array.shape[0]):
        price = book_array[i, 0]
        qty = book_array[i, 1] * volatility_discount
        if price <= 0.0 or qty <= 0.0:
            continue
        if needed_qty >= qty:
            total_usd += price * qty
            needed_qty -= qty
        else:
            total_usd += price * needed_qty
            needed_qty = 0.0
            break

    if needed_qty > 0.0 or target_qty <= 0.0:
        return 0.0
    return total_usd / target_qty


@njit(fastmath=True, cache=True)
def calc_execution_qty_limit_jit(
    book_array: np.ndarray,
    target_qty: float,
    limit_price: float,
    is_buy: bool,
    volatility_discount: float,
) -> Tuple[float, float]:
    """
    Simulates LIMIT_IOC fill over real L2 book levels up to limit_price.
    Returns (vwap_price, filled_qty). Returns (0.0, 0.0) when zero fill.
    """
    total_usd = 0.0
    needed_qty = target_qty
    filled_qty = 0.0

    for i in range(book_array.shape[0]):
        price = book_array[i, 0]
        qty = book_array[i, 1] * volatility_discount
        if price <= 0.0 or qty <= 0.0:
            continue
        if is_buy and price > limit_price:
            break
        if (not is_buy) and price < limit_price:
            break
        if needed_qty >= qty:
            total_usd += price * qty
            needed_qty -= qty
            filled_qty += qty
        else:
            total_usd += price * needed_qty
            filled_qty += needed_qty
            needed_qty = 0.0
            break

    if filled_qty <= 0.0:
        return 0.0, 0.0
    return total_usd / filled_qty, filled_qty


class OrderbookMath:
    """High-speed L2 orderbook wrappers (adapted from ProdSpread/CORE/math_core.py)."""

    @staticmethod
    def calculate_vwap_by_usd(
        book_side: Sequence[PriceLevel],
        target_usd: float,
        volatility_discount: float,
    ) -> Optional[float]:
        if not book_side or target_usd <= 0.0:
            return None
        arr = np.asarray(book_side, dtype=np.float64)
        px = float(calc_vwap_usd_jit(arr, float(target_usd), float(volatility_discount)))
        return px if px > 0.0 else None

    @staticmethod
    def calculate_vwap_by_qty(
        book_side: Sequence[PriceLevel],
        target_qty: float,
        volatility_discount: float,
    ) -> Optional[float]:
        if not book_side or target_qty <= 0.0:
            return None
        arr = np.asarray(book_side, dtype=np.float64)
        px = float(calc_vwap_qty_jit(arr, float(target_qty), float(volatility_discount)))
        return px if px > 0.0 else None

    @staticmethod
    def simulate_limit_ioc_fill(
        book_side: Sequence[PriceLevel],
        target_qty: float,
        limit_price: float,
        *,
        is_buy: bool,
        volatility_discount: float,
    ) -> Tuple[Optional[float], float]:
        if not book_side or target_qty <= 0.0 or limit_price <= 0.0:
            return None, 0.0
        arr = np.asarray(book_side, dtype=np.float64)
        vwap_px, filled_qty = calc_execution_qty_limit_jit(
            arr, float(target_qty), float(limit_price), bool(is_buy), float(volatility_discount)
        )
        if filled_qty <= 0.0 or vwap_px <= 0.0:
            return None, 0.0
        return float(vwap_px), float(filled_qty)

    @staticmethod
    def find_first_qualified_level(
        levels: Sequence[PriceLevel],
        min_usd: float,
    ) -> Optional[Tuple[int, float, float]]:
        """Finds first L2 level with USD depth >= min_usd (filters frontrun dust)."""
        for idx, (price, qty) in enumerate(levels):
            usd_vol = float(price) * float(qty)
            if usd_vol >= min_usd:
                return idx, float(price), usd_vol
        return None

    @staticmethod
    def calc_top_mid_price(bids: Sequence[PriceLevel], asks: Sequence[PriceLevel]) -> Optional[float]:
        if not bids or not asks:
            return None
        bid1 = float(bids[0][0])
        ask1 = float(asks[0][0])
        if bid1 <= 0.0 or ask1 <= 0.0:
            return None
        return (bid1 + ask1) * 0.5

    @staticmethod
    def calc_spread_ratio(bids: Sequence[PriceLevel], asks: Sequence[PriceLevel]) -> Optional[float]:
        mid = OrderbookMath.calc_top_mid_price(bids, asks)
        if mid is None or mid <= 0.0:
            return None
        return (float(asks[0][0]) - float(bids[0][0])) / mid

    @staticmethod
    def calc_obi_ratio(
        bids: Sequence[PriceLevel],
        asks: Sequence[PriceLevel],
        depth_levels: int,
    ) -> Optional[float]:
        """Returns bid dominance ratio bid_usd / (bid_usd + ask_usd) in [0.0, 1.0]."""
        if not bids or not asks or depth_levels <= 0:
            return None
        bid_usd = sum(float(p) * float(q) for p, q in bids[:depth_levels])
        ask_usd = sum(float(p) * float(q) for p, q in asks[:depth_levels])
        total = bid_usd + ask_usd
        if total <= 0.0:
            return None
        return bid_usd / total

    @staticmethod
    def calc_adverse_obi_ratio(
        bids: Sequence[PriceLevel],
        asks: Sequence[PriceLevel],
        side: str,
        depth_levels: int,
    ) -> Optional[float]:
        """Returns opposing orderbook pressure in [0.0, 1.0] (higher = more hostile to side)."""
        bid_dom = OrderbookMath.calc_obi_ratio(bids, asks, depth_levels)
        if bid_dom is None:
            return None
        return (1.0 - bid_dom) if side.upper() == "LONG" else bid_dom


class OrderbookHunter:
    """
    Liquidity-hunting exit helper adapted from ProdSpread v11:
    scans L2 book for the densest resting liquidity pool at or better than virtual TP.
    """

    @staticmethod
    def find_liquidity_target(
        depth_levels: List[PriceLevel],
        virtual_tp: float,
        side: str,
        min_vol_usd: float,
    ) -> Optional[float]:
        """
        LONG exit scans bids (descending) for price >= virtual_tp with max USD volume >= min_vol_usd.
        SHORT exit scans asks (ascending) for price <= virtual_tp with max USD volume >= min_vol_usd.
        """
        if not depth_levels or virtual_tp <= 0.0:
            return None

        best_price: Optional[float] = None
        max_vol_usd = -1.0
        is_long = side.upper() == "LONG"

        for price, qty in depth_levels:
            p = float(price)
            vol_usd = p * float(qty)
            if is_long:
                if p >= virtual_tp:
                    if vol_usd >= min_vol_usd and vol_usd > max_vol_usd:
                        max_vol_usd = vol_usd
                        best_price = p
                else:
                    break
            else:
                if p <= virtual_tp:
                    if vol_usd >= min_vol_usd and vol_usd > max_vol_usd:
                        max_vol_usd = vol_usd
                        best_price = p
                else:
                    break

        return best_price

    @staticmethod
    def calc_breakeven_price(
        entry_price: float,
        roundtrip_fee_rate: float,
        extra_profit_ratio: float,
        side: str,
    ) -> float:
        """Computes breakeven price covering entry+exit fees plus extra micro-profit buffer."""
        markup = float(roundtrip_fee_rate) + float(extra_profit_ratio)
        if side.upper() == "LONG":
            return entry_price * (1.0 + markup)
        return entry_price * (1.0 - markup)
