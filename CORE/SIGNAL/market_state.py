# ============================================================
# FILE: CORE/SIGNAL/market_state.py
# ROLE: O(1) rolling microstructure buffers (3m VWAP, aggTrade burst/decel, liquidations, Spot Oracle)
# ============================================================

from __future__ import annotations

from collections import deque
from typing import Deque, Optional, Tuple

from CORE.config_models import WindowsMsConfig
from CORE.MATH.orderbook_math import OrderbookMath
from CORE.models import AggTrade, DepthSnapshot, LiquidationEvent, SpotTick


class SymbolMarketState:
    """
    Maintains real-time rolling microstructure metrics for a single Binance symbol using
    C-level collections.deque with O(1) incremental running sums (no O(N) scans per tick).
    """

    def __init__(self, symbol: str, windows_ms: WindowsMsConfig):
        self.symbol: str = symbol.upper().strip()
        self.w = windows_ms

        # Baseline window: (ts_ms, notional_usd, qty)
        self._base_trades: Deque[Tuple[int, float, float]] = deque()
        self._base_notional_sum: float = 0.0
        self._base_qty_sum: float = 0.0
        self._first_trade_ms: Optional[int] = None

        # Burst window: (ts_ms, notional_usd, is_sell_aggr)
        self._burst_trades: Deque[Tuple[int, float, bool]] = deque()
        self._burst_sell_usd: float = 0.0
        self._burst_buy_usd: float = 0.0

        # Deceleration sub-window: (ts_ms, notional_usd, is_sell_aggr)
        self._decel_trades: Deque[Tuple[int, float, bool]] = deque()
        self._decel_sell_usd: float = 0.0
        self._decel_buy_usd: float = 0.0

        # Liquidation window: (ts_ms, notional_usd, is_long_liq)
        self._liqs: Deque[Tuple[int, float, bool]] = deque()
        self._long_liq_usd: float = 0.0
        self._short_liq_usd: float = 0.0

        # Spot Oracle stability window: (ts_ms, spot_mid)
        self._spot_history: Deque[Tuple[int, float]] = deque()

        # Latest snapshots
        self.depth: Optional[DepthSnapshot] = None
        self.spot_tick: Optional[SpotTick] = None
        self.last_trade_price: Optional[float] = None
        self.last_trade_ms: Optional[int] = None

    def _evict_windows(self, now_ms: int) -> None:
        base_cut = now_ms - self.w.baseline_window_ms
        while self._base_trades and self._base_trades[0][0] < base_cut:
            _, not_usd, qty = self._base_trades.popleft()
            self._base_notional_sum = max(0.0, self._base_notional_sum - not_usd)
            self._base_qty_sum = max(0.0, self._base_qty_sum - qty)

        burst_cut = now_ms - self.w.burst_window_ms
        while self._burst_trades and self._burst_trades[0][0] < burst_cut:
            _, not_usd, is_sell = self._burst_trades.popleft()
            if is_sell:
                self._burst_sell_usd = max(0.0, self._burst_sell_usd - not_usd)
            else:
                self._burst_buy_usd = max(0.0, self._burst_buy_usd - not_usd)

        decel_cut = now_ms - self.w.decel_window_ms
        while self._decel_trades and self._decel_trades[0][0] < decel_cut:
            _, not_usd, is_sell = self._decel_trades.popleft()
            if is_sell:
                self._decel_sell_usd = max(0.0, self._decel_sell_usd - not_usd)
            else:
                self._decel_buy_usd = max(0.0, self._decel_buy_usd - not_usd)

        liq_cut = now_ms - self.w.liq_window_ms
        while self._liqs and self._liqs[0][0] < liq_cut:
            _, not_usd, is_long_liq = self._liqs.popleft()
            if is_long_liq:
                self._long_liq_usd = max(0.0, self._long_liq_usd - not_usd)
            else:
                self._short_liq_usd = max(0.0, self._short_liq_usd - not_usd)

        spot_cut = now_ms - self.w.spot_stability_window_ms
        while len(self._spot_history) > 1 and self._spot_history[0][0] < spot_cut:
            self._spot_history.popleft()

    def on_agg_trade(self, trade: AggTrade) -> None:
        ts = trade.event_time_ms
        if self._first_trade_ms is None:
            self._first_trade_ms = ts
        self.last_trade_price = trade.price
        self.last_trade_ms = ts

        is_sell = bool(trade.is_buyer_maker)
        self._base_trades.append((ts, trade.notional_usd, trade.qty))
        self._base_notional_sum += trade.notional_usd
        self._base_qty_sum += trade.qty

        self._burst_trades.append((ts, trade.notional_usd, is_sell))
        if is_sell:
            self._burst_sell_usd += trade.notional_usd
        else:
            self._burst_buy_usd += trade.notional_usd

        self._decel_trades.append((ts, trade.notional_usd, is_sell))
        if is_sell:
            self._decel_sell_usd += trade.notional_usd
        else:
            self._decel_buy_usd += trade.notional_usd

        self._evict_windows(ts)

    def on_liquidation(self, event: LiquidationEvent) -> None:
        ts = event.event_time_ms
        is_long_liq = event.side.upper() == "SELL"
        self._liqs.append((ts, event.notional_usd, is_long_liq))
        if is_long_liq:
            self._long_liq_usd += event.notional_usd
        else:
            self._short_liq_usd += event.notional_usd
        self._evict_windows(ts)

    def on_depth(self, snap: DepthSnapshot) -> None:
        self.depth = snap

    def on_spot_tick(self, tick: SpotTick) -> None:
        self.spot_tick = tick
        self._spot_history.append((tick.event_time_ms, tick.mid))
        spot_cut = tick.event_time_ms - self.w.spot_stability_window_ms
        while len(self._spot_history) > 1 and self._spot_history[0][0] < spot_cut:
            self._spot_history.popleft()

    def is_warmed_up(self, now_ms: int) -> bool:
        if self._first_trade_ms is None:
            return False
        return (now_ms - self._first_trade_ms) >= self.w.min_baseline_warmup_ms

    def get_perp_mid(self) -> Optional[float]:
        if self.depth is not None:
            mid = OrderbookMath.calc_top_mid_price(self.depth.bids, self.depth.asks)
            if mid is not None:
                return mid
        return self.last_trade_price

    def get_spot_mid(self) -> Optional[float]:
        return self.spot_tick.mid if self.spot_tick is not None else None

    def get_rolling_vwap(self, now_ms: int) -> Optional[float]:
        self._evict_windows(now_ms)
        if self._base_qty_sum <= 0.0:
            return None
        return self._base_notional_sum / self._base_qty_sum

    def get_basis_ratio(self) -> Optional[float]:
        """(perp_mid - spot_mid) / spot_mid; negative = perp dumped below spot."""
        perp = self.get_perp_mid()
        spot = self.get_spot_mid()
        if perp is None or spot is None or spot <= 0.0:
            return None
        return (perp - spot) / spot

    def get_spot_move_ratio(self) -> Optional[float]:
        """Relative spot displacement across spot_stability_window_ms."""
        if len(self._spot_history) < 2:
            return None
        oldest_mid = self._spot_history[0][1]
        latest_mid = self._spot_history[-1][1]
        if oldest_mid <= 0.0:
            return None
        return (latest_mid - oldest_mid) / oldest_mid

    def get_baseline_usd_per_sec(self, now_ms: int) -> Optional[float]:
        self._evict_windows(now_ms)
        if self._first_trade_ms is None or self._base_notional_sum <= 0.0:
            return None
        observed_ms = min(self.w.baseline_window_ms, max(1000, now_ms - self._first_trade_ms))
        return self._base_notional_sum / (observed_ms / 1000.0)

    def get_burst_metrics(self, now_ms: int, side: str) -> Tuple[float, Optional[float]]:
        """
        For side='LONG' (catching dump): evaluates aggressive SELL burst.
        For side='SHORT' (catching squeeze): evaluates aggressive BUY burst.
        Returns (burst_usd, surge_multiplier_vs_baseline).
        """
        self._evict_windows(now_ms)
        burst_usd = self._burst_sell_usd if side.upper() == "LONG" else self._burst_buy_usd
        base_rate = self.get_baseline_usd_per_sec(now_ms)
        if base_rate is None or base_rate <= 0.0:
            return burst_usd, None
        burst_rate = burst_usd / max(0.001, self.w.burst_window_ms / 1000.0)
        return burst_usd, burst_rate / base_rate

    def get_decel_usd_per_sec(self, now_ms: int, side: str) -> float:
        self._evict_windows(now_ms)
        decel_usd = self._decel_sell_usd if side.upper() == "LONG" else self._decel_buy_usd
        return decel_usd / max(0.001, self.w.decel_window_ms / 1000.0)

    def get_liq_usd(self, now_ms: int, side: str) -> float:
        """LONG entry watches LONG liquidations (SELL); SHORT entry watches SHORT liquidations (BUY)."""
        self._evict_windows(now_ms)
        return self._long_liq_usd if side.upper() == "LONG" else self._short_liq_usd

    def get_max_burst_usd(self) -> float:
        return max(self._burst_sell_usd, self._burst_buy_usd)

    def get_max_liq_usd(self) -> float:
        return max(self._long_liq_usd, self._short_liq_usd)

    def get_oracle_age_ms(self, now_ms: int, spot_stream_age_ms: Optional[int] = None) -> Optional[int]:
        """
        Checks freshness of Futures depth (Binance server clock) and Spot Oracle.
        When spot_stream_age_ms is supplied (global Spot WS monotonic heartbeat), a quiet
        mid-cap symbol whose Spot bid/ask didn't change for >1.5s won't trigger false ORACLE_DESYNC,
        while a stalled Spot WS connection still halts entries immediately.
        """
        if self.spot_tick is None or self.depth is None:
            return None
        depth_age = abs(now_ms - self.depth.event_time_ms)
        spot_age = spot_stream_age_ms if spot_stream_age_ms is not None else abs(now_ms - self.spot_tick.event_time_ms)
        return max(depth_age, spot_age)
