# ============================================================
# FILE: CORE/models.py
# ROLE: Pure typed domain models for streams, signals, orders, and positions
# ============================================================

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Literal, Optional, Tuple

SideType = Literal["LONG", "SHORT"]
SideModeType = Literal["both", "single", "long_only", "short_only"]
OrderType = Literal["POST_ONLY_LIMIT", "LIMIT_IOC", "MARKET"]
PriceLevel = Tuple[float, float]
PositionKey = Tuple[str, SideType]


@dataclass(frozen=True)
class SymbolSpec:
    """Exchange trading precision and lot constraints for a Binance Futures symbol."""

    symbol: str
    tick_size: float
    step_size: float
    min_qty: float
    min_notional_usd: float
    price_precision: int
    qty_precision: int


@dataclass(frozen=True)
class DepthSnapshot:
    """L2 orderbook top-N snapshot from Binance Futures."""

    symbol: str
    bids: List[PriceLevel]
    asks: List[PriceLevel]
    event_time_ms: int


@dataclass(frozen=True)
class AggTrade:
    """Aggregated market trade event from Binance Futures (<symbol>@aggTrade)."""

    symbol: str
    price: float
    qty: float
    notional_usd: float
    is_buyer_maker: bool
    event_time_ms: int


@dataclass(frozen=True)
class LiquidationEvent:
    """Forced liquidation order event from Binance Futures (!forceOrder@arr)."""

    symbol: str
    side: str  # "SELL" = liquidated LONG, "BUY" = liquidated SHORT
    price: float
    qty: float
    notional_usd: float
    event_time_ms: int


@dataclass(frozen=True)
class SpotTick:
    """Binance Spot best bid/ask oracle quote (<symbol>@bookTicker)."""

    symbol: str
    bid: float
    ask: float
    mid: float
    event_time_ms: int


@dataclass(frozen=True)
class CascadeSignal:
    """Confirmed 2-phase liquidation cascade climax signal ready for execution."""

    symbol: str
    side: SideType
    signal_ts_ms: int
    entry_ref_price: float
    extreme_price: float
    spot_price: float
    vwap_price: float
    basis_ratio: float
    vwap_dev_ratio: float
    burst_usd: float
    volume_surge_mult: float
    liq_usd: float
    obi_ratio: float
    spread_ratio: float


@dataclass(frozen=True)
class OrderPlan:
    """Validated entry order plan handed to an ExecutionBroker."""

    symbol: str
    side: SideType
    order_type: OrderType
    qty: float
    limit_price: Optional[float]
    entry_ref_price: float
    margin_usd: float
    leverage: int
    stop_loss: float
    take_profit: float
    signal_ts_ms: int
    extreme_price: float
    spot_price: float
    vwap_price: float
    entry_ttl_ms: int
    basis_ratio: float


@dataclass
class PendingOrder:
    """Resting passive entry order awaiting trade-through fill or TTL expiry."""

    order_id: str
    symbol: str
    side: SideType
    order_type: OrderType
    qty: float
    limit_price: float
    margin_usd: float
    leverage: int
    stop_loss: float
    take_profit: float
    created_ts_ms: int
    expires_ts_ms: int
    extreme_price: float
    spot_price: float
    vwap_price: float


@dataclass
class OpenPosition:
    """Active isolated-margin position tracked by paper or live broker."""

    symbol: str
    side: SideType
    qty: float
    entry_price: float
    entry_ts_ms: int
    margin_usd: float
    leverage: int
    liquidation_price: float
    stop_loss: Optional[float]
    take_profit: Optional[float]
    breakeven_activated: bool
    entry_fee_usd: float
    entry_order_type: OrderType
    extreme_price: float
    spot_price_at_entry: float
    vwap_at_entry: float
    peak_favorable_price: float


@dataclass(frozen=True)
class ClosedTrade:
    """Immutable record of a settled trade for ledger and performance analytics."""

    symbol: str
    side: SideType
    qty: float
    entry_price: float
    exit_price: float
    entry_ts_ms: int
    exit_ts_ms: int
    margin_usd: float
    leverage: int
    stop_loss: Optional[float]
    take_profit: Optional[float]
    gross_pnl_usd: float
    fees_usd: float
    net_pnl_usd: float
    roi_on_margin_ratio: float
    exit_reason: str
    entry_order_type: OrderType
