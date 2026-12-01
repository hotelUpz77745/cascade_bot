# ============================================================
# FILE: CORE/EXECUTION/base_broker.py
# ROLE: Abstract polymorphic Hedge-ready broker contract shared by PAPER and PROD modes
# ============================================================

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Dict, List, Optional, Sequence, Set, Tuple

from CORE.models import (
    AggTrade,
    ClosedTrade,
    DepthSnapshot,
    OpenPosition,
    OrderPlan,
    PendingOrder,
    PositionKey,
    SideType,
)


class ExecutionBroker(ABC):
    """
    Polymorphic Hedge-mode broker contract:
    positions and pending orders are keyed by (symbol, side) so 'both' mode supports
    simultaneous LONG & SHORT legs while 'single'/'long_only'/'short_only' enforce constraints.
    """

    @abstractmethod
    def restore_and_sync(self, symbols: Sequence[str]) -> int:
        raise NotImplementedError

    @abstractmethod
    def has_open_position(self, symbol: str, side: Optional[SideType] = None) -> bool:
        raise NotImplementedError

    @abstractmethod
    def has_pending_order(self, symbol: str, side: Optional[SideType] = None) -> bool:
        raise NotImplementedError

    @abstractmethod
    def get_open_position(self, symbol: str, side: SideType) -> Optional[OpenPosition]:
        raise NotImplementedError

    @abstractmethod
    def get_all_open_positions(self) -> Dict[PositionKey, OpenPosition]:
        raise NotImplementedError

    @abstractmethod
    def get_active_symbols(self) -> Set[str]:
        """Returns all symbols that currently have an open position or pending order."""
        raise NotImplementedError

    @abstractmethod
    def get_blocked_sides(self, symbol: str) -> Set[SideType]:
        """Returns sides currently blocked for new entries on symbol per passport.sides.mode."""
        raise NotImplementedError

    @abstractmethod
    def open_positions_count(self) -> int:
        raise NotImplementedError

    @abstractmethod
    def pending_orders_count(self) -> int:
        raise NotImplementedError

    @abstractmethod
    def get_equity_usd(self) -> float:
        raise NotImplementedError

    @abstractmethod
    def get_realized_balance_usd(self) -> float:
        raise NotImplementedError

    @abstractmethod
    def get_last_prices(self) -> Dict[str, float]:
        raise NotImplementedError

    @abstractmethod
    def on_depth_update(self, depth: DepthSnapshot) -> None:
        raise NotImplementedError

    @abstractmethod
    def on_agg_trade(self, trade: AggTrade) -> List[OpenPosition]:
        raise NotImplementedError

    @abstractmethod
    async def submit_entry(self, plan: OrderPlan, depth: Optional[DepthSnapshot]) -> Tuple[bool, str]:
        raise NotImplementedError

    @abstractmethod
    async def submit_close(
        self,
        symbol: str,
        side: SideType,
        reason: str,
        depth: Optional[DepthSnapshot] = None,
        target_price: Optional[float] = None,
        now_ms: Optional[int] = None,
    ) -> Optional[ClosedTrade]:
        raise NotImplementedError

    @abstractmethod
    async def cancel_pending_orders_for_symbol(self, symbol: str) -> int:
        raise NotImplementedError

    @abstractmethod
    async def close_all_sides(
        self,
        symbol: str,
        reason: str,
        now_ms: Optional[int] = None,
    ) -> List[ClosedTrade]:
        raise NotImplementedError

    @abstractmethod
    async def evaluate_maintenance(self, now_ms: int) -> Tuple[List[PendingOrder], List[ClosedTrade]]:
        raise NotImplementedError
