# ============================================================
# FILE: CORE/EXECUTION/base_broker.py
# ROLE: Abstract polymorphic broker contract shared by PAPER and PROD modes
# ============================================================

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Dict, List, Optional, Sequence, Tuple

from CORE.models import AggTrade, ClosedTrade, DepthSnapshot, OpenPosition, OrderPlan, PendingOrder


class ExecutionBroker(ABC):
    """
    Polymorphic broker abstraction (adapted from MarioBot):
    decouples BotOrchestrator from whether orders execute in Paper or Prod Binance Futures.
    """

    @abstractmethod
    def restore_and_sync(self, symbols: Sequence[str]) -> int:
        raise NotImplementedError

    @abstractmethod
    def has_open_position(self, symbol: str) -> bool:
        raise NotImplementedError

    @abstractmethod
    def has_pending_order(self, symbol: str) -> bool:
        raise NotImplementedError

    @abstractmethod
    def get_open_position(self, symbol: str) -> Optional[OpenPosition]:
        raise NotImplementedError

    @abstractmethod
    def get_all_open_positions(self) -> Dict[str, OpenPosition]:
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
        reason: str,
        depth: Optional[DepthSnapshot] = None,
        target_price: Optional[float] = None,
        now_ms: Optional[int] = None,
    ) -> Optional[ClosedTrade]:
        raise NotImplementedError

    @abstractmethod
    async def evaluate_maintenance(self, now_ms: int) -> Tuple[List[PendingOrder], List[ClosedTrade]]:
        raise NotImplementedError
