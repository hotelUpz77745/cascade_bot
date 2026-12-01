# ============================================================
# FILE: CORE/EXECUTION/prod_broker.py
# ROLE: Prod-ready Binance Futures ExecutionBroker (ISOLATED margin + dry_run safety lock)
# ============================================================

from __future__ import annotations

import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

from API.BINANCE.rest_client import BinanceFuturesRestClient
from c_log import UnifiedLogger
from CORE.config_models import SlotConfig, StrategyPassport
from CORE.EXECUTION.base_broker import ExecutionBroker
from CORE.EXECUTION.exit_engine import CascadeExitEngine
from CORE.EXECUTION.runtime_state_store import RuntimeStateStore
from CORE.MATH.orderbook_math import OrderbookMath
from CORE.models import AggTrade, ClosedTrade, DepthSnapshot, OpenPosition, OrderPlan, PendingOrder


class ProdExecutionBroker(ExecutionBroker):
    """
    Production Binance USD-M Futures broker implementing the exact same ExecutionBroker
    contract as PaperExecutionBroker:
    - enforces ISOLATED margin and leverage once per symbol;
    - dispatches POST_ONLY_LIMIT (GTX), LIMIT_IOC (IOC), or MARKET reduceOnly exits;
    - respects binance.dry_run flag in CFG/app.json so PROD can be dry-tested safely.
    """

    def __init__(
        self,
        slot_cfg: SlotConfig,
        passport: StrategyPassport,
        rest_client: BinanceFuturesRestClient,
        exit_engine: CascadeExitEngine,
        runtime_store: RuntimeStateStore,
        analytics: Optional[Any] = None,
        on_trade_event: Optional[Callable[[str], None]] = None,
    ):
        self.slot_cfg = slot_cfg
        self.passport = passport
        self.rest = rest_client
        self.exit_engine = exit_engine
        self.runtime_store = runtime_store
        self.analytics = analytics
        self.on_trade_event = on_trade_event
        self.logger = UnifiedLogger(f"ProdBroker.{slot_cfg.slot_id}")

        self.start_balance_usd: float = slot_cfg.start_balance_usd
        self.balance_usd: float = slot_cfg.start_balance_usd
        self.positions: Dict[str, OpenPosition] = {}
        self.pending_orders: Dict[str, PendingOrder] = {}
        self.last_depths: Dict[str, DepthSnapshot] = {}
        self.last_prices: Dict[str, float] = {}
        self._isolated_ready: Set[str] = set()

    def restore_and_sync(self, symbols: Sequence[str]) -> int:
        meta = self.runtime_store.load_slot_meta(self.slot_cfg.slot_id, self.start_balance_usd)
        self.balance_usd = float(meta["realized_balance_usd"])
        self.positions = self.runtime_store.load_slot_positions(self.slot_cfg.slot_id, symbols)
        self.logger.info(
            f"[PROD dry_run={self.rest.dry_run}] Restored slot={self.slot_cfg.slot_id}: open={len(self.positions)}"
        )
        return len(self.positions)

    def _persist(self, symbol: str) -> None:
        self.runtime_store.save_symbol_position(self.slot_cfg.slot_id, symbol, self.positions.get(symbol))
        self.runtime_store.save_slot_meta(self.slot_cfg.slot_id, self.start_balance_usd, self.balance_usd)

    def has_open_position(self, symbol: str) -> bool:
        return symbol.upper() in self.positions

    def has_pending_order(self, symbol: str) -> bool:
        return symbol.upper() in self.pending_orders

    def get_open_position(self, symbol: str) -> Optional[OpenPosition]:
        return self.positions.get(symbol.upper())

    def get_all_open_positions(self) -> Dict[str, OpenPosition]:
        return dict(self.positions)

    def open_positions_count(self) -> int:
        return len(self.positions)

    def pending_orders_count(self) -> int:
        return len(self.pending_orders)

    def get_realized_balance_usd(self) -> float:
        return self.balance_usd

    def get_last_prices(self) -> Dict[str, float]:
        return dict(self.last_prices)

    def get_equity_usd(self) -> float:
        unr = 0.0
        for sym, pos in self.positions.items():
            px = self.last_prices.get(sym, pos.entry_price)
            raw_pnl = (px - pos.entry_price) * pos.qty if pos.side == "LONG" else (pos.entry_price - px) * pos.qty
            unr += max(-pos.margin_usd, raw_pnl)
        return max(0.0, self.balance_usd + unr)

    def on_depth_update(self, depth: DepthSnapshot) -> None:
        sym = depth.symbol.upper()
        self.last_depths[sym] = depth
        mid = OrderbookMath.calc_top_mid_price(depth.bids, depth.asks)
        if mid is not None:
            self.last_prices[sym] = mid

    def on_agg_trade(self, trade: AggTrade) -> List[OpenPosition]:
        self.last_prices[trade.symbol.upper()] = trade.price
        return []

    async def _ensure_isolated_and_leverage(self, symbol: str) -> bool:
        if symbol in self._isolated_ready:
            return True
        res_m = await self.rest.set_isolated_margin(symbol)
        if not res_m.success:
            self.logger.error(f"[PROD] Failed ISOLATED margin on {symbol}: {res_m.error_msg}")
            return False
        res_l = await self.rest.set_leverage(symbol, self.slot_cfg.leverage)
        if not res_l.success:
            self.logger.error(f"[PROD] Failed leverage {self.slot_cfg.leverage}x on {symbol}: {res_l.error_msg}")
            return False
        self._isolated_ready.add(symbol)
        return True

    async def submit_entry(self, plan: OrderPlan, depth: Optional[DepthSnapshot]) -> Tuple[bool, str]:
        sym = plan.symbol.upper()
        if sym in self.positions or sym in self.pending_orders:
            return False, "SYMBOL_BUSY"
        if (len(self.positions) + len(self.pending_orders)) >= self.slot_cfg.max_open_positions:
            return False, "MAX_OPEN_POSITIONS"
        if not await self._ensure_isolated_and_leverage(sym):
            return False, "MARGIN_SETUP_FAILED"

        order_side = "BUY" if plan.side == "LONG" else "SELL"
        res = await self.rest.place_order(
            symbol=sym,
            order_side=order_side,
            order_type=plan.order_type,
            qty=plan.qty,
            price=plan.limit_price,
            reduce_only=False,
        )
        if not res.success or not isinstance(res.data, dict):
            return False, f"REST_REJECTED:{res.error_msg}"

        status = str(res.data.get("status") or "").upper()
        exec_qty = float(res.data.get("executedQty") or 0.0)
        avg_px = float(res.data.get("avgPrice") or plan.limit_price or plan.entry_ref_price)

        if status == "NEW" and exec_qty <= 0.0 and plan.limit_price is not None:
            self.pending_orders[sym] = PendingOrder(
                order_id=str(res.data.get("orderId") or ""),
                symbol=sym,
                side=plan.side,
                order_type=plan.order_type,
                qty=plan.qty,
                limit_price=plan.limit_price,
                margin_usd=plan.margin_usd,
                leverage=plan.leverage,
                stop_loss=plan.stop_loss,
                take_profit=plan.take_profit,
                created_ts_ms=plan.signal_ts_ms,
                expires_ts_ms=plan.signal_ts_ms + plan.entry_ttl_ms,
                extreme_price=plan.extreme_price,
                spot_price=plan.spot_price,
                vwap_price=plan.vwap_price,
            )
            return True, "PENDING_POST_ONLY"

        if exec_qty <= 0.0:
            return False, "ZERO_FILL"

        fee_rate = (
            self.passport.execution.maker_fee_rate
            if plan.order_type == "POST_ONLY_LIMIT"
            else self.passport.execution.taker_fee_rate
        )
        entry_fee = (exec_qty * avg_px) * fee_rate
        liq_px = CascadeExitEngine.calc_isolated_liquidation_price(
            avg_px, plan.side, plan.leverage, self.passport.execution.maintenance_margin_ratio
        )
        self.positions[sym] = OpenPosition(
            symbol=sym,
            side=plan.side,
            qty=exec_qty,
            entry_price=avg_px,
            entry_ts_ms=plan.signal_ts_ms,
            margin_usd=plan.margin_usd,
            leverage=plan.leverage,
            liquidation_price=liq_px,
            stop_loss=plan.stop_loss,
            take_profit=plan.take_profit,
            breakeven_activated=False,
            entry_fee_usd=entry_fee,
            entry_order_type=plan.order_type,
            extreme_price=plan.extreme_price,
            spot_price_at_entry=plan.spot_price,
            vwap_at_entry=plan.vwap_price,
            peak_favorable_price=avg_px,
        )
        self._persist(sym)
        return True, f"PROD_{status}"

    async def submit_close(
        self,
        symbol: str,
        reason: str,
        depth: Optional[DepthSnapshot] = None,
        target_price: Optional[float] = None,
        now_ms: Optional[int] = None,
    ) -> Optional[ClosedTrade]:
        sym = symbol.upper()
        pos = self.positions.get(sym)
        if pos is None:
            return None

        close_side = "SELL" if pos.side == "LONG" else "BUY"
        use_ioc = reason == "TAKE_PROFIT_HUNTER" and target_price is not None
        res = await self.rest.place_order(
            symbol=sym,
            order_side=close_side,
            order_type="LIMIT_IOC" if use_ioc else "MARKET",
            qty=pos.qty,
            price=target_price if use_ioc else None,
            reduce_only=True,
        )
        if not res.success and use_ioc:
            res = await self.rest.place_order(
                symbol=sym, order_side=close_side, order_type="MARKET", qty=pos.qty, reduce_only=True
            )
        if not res.success:
            self.logger.error(f"[PROD] Close failed for {sym} ({reason}): {res.error_msg}")
            return None

        del self.positions[sym]
        ts_ms = int(now_ms) if now_ms is not None else int(time.time() * 1000)
        avg_exit = float(res.data.get("avgPrice") or 0.0) if isinstance(res.data, dict) else 0.0
        exit_px = avg_exit if avg_exit > 0.0 else self.last_prices.get(sym, pos.entry_price)
        gross = (exit_px - pos.entry_price) * pos.qty if pos.side == "LONG" else (pos.entry_price - exit_px) * pos.qty
        exit_fee = (exit_px * pos.qty) * self.passport.execution.taker_fee_rate
        net = gross - pos.entry_fee_usd - exit_fee
        self.balance_usd += net
        self._persist(sym)

        trade = ClosedTrade(
            symbol=sym,
            side=pos.side,
            qty=pos.qty,
            entry_price=pos.entry_price,
            exit_price=exit_px,
            entry_ts_ms=pos.entry_ts_ms,
            exit_ts_ms=ts_ms,
            margin_usd=pos.margin_usd,
            leverage=pos.leverage,
            stop_loss=pos.stop_loss,
            take_profit=pos.take_profit,
            gross_pnl_usd=gross,
            fees_usd=pos.entry_fee_usd + exit_fee,
            net_pnl_usd=net,
            roi_on_margin_ratio=net / max(1e-9, pos.margin_usd),
            exit_reason=reason,
            entry_order_type=pos.entry_order_type,
        )
        if self.analytics is not None:
            self.analytics.record_closed_trade(trade, self.get_equity_usd())
        return trade

    async def evaluate_maintenance(self, now_ms: int) -> Tuple[List[PendingOrder], List[ClosedTrade]]:
        expired: List[PendingOrder] = []
        for sym, order in list(self.pending_orders.items()):
            if now_ms >= order.expires_ts_ms:
                await self.rest.cancel_order(sym, order.order_id)
                expired.append(self.pending_orders.pop(sym))

        closed: List[ClosedTrade] = []
        for sym, pos in list(self.positions.items()):
            px = self.last_prices.get(sym)
            if px is None:
                continue
            reason, target_px = self.exit_engine.evaluate_exit(pos, px, self.last_depths.get(sym), now_ms)
            if reason is not None:
                trade = await self.submit_close(sym, reason, target_price=target_px, now_ms=now_ms)
                if trade is not None:
                    closed.append(trade)
        return expired, closed
