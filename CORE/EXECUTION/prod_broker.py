# ============================================================
# FILE: CORE/EXECUTION/prod_broker.py
# ROLE: Prod-ready Hedge-mode Binance Futures ExecutionBroker (ISOLATED + positionSide + dry_run)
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


class ProdExecutionBroker(ExecutionBroker):
    """
    Production Binance USD-M Futures Hedge broker implementing ExecutionBroker:
    - enforces account HEDGE mode (dualSidePosition=true) + per-symbol ISOLATED margin & leverage;
    - sends explicit positionSide='LONG'|'SHORT' on every entry & exit (never reduceOnly);
    - enforces passport.sides.mode ('single'|'both'|'long_only'|'short_only') and dry_run lock.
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
        self.positions: Dict[PositionKey, OpenPosition] = {}
        self.pending_orders: Dict[PositionKey, PendingOrder] = {}
        self.last_depths: Dict[str, DepthSnapshot] = {}
        self.last_prices: Dict[str, float] = {}
        self._hedge_mode_ready: bool = False
        self._isolated_ready: Set[str] = set()

    def restore_and_sync(self, symbols: Sequence[str]) -> int:
        meta = self.runtime_store.load_slot_meta(self.slot_cfg.slot_id, self.start_balance_usd)
        self.balance_usd = float(meta["realized_balance_usd"])
        self.positions = self.runtime_store.load_slot_positions(self.slot_cfg.slot_id, symbols)
        self.logger.info(
            f"[PROD HEDGE dry_run={self.rest.dry_run}] Restored slot={self.slot_cfg.slot_id}: open_legs={len(self.positions)}"
        )
        return len(self.positions)

    def _persist(self, symbol: str) -> None:
        sym = symbol.upper()
        self.runtime_store.save_symbol_sides(
            self.slot_cfg.slot_id,
            sym,
            self.positions.get((sym, "LONG")),
            self.positions.get((sym, "SHORT")),
        )
        self.runtime_store.save_slot_meta(self.slot_cfg.slot_id, self.start_balance_usd, self.balance_usd)

    def has_open_position(self, symbol: str, side: Optional[SideType] = None) -> bool:
        sym = symbol.upper()
        if side is not None:
            return (sym, side) in self.positions
        return ((sym, "LONG") in self.positions) or ((sym, "SHORT") in self.positions)

    def has_pending_order(self, symbol: str, side: Optional[SideType] = None) -> bool:
        sym = symbol.upper()
        if side is not None:
            return (sym, side) in self.pending_orders
        return ((sym, "LONG") in self.pending_orders) or ((sym, "SHORT") in self.pending_orders)

    def get_open_position(self, symbol: str, side: SideType) -> Optional[OpenPosition]:
        return self.positions.get((symbol.upper(), side))

    def get_all_open_positions(self) -> Dict[PositionKey, OpenPosition]:
        return dict(self.positions)

    def get_active_symbols(self) -> Set[str]:
        syms: Set[str] = {sym for sym, _ in self.positions.keys()}
        syms.update(sym for sym, _ in self.pending_orders.keys())
        return syms

    def get_blocked_sides(self, symbol: str) -> Set[SideType]:
        sym = symbol.upper()
        blocked: Set[SideType] = set()
        sides_cfg = self.passport.sides
        if not sides_cfg.allows_long:
            blocked.add("LONG")
        if not sides_cfg.allows_short:
            blocked.add("SHORT")

        has_long = ((sym, "LONG") in self.positions) or ((sym, "LONG") in self.pending_orders)
        has_short = ((sym, "SHORT") in self.positions) or ((sym, "SHORT") in self.pending_orders)
        if has_long:
            blocked.add("LONG")
        if has_short:
            blocked.add("SHORT")
        if (not sides_cfg.allows_simultaneous_hedge) and (has_long or has_short):
            blocked.add("LONG")
            blocked.add("SHORT")
        return blocked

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
        for (sym, _side), pos in self.positions.items():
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

    async def _ensure_hedge_and_isolated(self, symbol: str) -> bool:
        if not self._hedge_mode_ready:
            res_h = await self.rest.set_position_mode_hedge()
            if not res_h.success:
                self.logger.error(f"[PROD] Failed HEDGE position mode setup: {res_h.error_msg}")
                return False
            self._hedge_mode_ready = True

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
        if plan.side in self.get_blocked_sides(sym):
            return False, f"SIDE_BLOCKED:{self.passport.sides.mode}"
        if (len(self.positions) + len(self.pending_orders)) >= self.slot_cfg.max_open_positions:
            return False, "MAX_OPEN_POSITIONS"
        if not await self._ensure_hedge_and_isolated(sym):
            return False, "MARGIN_SETUP_FAILED"

        order_side = "BUY" if plan.side == "LONG" else "SELL"
        res = await self.rest.place_order(
            symbol=sym,
            order_side=order_side,
            position_side=plan.side,
            order_type=plan.order_type,
            qty=plan.qty,
            price=plan.limit_price,
        )
        if not res.success or not isinstance(res.data, dict):
            return False, f"REST_REJECTED:{res.error_msg}"

        status = str(res.data.get("status") or "").upper()
        exec_qty = float(res.data.get("executedQty") or 0.0)
        avg_px = float(res.data.get("avgPrice") or plan.limit_price or plan.entry_ref_price)
        key: PositionKey = (sym, plan.side)

        if status == "NEW" and exec_qty <= 0.0 and plan.limit_price is not None:
            self.pending_orders[key] = PendingOrder(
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
        self.positions[key] = OpenPosition(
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
        side: SideType,
        reason: str,
        depth: Optional[DepthSnapshot] = None,
        target_price: Optional[float] = None,
        now_ms: Optional[int] = None,
    ) -> Optional[ClosedTrade]:
        sym = symbol.upper()
        key: PositionKey = (sym, side)
        pos = self.positions.get(key)
        if pos is None:
            return None

        close_side = "SELL" if pos.side == "LONG" else "BUY"
        use_ioc = reason == "TAKE_PROFIT_HUNTER" and target_price is not None
        res = await self.rest.place_order(
            symbol=sym,
            order_side=close_side,
            position_side=pos.side,
            order_type="LIMIT_IOC" if use_ioc else "MARKET",
            qty=pos.qty,
            price=target_price if use_ioc else None,
        )
        if not res.success and use_ioc:
            res = await self.rest.place_order(
                symbol=sym,
                order_side=close_side,
                position_side=pos.side,
                order_type="MARKET",
                qty=pos.qty,
            )
        if not res.success:
            self.logger.error(f"[PROD] Close failed for {sym} {side} ({reason}): {res.error_msg}")
            return None

        del self.positions[key]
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

    async def cancel_pending_orders_for_symbol(self, symbol: str) -> int:
        sym = symbol.upper()
        canceled = 0
        for side in ("LONG", "SHORT"):
            order = self.pending_orders.pop((sym, side), None)  # type: ignore[arg-type]
            if order is not None:
                await self.rest.cancel_order(sym, order.order_id)
                canceled += 1
        return canceled

    async def close_all_sides(
        self,
        symbol: str,
        reason: str,
        now_ms: Optional[int] = None,
    ) -> List[ClosedTrade]:
        sym = symbol.upper()
        closed: List[ClosedTrade] = []
        for side in ("LONG", "SHORT"):
            if (sym, side) in self.positions:
                trade = await self.submit_close(sym, side, reason, now_ms=now_ms)  # type: ignore[arg-type]
                if trade is not None:
                    closed.append(trade)
        return closed

    async def evaluate_maintenance(self, now_ms: int) -> Tuple[List[PendingOrder], List[ClosedTrade]]:
        expired: List[PendingOrder] = []
        for key, order in list(self.pending_orders.items()):
            if now_ms >= order.expires_ts_ms:
                await self.rest.cancel_order(order.symbol, order.order_id)
                expired.append(self.pending_orders.pop(key))

        closed: List[ClosedTrade] = []
        for (sym, side), pos in list(self.positions.items()):
            px = self.last_prices.get(sym)
            if px is None:
                continue
            reason, target_px = self.exit_engine.evaluate_exit(pos, px, self.last_depths.get(sym), now_ms)
            if reason is not None:
                trade = await self.submit_close(sym, side, reason, target_price=target_px, now_ms=now_ms)
                if trade is not None:
                    closed.append(trade)
        return expired, closed
