# ============================================================
# FILE: CORE/EXECUTION/paper_broker.py
# ROLE: Realistic Hedge-ready PAPER broker (L2 VWAP, strict Post-Only trade-through, isolated liquidation)
# ============================================================

from __future__ import annotations

import time
import uuid
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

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


class PaperExecutionBroker(ExecutionBroker):
    """
    Honest live-tick Hedge-mode paper broker:
    - keyed by (symbol, side), enforcing passport.sides.mode ('single'|'both'|'long_only'|'short_only');
    - LIMIT_IOC: conservative Numba VWAP fill over live L2 depth with volatility discount (taker fee);
    - POST_ONLY_LIMIT: fills ONLY on strict trade-through by live aggTrade (maker fee);
    - Isolated margin accounting + liquidation cap at -margin_usd per leg + atomic runtime persistence.
    """

    def __init__(
        self,
        slot_cfg: SlotConfig,
        passport: StrategyPassport,
        exit_engine: CascadeExitEngine,
        runtime_store: RuntimeStateStore,
        analytics: Optional[Any] = None,
        on_trade_event: Optional[Callable[[str], None]] = None,
    ):
        self.slot_cfg = slot_cfg
        self.passport = passport
        self.exit_engine = exit_engine
        self.runtime_store = runtime_store
        self.analytics = analytics
        self.on_trade_event = on_trade_event
        self.logger = UnifiedLogger(f"PaperBroker.{slot_cfg.slot_id}")

        self.start_balance_usd: float = slot_cfg.start_balance_usd
        self.balance_usd: float = slot_cfg.start_balance_usd
        self.positions: Dict[PositionKey, OpenPosition] = {}
        self.pending_orders: Dict[PositionKey, PendingOrder] = {}
        self.last_depths: Dict[str, DepthSnapshot] = {}
        self.last_prices: Dict[str, float] = {}

    def restore_and_sync(self, symbols: Sequence[str]) -> int:
        meta = self.runtime_store.load_slot_meta(self.slot_cfg.slot_id, self.start_balance_usd)
        self.balance_usd = float(meta["realized_balance_usd"])
        self.positions = self.runtime_store.load_slot_positions(self.slot_cfg.slot_id, symbols)
        self.runtime_store.save_slot_meta(self.slot_cfg.slot_id, self.start_balance_usd, self.balance_usd)
        self.logger.info(
            f"[PAPER] Restored slot={self.slot_cfg.slot_id}: balance=${self.balance_usd:.2f}, open_legs={len(self.positions)}"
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

    def _locked_margin_usd(self) -> float:
        pos_m = sum(p.margin_usd for p in self.positions.values())
        ord_m = sum(o.margin_usd for o in self.pending_orders.values())
        return pos_m + ord_m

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
        sym = trade.symbol.upper()
        self.last_prices[sym] = trade.price
        filled: List[OpenPosition] = []

        for side in ("LONG", "SHORT"):
            key: PositionKey = (sym, side)  # type: ignore[assignment]
            order = self.pending_orders.get(key)
            if order is None or trade.event_time_ms > order.expires_ts_ms:
                continue
            is_crossed = (
                (order.side == "LONG" and trade.price < order.limit_price)
                or (order.side == "SHORT" and trade.price > order.limit_price)
            )
            if not is_crossed:
                continue
            del self.pending_orders[key]
            pos = self._activate_position(
                symbol=sym,
                side=order.side,
                order_type=order.order_type,
                qty=order.qty,
                fill_price=order.limit_price,
                fill_ts_ms=trade.event_time_ms,
                margin_usd=order.margin_usd,
                leverage=order.leverage,
                stop_loss=order.stop_loss,
                take_profit=order.take_profit,
                fee_rate=self.passport.execution.maker_fee_rate,
                extreme_price=order.extreme_price,
                spot_price=order.spot_price,
                vwap_price=order.vwap_price,
            )
            filled.append(pos)
        return filled

    async def submit_entry(self, plan: OrderPlan, depth: Optional[DepthSnapshot]) -> Tuple[bool, str]:
        sym = plan.symbol.upper()
        if plan.side in self.get_blocked_sides(sym):
            return False, f"SIDE_BLOCKED:{self.passport.sides.mode}"
        if (len(self.positions) + len(self.pending_orders)) >= self.slot_cfg.max_open_positions:
            return False, "MAX_OPEN_POSITIONS"

        free_margin = self.balance_usd - self._locked_margin_usd()
        if free_margin < plan.margin_usd:
            return False, "INSUFFICIENT_MARGIN"

        key: PositionKey = (sym, plan.side)
        if plan.order_type == "POST_ONLY_LIMIT":
            if plan.limit_price is None or plan.limit_price <= 0.0:
                return False, "INVALID_LIMIT_PRICE"
            self.pending_orders[key] = PendingOrder(
                order_id=f"paper_{uuid.uuid4().hex[:10]}",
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
            self.logger.info(
                f"[PAPER PENDING] {sym} {plan.side} POST_ONLY qty={plan.qty:.6g} "
                f"limit={plan.limit_price:.6g} ttl={plan.entry_ttl_ms}ms"
            )
            return True, "PENDING_POST_ONLY"

        book = depth if depth is not None else self.last_depths.get(sym)
        exe = self.passport.execution
        is_buy = plan.side == "LONG"
        if book is not None and (book.asks if is_buy else book.bids) and plan.limit_price is not None:
            fill_px, filled_qty = OrderbookMath.simulate_limit_ioc_fill(
                book.asks if is_buy else book.bids,
                target_qty=plan.qty,
                limit_price=plan.limit_price,
                is_buy=is_buy,
                volatility_discount=exe.volatility_discount_ratio,
            )
            if fill_px is None or filled_qty <= 0.0:
                self.logger.info(f"[PAPER ZERO_FILL] {sym} {plan.side} LIMIT_IOC limit={plan.limit_price:.6g}")
                return False, "ZERO_FILL"
        else:
            slip = exe.entry_slip_ratio
            fill_px = plan.entry_ref_price * (1.0 + slip) if is_buy else plan.entry_ref_price * (1.0 - slip)
            filled_qty = plan.qty

        self._activate_position(
            symbol=sym,
            side=plan.side,
            order_type=plan.order_type,
            qty=filled_qty,
            fill_price=fill_px,
            fill_ts_ms=plan.signal_ts_ms,
            margin_usd=plan.margin_usd,
            leverage=plan.leverage,
            stop_loss=plan.stop_loss,
            take_profit=plan.take_profit,
            fee_rate=exe.taker_fee_rate,
            extreme_price=plan.extreme_price,
            spot_price=plan.spot_price,
            vwap_price=plan.vwap_price,
        )
        return True, "FILLED_IOC"

    def _activate_position(
        self,
        *,
        symbol: str,
        side: SideType,
        order_type: Any,
        qty: float,
        fill_price: float,
        fill_ts_ms: int,
        margin_usd: float,
        leverage: int,
        stop_loss: float,
        take_profit: float,
        fee_rate: float,
        extreme_price: float,
        spot_price: float,
        vwap_price: float,
    ) -> OpenPosition:
        entry_fee = (qty * fill_price) * fee_rate
        self.balance_usd -= entry_fee

        liq_price = CascadeExitEngine.calc_isolated_liquidation_price(
            entry_price=fill_price,
            side=side,
            leverage=leverage,
            maintenance_margin_ratio=self.passport.execution.maintenance_margin_ratio,
        )
        pos = OpenPosition(
            symbol=symbol,
            side=side,
            qty=qty,
            entry_price=fill_price,
            entry_ts_ms=fill_ts_ms,
            margin_usd=margin_usd,
            leverage=leverage,
            liquidation_price=liq_price,
            stop_loss=stop_loss,
            take_profit=take_profit,
            breakeven_activated=False,
            entry_fee_usd=entry_fee,
            entry_order_type=order_type,
            extreme_price=extreme_price,
            spot_price_at_entry=spot_price,
            vwap_at_entry=vwap_price,
            peak_favorable_price=fill_price,
        )
        self.positions[(symbol, side)] = pos
        self.last_prices[symbol] = fill_price
        self._persist(symbol)

        if self.analytics is not None:
            self.analytics.update_open_positions(self.positions, self.last_prices, self.get_equity_usd())
            self.analytics.flush()
        if self.on_trade_event is not None:
            self.on_trade_event(
                f"📥 <b>[PAPER] OPEN {symbol} {side}</b> (<code>{order_type}</code>)\n"
                f"Fill: <code>{fill_price:.6g}</code> | Qty: <code>{qty:.6g}</code> | "
                f"Margin: <code>${margin_usd:.2f}</code> ({leverage}x)\n"
                f"TP: <code>{take_profit:.6g}</code> | SL: <code>{stop_loss:.6g}</code> | "
                f"Liq: <code>{liq_price:.6g}</code>"
            )
        self.logger.info(
            f"[PAPER OPEN] {symbol} {side} {order_type} qty={qty:.6g} fill={fill_price:.6g} "
            f"TP={take_profit:.6g} SL={stop_loss:.6g} Liq={liq_price:.6g}"
        )
        return pos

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
        pos = self.positions.pop((sym, side), None)
        if pos is None:
            return None

        ts_ms = int(now_ms) if now_ms is not None else int(time.time() * 1000)
        exe = self.passport.execution
        ext = self.passport.exit
        is_long = pos.side == "LONG"

        if reason == "ISOLATED_LIQUIDATION":
            exit_px = pos.liquidation_price
            exit_fee = (exit_px * pos.qty) * exe.taker_fee_rate
            net_pnl = -pos.margin_usd
            gross_pnl = net_pnl + pos.entry_fee_usd + exit_fee
            self.balance_usd += (pos.entry_fee_usd - pos.margin_usd)
        else:
            book = depth if depth is not None else self.last_depths.get(sym)
            if reason == "TAKE_PROFIT_HUNTER" and target_price is not None and target_price > 0.0:
                exit_px = target_price
            elif book is not None and (book.bids if is_long else book.asks):
                vwap_px = OrderbookMath.calculate_vwap_by_qty(
                    book.bids if is_long else book.asks,
                    target_qty=pos.qty,
                    volatility_discount=exe.volatility_discount_ratio,
                )
                if vwap_px is not None:
                    exit_px = vwap_px
                else:
                    ref = self.last_prices.get(sym, pos.entry_price)
                    exit_px = ref * (1.0 - ext.exit_slip_ratio) if is_long else ref * (1.0 + ext.exit_slip_ratio)
            else:
                ref = target_price if (target_price is not None and target_price > 0.0) else self.last_prices.get(sym, pos.entry_price)
                exit_px = ref * (1.0 - ext.exit_slip_ratio) if is_long else ref * (1.0 + ext.exit_slip_ratio)

            gross_pnl = (exit_px - pos.entry_price) * pos.qty if is_long else (pos.entry_price - exit_px) * pos.qty
            exit_fee = (exit_px * pos.qty) * exe.taker_fee_rate
            net_pnl = gross_pnl - pos.entry_fee_usd - exit_fee
            if net_pnl < -pos.margin_usd:
                net_pnl = -pos.margin_usd
                self.balance_usd += (pos.entry_fee_usd - pos.margin_usd)
            else:
                self.balance_usd += gross_pnl - exit_fee

        total_fees = pos.entry_fee_usd + exit_fee
        roi_on_margin = net_pnl / max(1e-9, pos.margin_usd)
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
            gross_pnl_usd=gross_pnl,
            fees_usd=total_fees,
            net_pnl_usd=net_pnl,
            roi_on_margin_ratio=roi_on_margin,
            exit_reason=reason,
            entry_order_type=pos.entry_order_type,
        )
        if self.analytics is not None:
            self.analytics.record_closed_trade(trade, self.get_equity_usd())
        if self.on_trade_event is not None:
            self.on_trade_event(
                f"📤 <b>[PAPER] CLOSE {sym} {pos.side}</b> (<code>{reason}</code>)\n"
                f"In: <code>{pos.entry_price:.6g}</code> → Out: <code>{exit_px:.6g}</code>\n"
                f"Net PnL: <b>${net_pnl:+.2f}</b> ({roi_on_margin * 100.0:+.1f}% margin) | "
                f"Equity: <code>${self.get_equity_usd():,.2f}</code>"
            )
        self.logger.info(
            f"[PAPER CLOSE] {sym} {pos.side} reason={reason} exit={exit_px:.6g} "
            f"net=${net_pnl:+.2f} eq=${self.get_equity_usd():.2f}"
        )
        return trade

    async def cancel_pending_orders_for_symbol(self, symbol: str) -> int:
        sym = symbol.upper()
        canceled = 0
        for side in ("LONG", "SHORT"):
            if self.pending_orders.pop((sym, side), None) is not None:  # type: ignore[arg-type]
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
                expired.append(self.pending_orders.pop(key))
                self.logger.info(f"[PAPER EXPIRED] {order.symbol} {order.side} POST_ONLY limit={order.limit_price:.6g}")

        closed: List[ClosedTrade] = []
        for (sym, side), pos in list(self.positions.items()):
            px = self.last_prices.get(sym)
            if px is None:
                continue
            depth = self.last_depths.get(sym)
            prev_be = pos.breakeven_activated
            reason, target_px = self.exit_engine.evaluate_exit(pos, px, depth, now_ms)
            if pos.breakeven_activated and not prev_be:
                self._persist(sym)
                self.logger.info(f"[PAPER BE] {sym} {side} SL moved to breakeven {pos.stop_loss:.6g}")
            if reason is not None:
                trade = await self.submit_close(sym, side, reason, depth=depth, target_price=target_px, now_ms=now_ms)
                if trade is not None:
                    closed.append(trade)
        return expired, closed
