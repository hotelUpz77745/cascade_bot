# ============================================================
# FILE: CORE/EXECUTION/exit_engine.py
# ROLE: Entry plan sizing, isolated liquidation math, TP/SL/BE, and OrderbookHunter exit engine
# ============================================================

from __future__ import annotations

from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from typing import Optional, Tuple

from CORE.config_models import SlotConfig, StrategyPassport
from CORE.MATH.orderbook_math import OrderbookHunter
from CORE.models import CascadeSignal, DepthSnapshot, OpenPosition, OrderPlan, SymbolSpec


class CascadeExitEngine:
    """
    Pure stateless planning & exit evaluation engine (100% unit-testable, zero I/O):
    - computes isolated-margin OrderPlan anchored to Spot/VWAP TP and cascade extreme SL;
    - calculates isolated liquidation price;
    - manages breakeven stop promotion, OrderbookHunter liquidity TP, and max_hold TTL.
    """

    def __init__(self, passport: StrategyPassport, qty_zero_epsilon: float):
        self.passport = passport
        self.qty_zero_epsilon = float(qty_zero_epsilon)

    @staticmethod
    def _quantize_price(price: float, spec: Optional[SymbolSpec], *, is_buy: bool) -> float:
        if spec is None or spec.tick_size <= 0.0:
            return price
        d_px = Decimal(str(price))
        d_tick = Decimal(str(spec.tick_size))
        mode = ROUND_CEILING if is_buy else ROUND_FLOOR
        return float((d_px / d_tick).to_integral_value(rounding=mode) * d_tick)

    def _quantize_qty(self, qty: float, spec: Optional[SymbolSpec]) -> float:
        if qty <= 0.0:
            return 0.0
        if spec is None or spec.step_size <= 0.0:
            return qty
        d_qty = Decimal(str(qty + self.qty_zero_epsilon))
        d_step = Decimal(str(spec.step_size))
        q = float((d_qty / d_step).to_integral_value(rounding=ROUND_FLOOR) * d_step)
        return q if q >= spec.min_qty else 0.0

    @staticmethod
    def calc_isolated_liquidation_price(
        entry_price: float,
        side: str,
        leverage: int,
        maintenance_margin_ratio: float,
    ) -> float:
        """Approximate isolated-margin liquidation price on Binance USD-M Futures."""
        margin_buffer = max(0.001, (1.0 / max(1, int(leverage))) - float(maintenance_margin_ratio))
        if side.upper() == "LONG":
            return max(0.0, entry_price * (1.0 - margin_buffer))
        return entry_price * (1.0 + margin_buffer)

    def _compute_tp_price(self, signal: CascadeSignal, ref_entry: float) -> float:
        ext = self.passport.exit
        mode = ext.tp_anchor_mode
        if mode == "VWAP":
            anchor = signal.vwap_price
        elif mode == "SPOT":
            anchor = signal.spot_price
        else:
            if signal.side == "LONG":
                anchor = min(signal.spot_price, signal.vwap_price)
            else:
                anchor = max(signal.spot_price, signal.vwap_price)

        if signal.side == "LONG":
            raw_dist_ratio = max(0.0, (anchor - ref_entry) / ref_entry) * ext.tp_capture_ratio
            clamped = min(ext.max_tp_ratio, max(ext.min_tp_ratio, raw_dist_ratio))
            return ref_entry * (1.0 + clamped)

        raw_dist_ratio = max(0.0, (ref_entry - anchor) / ref_entry) * ext.tp_capture_ratio
        clamped = min(ext.max_tp_ratio, max(ext.min_tp_ratio, raw_dist_ratio))
        return ref_entry * (1.0 - clamped)

    def _compute_sl_price(self, signal: CascadeSignal, ref_entry: float) -> float:
        ext = self.passport.exit
        if signal.side == "LONG":
            raw_sl = signal.extreme_price * (1.0 - ext.sl_buffer_beyond_extreme_ratio)
            raw_dist = max(0.0, (ref_entry - raw_sl) / ref_entry)
            clamped = min(ext.max_sl_ratio, max(ext.min_sl_ratio, raw_dist))
            return ref_entry * (1.0 - clamped)

        raw_sl = signal.extreme_price * (1.0 + ext.sl_buffer_beyond_extreme_ratio)
        raw_dist = max(0.0, (raw_sl - ref_entry) / ref_entry)
        clamped = min(ext.max_sl_ratio, max(ext.min_sl_ratio, raw_dist))
        return ref_entry * (1.0 + clamped)

    def build_entry_plan(
        self,
        signal: CascadeSignal,
        depth: Optional[DepthSnapshot],
        spec: Optional[SymbolSpec],
        slot_cfg: SlotConfig,
    ) -> Optional[OrderPlan]:
        exe = self.passport.execution
        is_long = signal.side == "LONG"

        if exe.entry_order_type == "POST_ONLY_LIMIT":
            if depth is not None and depth.bids and depth.asks:
                if is_long:
                    raw_limit = min(depth.bids[0][0], depth.asks[0][0] * (1.0 - exe.post_only_offset_ratio))
                else:
                    raw_limit = max(depth.asks[0][0], depth.bids[0][0] * (1.0 + exe.post_only_offset_ratio))
            else:
                raw_limit = (
                    signal.entry_ref_price * (1.0 - exe.post_only_offset_ratio)
                    if is_long
                    else signal.entry_ref_price * (1.0 + exe.post_only_offset_ratio)
                )
            limit_price = self._quantize_price(raw_limit, spec, is_buy=not is_long)
            ref_entry = limit_price
        else:
            base_px = (
                depth.asks[0][0] if (is_long and depth and depth.asks)
                else depth.bids[0][0] if ((not is_long) and depth and depth.bids)
                else signal.entry_ref_price
            )
            raw_limit = (
                base_px * (1.0 + exe.entry_slip_ratio)
                if is_long
                else base_px * (1.0 - exe.entry_slip_ratio)
            )
            limit_price = self._quantize_price(raw_limit, spec, is_buy=is_long)
            ref_entry = base_px

        if ref_entry <= 0.0:
            return None

        target_notional = slot_cfg.margin_per_trade_usd * slot_cfg.leverage
        raw_qty = target_notional / ref_entry
        qty = self._quantize_qty(raw_qty, spec)
        min_notional = max(slot_cfg.min_order_notional_usd, spec.min_notional_usd if spec is not None else 0.0)
        if qty <= 0.0 or (qty * ref_entry) < min_notional:
            return None

        tp_price = self._quantize_price(self._compute_tp_price(signal, ref_entry), spec, is_buy=not is_long)
        sl_price = self._quantize_price(self._compute_sl_price(signal, ref_entry), spec, is_buy=is_long)

        return OrderPlan(
            symbol=signal.symbol,
            side=signal.side,
            order_type=exe.entry_order_type,  # type: ignore[arg-type]
            qty=qty,
            limit_price=limit_price,
            entry_ref_price=ref_entry,
            margin_usd=slot_cfg.margin_per_trade_usd,
            leverage=slot_cfg.leverage,
            stop_loss=sl_price,
            take_profit=tp_price,
            signal_ts_ms=signal.signal_ts_ms,
            extreme_price=signal.extreme_price,
            spot_price=signal.spot_price,
            vwap_price=signal.vwap_price,
            entry_ttl_ms=exe.entry_ttl_ms,
            basis_ratio=signal.basis_ratio,
        )

    def evaluate_exit(
        self,
        pos: OpenPosition,
        last_price: float,
        depth: Optional[DepthSnapshot],
        now_ms: int,
    ) -> Tuple[Optional[str], Optional[float]]:
        """
        Evaluates open position triggers in strict priority:
        1. Isolated liquidation guard
        2. Stop-loss / Breakeven stop
        3. Take-profit (optionally refined via OrderbookHunter L2 liquidity pool)
        4. Max-hold TTL expiration
        Returns (exit_reason, optional_target_price) or (None, None).
        """
        if last_price <= 0.0:
            return None, None

        ext = self.passport.exit
        exe = self.passport.execution
        is_long = pos.side == "LONG"

        # 1. Update favorable extreme & promote stop-loss to breakeven if threshold met
        if is_long and last_price > pos.peak_favorable_price:
            pos.peak_favorable_price = last_price
        elif (not is_long) and last_price < pos.peak_favorable_price:
            pos.peak_favorable_price = last_price

        favorable_ratio = (
            (pos.peak_favorable_price - pos.entry_price) / pos.entry_price
            if is_long
            else (pos.entry_price - pos.peak_favorable_price) / pos.entry_price
        )
        if (not pos.breakeven_activated) and favorable_ratio >= ext.breakeven_activation_ratio:
            entry_fee_rate = exe.maker_fee_rate if pos.entry_order_type == "POST_ONLY_LIMIT" else exe.taker_fee_rate
            roundtrip_fee_rate = entry_fee_rate + exe.taker_fee_rate
            be_price = OrderbookHunter.calc_breakeven_price(
                entry_price=pos.entry_price,
                roundtrip_fee_rate=roundtrip_fee_rate,
                extra_profit_ratio=ext.breakeven_profit_ratio,
                side=pos.side,
            )
            if pos.stop_loss is None or (is_long and be_price > pos.stop_loss) or ((not is_long) and be_price < pos.stop_loss):
                pos.stop_loss = be_price
                pos.breakeven_activated = True

        # 2. Isolated Liquidation Check
        if (is_long and last_price <= pos.liquidation_price) or ((not is_long) and last_price >= pos.liquidation_price):
            return "ISOLATED_LIQUIDATION", pos.liquidation_price

        # 3. Stop-Loss / Breakeven Check
        if pos.stop_loss is not None:
            if (is_long and last_price <= pos.stop_loss) or ((not is_long) and last_price >= pos.stop_loss):
                reason = "BREAKEVEN_STOP" if pos.breakeven_activated else "STOP_LOSS"
                return reason, pos.stop_loss

        # 4. Take-Profit & OrderbookHunter
        if pos.take_profit is not None:
            if ext.orderbook_hunter_enabled and depth is not None:
                book_side = depth.bids if is_long else depth.asks
                hunter_px = OrderbookHunter.find_liquidity_target(
                    depth_levels=book_side,
                    virtual_tp=pos.take_profit,
                    side=pos.side,
                    min_vol_usd=ext.hunter_min_target_vol_usd,
                )
                if hunter_px is not None:
                    return "TAKE_PROFIT_HUNTER", hunter_px

            if (is_long and last_price >= pos.take_profit) or ((not is_long) and last_price <= pos.take_profit):
                return "TAKE_PROFIT", pos.take_profit

        # 5. Max-Hold TTL Exit
        if (now_ms - pos.entry_ts_ms) >= ext.max_hold_ms:
            return "TTL_CLOSE", last_price

        return None, None
