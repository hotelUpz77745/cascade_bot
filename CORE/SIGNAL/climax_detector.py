# ============================================================
# FILE: CORE/SIGNAL/climax_detector.py
# ROLE: 2-phase liquidation cascade climax detector with Hedge-keyed (symbol, side) state and 4 side modes
# ============================================================

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Optional, Set, Tuple

from CORE.config_models import StrategyPassport
from CORE.MATH.orderbook_math import OrderbookMath
from CORE.models import CascadeSignal, PositionKey, SideType
from CORE.SIGNAL.market_state import SymbolMarketState


@dataclass
class ArmingContext:
    """Intermediate state while a (symbol, side) cascade is armed and awaiting climax exhaustion."""

    side: SideType
    armed_ts_ms: int
    expires_ts_ms: int
    extreme_price: float
    peak_aggression_usd_per_sec: float
    arm_basis_ratio: float
    arm_burst_usd: float
    arm_volume_surge_mult: float
    arm_liq_usd: float


class CascadeClimaxDetector:
    """
    2-phase liquidation cascade mean-reversion detector (Track #1 / Variant A) with Hedge support:
    - supports 4 side modes from passport.sides.mode: 'single' | 'both' | 'long_only' | 'short_only';
    - Phase 1 (ARMING): aggTrade surge + Perp/Spot basis divergence + 3m VWAP dev + Spot anti-rug + !forceOrder;
    - Phase 2 (EXHAUSTION): deceleration + micro-rebound off extreme + L2 OBI absorption confirmation.
    """

    def __init__(self, passport: StrategyPassport):
        self.passport = passport
        self._armed: Dict[PositionKey, ArmingContext] = {}
        self._cooldown_until_ms: Dict[PositionKey, int] = {}

    def set_cooldown(self, symbol: str, side: SideType, now_ms: int) -> None:
        key: PositionKey = (symbol.upper().strip(), side)
        self._armed.pop(key, None)
        self._cooldown_until_ms[key] = int(now_ms) + self.passport.windows_ms.symbol_cooldown_ms

    def set_symbol_cooldown(self, symbol: str, now_ms: int) -> None:
        sym = symbol.upper().strip()
        for side in ("LONG", "SHORT"):
            self.set_cooldown(sym, side, now_ms)  # type: ignore[arg-type]

    def clear_armed(self, symbol: str, side: Optional[SideType] = None) -> None:
        sym = symbol.upper().strip()
        if side is not None:
            self._armed.pop((sym, side), None)
        else:
            self._armed.pop((sym, "LONG"), None)
            self._armed.pop((sym, "SHORT"), None)

    def get_armed_context(self, symbol: str, side: Optional[SideType] = None) -> Optional[ArmingContext]:
        sym = symbol.upper().strip()
        if side is not None:
            return self._armed.get((sym, side))
        return self._armed.get((sym, "LONG")) or self._armed.get((sym, "SHORT"))

    def _is_side_allowed(self, side: SideType, blocked_sides: Optional[Set[SideType]]) -> bool:
        if blocked_sides and side in blocked_sides:
            return False
        return self.passport.sides.allows_long if side == "LONG" else self.passport.sides.allows_short

    def evaluate(
        self,
        state: SymbolMarketState,
        now_ms: int,
        *,
        blocked_sides: Optional[Set[SideType]] = None,
        spot_stream_age_ms: Optional[int] = None,
    ) -> Tuple[Optional[CascadeSignal], str]:
        sym = state.symbol
        if state.depth is None or state.spot_tick is None:
            return None, "NO_BOOK_OR_SPOT"

        oracle_age = state.get_oracle_age_ms(now_ms, spot_stream_age_ms=spot_stream_age_ms)
        if oracle_age is None or oracle_age > self.passport.windows_ms.max_oracle_desync_ms:
            self.clear_armed(sym)
            return None, "ORACLE_DESYNC"

        if not state.is_warmed_up(now_ms):
            return None, "NOT_WARMED_UP"

        # 1. Evaluate any armed side(s) first
        last_reason: Optional[str] = None
        for side in ("LONG", "SHORT"):
            key: PositionKey = (sym, side)  # type: ignore[assignment]
            ctx = self._armed.get(key)
            if ctx is None:
                continue
            if not self._is_side_allowed(side, blocked_sides):  # type: ignore[arg-type]
                self._armed.pop(key, None)
                continue
            sig, reason = self._evaluate_exhaustion(state, ctx, now_ms)
            if sig is not None:
                return sig, reason
            last_reason = reason

        # 2. Evaluate fresh arming for an eligible non-armed side
        sig_arm, arm_reason = self._evaluate_arming(state, now_ms, blocked_sides=blocked_sides)
        if arm_reason.startswith("ARMED_") or last_reason is None:
            return sig_arm, arm_reason
        return None, last_reason

    def _evaluate_arming(
        self,
        state: SymbolMarketState,
        now_ms: int,
        *,
        blocked_sides: Optional[Set[SideType]] = None,
    ) -> Tuple[Optional[CascadeSignal], str]:
        arm = self.passport.arming
        perp_mid = state.get_perp_mid()
        spot_mid = state.get_spot_mid()
        vwap = state.get_rolling_vwap(now_ms)
        basis = state.get_basis_ratio()
        spread = OrderbookMath.calc_spread_ratio(state.depth.bids, state.depth.asks) if state.depth else None

        if perp_mid is None or spot_mid is None or vwap is None or basis is None or spread is None:
            return None, "INCOMPLETE_METRICS"

        if spread > arm.max_entry_spread_ratio:
            return None, "SPREAD_TOO_WIDE"
        if arm.min_vacuum_spread_ratio is not None and spread < arm.min_vacuum_spread_ratio:
            return None, "NO_VACUUM_SPREAD"

        spot_move = state.get_spot_move_ratio()
        if spot_move is not None and abs(spot_move) > arm.max_spot_move_ratio:
            return None, "SPOT_UNSTABLE_RUG_GUARD"

        candidate_side: Optional[SideType] = None
        if basis <= -arm.min_basis_divergence_ratio:
            candidate_side = "LONG"
        elif basis >= arm.min_basis_divergence_ratio:
            candidate_side = "SHORT"

        if candidate_side is None:
            return None, "BASIS_TOO_SMALL"

        if not self._is_side_allowed(candidate_side, blocked_sides):
            return None, f"SIDE_DISABLED_{candidate_side}"

        key: PositionKey = (state.symbol, candidate_side)
        if key in self._armed:
            return None, f"ALREADY_ARMED_{candidate_side}"

        cd_until = self._cooldown_until_ms.get(key)
        if cd_until is not None and now_ms < cd_until:
            return None, "COOLDOWN"

        vwap_dev = (perp_mid - vwap) / vwap
        if candidate_side == "LONG" and vwap_dev > -arm.min_vwap_deviation_ratio:
            return None, "VWAP_DEV_TOO_SMALL"
        if candidate_side == "SHORT" and vwap_dev < arm.min_vwap_deviation_ratio:
            return None, "VWAP_DEV_TOO_SMALL"

        burst_usd, surge_mult = state.get_burst_metrics(now_ms, candidate_side)
        if surge_mult is None or surge_mult < arm.min_volume_surge_mult or burst_usd < arm.min_burst_usd:
            return None, "SURGE_TOO_SMALL"

        liq_usd = state.get_liq_usd(now_ms, candidate_side)
        if arm.min_liq_usd is not None and liq_usd < arm.min_liq_usd:
            return None, "LIQ_TOO_SMALL"

        if state.depth is not None:
            check_side = state.depth.asks if candidate_side == "LONG" else state.depth.bids
            if OrderbookMath.find_first_qualified_level(check_side, arm.min_top_depth_usd) is None:
                return None, "THIN_TOP_DEPTH"

        peak_rate = max(
            burst_usd / max(0.001, self.passport.windows_ms.burst_window_ms / 1000.0),
            state.get_decel_usd_per_sec(now_ms, candidate_side),
        )
        extreme_px = state.last_trade_price if state.last_trade_price is not None else perp_mid
        self._armed[key] = ArmingContext(
            side=candidate_side,
            armed_ts_ms=now_ms,
            expires_ts_ms=now_ms + self.passport.windows_ms.arm_ttl_ms,
            extreme_price=extreme_px,
            peak_aggression_usd_per_sec=peak_rate,
            arm_basis_ratio=basis,
            arm_burst_usd=burst_usd,
            arm_volume_surge_mult=surge_mult,
            arm_liq_usd=liq_usd,
        )
        return None, f"ARMED_{candidate_side}"

    def _evaluate_exhaustion(
        self,
        state: SymbolMarketState,
        ctx: ArmingContext,
        now_ms: int,
    ) -> Tuple[Optional[CascadeSignal], str]:
        key: PositionKey = (state.symbol, ctx.side)
        if now_ms > ctx.expires_ts_ms:
            self._armed.pop(key, None)
            return None, "ARM_EXPIRED"

        exh = self.passport.exhaustion
        arm = self.passport.arming
        perp_mid = state.get_perp_mid()
        spot_mid = state.get_spot_mid()
        vwap = state.get_rolling_vwap(now_ms)
        basis = state.get_basis_ratio()
        spread = OrderbookMath.calc_spread_ratio(state.depth.bids, state.depth.asks) if state.depth else None

        if perp_mid is None or spot_mid is None or vwap is None or basis is None or spread is None:
            return None, "INCOMPLETE_METRICS"

        if spread > arm.max_entry_spread_ratio:
            return None, "SPREAD_TOO_WIDE"

        spot_move = state.get_spot_move_ratio()
        if spot_move is not None and abs(spot_move) > arm.max_spot_move_ratio:
            self._armed.pop(key, None)
            return None, "SPOT_UNSTABLE_RUG_GUARD"

        cur_px = state.last_trade_price if state.last_trade_price is not None else perp_mid
        if ctx.side == "LONG" and cur_px < ctx.extreme_price:
            ctx.extreme_price = cur_px
        elif ctx.side == "SHORT" and cur_px > ctx.extreme_price:
            ctx.extreme_price = cur_px

        cur_decel_rate = state.get_decel_usd_per_sec(now_ms, ctx.side)
        if cur_decel_rate > ctx.peak_aggression_usd_per_sec:
            ctx.peak_aggression_usd_per_sec = cur_decel_rate

        decel_ratio = cur_decel_rate / max(1e-9, ctx.peak_aggression_usd_per_sec)
        if decel_ratio > exh.max_deceleration_ratio:
            return None, "DECEL_WAIT"

        if ctx.side == "LONG":
            rebound_ratio = (cur_px - ctx.extreme_price) / ctx.extreme_price
        else:
            rebound_ratio = (ctx.extreme_price - cur_px) / ctx.extreme_price

        if rebound_ratio < exh.min_rebound_from_extreme_ratio:
            return None, "REBOUND_WAIT"
        if rebound_ratio > exh.max_rebound_from_extreme_ratio:
            self._armed.pop(key, None)
            return None, "REBOUND_MISSED"

        bid_obi = (
            OrderbookMath.calc_obi_ratio(state.depth.bids, state.depth.asks, exh.obi_depth_levels)
            if state.depth is not None
            else None
        )
        if bid_obi is None:
            return None, "ADVERSE_OBI"
        adverse_obi = (1.0 - bid_obi) if ctx.side == "LONG" else bid_obi
        if adverse_obi > exh.max_adverse_obi_ratio:
            return None, "ADVERSE_OBI"

        vwap_dev = (perp_mid - vwap) / vwap
        self._armed.pop(key, None)
        signal = CascadeSignal(
            symbol=state.symbol,
            side=ctx.side,
            signal_ts_ms=now_ms,
            entry_ref_price=perp_mid,
            extreme_price=ctx.extreme_price,
            spot_price=spot_mid,
            vwap_price=vwap,
            basis_ratio=basis,
            vwap_dev_ratio=vwap_dev,
            burst_usd=ctx.arm_burst_usd,
            volume_surge_mult=ctx.arm_volume_surge_mult,
            liq_usd=max(ctx.arm_liq_usd, state.get_liq_usd(now_ms, ctx.side)),
            obi_ratio=bid_obi,
            spread_ratio=spread,
        )
        return signal, "TRIGGERED"
