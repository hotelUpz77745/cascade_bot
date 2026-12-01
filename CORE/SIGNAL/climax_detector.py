# ============================================================
# FILE: CORE/SIGNAL/climax_detector.py
# ROLE: 2-phase liquidation cascade climax detector (Arming -> Exhaustion/Rebound/OBI)
# ============================================================

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Optional, Tuple

from CORE.config_models import StrategyPassport
from CORE.MATH.orderbook_math import OrderbookMath
from CORE.models import CascadeSignal, SideType
from CORE.SIGNAL.market_state import SymbolMarketState


@dataclass
class ArmingContext:
    """Intermediate state while a symbol's cascade is armed and awaiting climax exhaustion."""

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
    2-phase liquidation cascade mean-reversion detector (Track #1 / Variant A):
    - Phase 1 (ARMING): detects abnormal aggressive aggTrade surge + Perp/Spot basis divergence
      + 3m VWAP displacement + Spot anti-rug stability + optional !forceOrder confirmation.
    - Phase 2 (EXHAUSTION): waits for aggressive flow deceleration, micro-rebound off the
      cascade extreme, and non-hostile L2 OBI before emitting a CascadeSignal.
    """

    def __init__(self, passport: StrategyPassport):
        self.passport = passport
        self._armed: Dict[str, ArmingContext] = {}
        self._cooldown_until_ms: Dict[str, int] = {}

    def set_cooldown(self, symbol: str, now_ms: int) -> None:
        sym = symbol.upper().strip()
        self._armed.pop(sym, None)
        self._cooldown_until_ms[sym] = int(now_ms) + self.passport.windows_ms.symbol_cooldown_ms

    def clear_armed(self, symbol: str) -> None:
        self._armed.pop(symbol.upper().strip(), None)

    def get_armed_context(self, symbol: str) -> Optional[ArmingContext]:
        return self._armed.get(symbol.upper().strip())

    def evaluate(
        self,
        state: SymbolMarketState,
        now_ms: int,
    ) -> Tuple[Optional[CascadeSignal], str]:
        sym = state.symbol
        cd_until = self._cooldown_until_ms.get(sym)
        if cd_until is not None and now_ms < cd_until:
            return None, "COOLDOWN"

        if state.depth is None or state.spot_tick is None:
            return None, "NO_BOOK_OR_SPOT"

        oracle_age = state.get_oracle_age_ms(now_ms)
        if oracle_age is None or oracle_age > self.passport.windows_ms.max_oracle_desync_ms:
            self._armed.pop(sym, None)
            return None, "ORACLE_DESYNC"

        if not state.is_warmed_up(now_ms):
            return None, "NOT_WARMED_UP"

        if sym in self._armed:
            return self._evaluate_exhaustion(state, self._armed[sym], now_ms)

        return self._evaluate_arming(state, now_ms)

    def _evaluate_arming(
        self,
        state: SymbolMarketState,
        now_ms: int,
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
        if basis <= -arm.min_basis_divergence_ratio and self.passport.sides.allow_long:
            candidate_side = "LONG"
        elif basis >= arm.min_basis_divergence_ratio and self.passport.sides.allow_short:
            candidate_side = "SHORT"

        if candidate_side is None:
            return None, "BASIS_TOO_SMALL"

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
        self._armed[state.symbol] = ArmingContext(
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
        sym = state.symbol
        if now_ms > ctx.expires_ts_ms:
            self._armed.pop(sym, None)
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
            self._armed.pop(sym, None)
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
            self._armed.pop(sym, None)
            return None, "REBOUND_MISSED"

        adverse_obi = (
            OrderbookMath.calc_adverse_obi_ratio(
                state.depth.bids, state.depth.asks, ctx.side, exh.obi_depth_levels
            )
            if state.depth is not None
            else None
        )
        if adverse_obi is None or adverse_obi > exh.max_adverse_obi_ratio:
            return None, "ADVERSE_OBI"

        bid_obi = OrderbookMath.calc_obi_ratio(state.depth.bids, state.depth.asks, exh.obi_depth_levels)
        vwap_dev = (perp_mid - vwap) / vwap
        self._armed.pop(sym, None)
        signal = CascadeSignal(
            symbol=sym,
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
            obi_ratio=bid_obi if bid_obi is not None else 0.5,
            spread_ratio=spread,
        )
        return signal, "TRIGGERED"
