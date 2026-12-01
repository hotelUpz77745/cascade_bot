# ============================================================
# FILE: CORE/config_models.py
# ROLE: Strict typed dataclasses for strategy passports and active slot configs
# ============================================================

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional


@dataclass(frozen=True)
class SidesConfig:
    mode: str  # "both" | "single" | "long_only" | "short_only"

    @property
    def allows_long(self) -> bool:
        return self.mode in ("both", "single", "long_only")

    @property
    def allows_short(self) -> bool:
        return self.mode in ("both", "single", "short_only")

    @property
    def allows_simultaneous_hedge(self) -> bool:
        return self.mode == "both"


@dataclass(frozen=True)
class WindowsMsConfig:
    baseline_window_ms: int
    min_baseline_warmup_ms: int
    burst_window_ms: int
    decel_window_ms: int
    liq_window_ms: int
    spot_stability_window_ms: int
    arm_ttl_ms: int
    max_oracle_desync_ms: int
    symbol_cooldown_ms: int


@dataclass(frozen=True)
class ArmingConfig:
    min_volume_surge_mult: float
    min_burst_usd: float
    min_liq_usd: Optional[float]
    min_basis_divergence_ratio: float
    max_spot_move_ratio: float
    min_vwap_deviation_ratio: float
    min_vacuum_spread_ratio: Optional[float]
    max_entry_spread_ratio: float
    min_top_depth_usd: float


@dataclass(frozen=True)
class ExhaustionConfig:
    max_deceleration_ratio: float
    min_rebound_from_extreme_ratio: float
    max_rebound_from_extreme_ratio: float
    obi_depth_levels: int
    max_adverse_obi_ratio: float


@dataclass(frozen=True)
class ExecutionConfig:
    entry_order_type: str
    post_only_offset_ratio: float
    entry_ttl_ms: int
    entry_slip_ratio: float
    volatility_discount_ratio: float
    maker_fee_rate: float
    taker_fee_rate: float


@dataclass(frozen=True)
class ExitConfig:
    tp_anchor_mode: str
    tp_capture_ratio: float
    min_tp_ratio: float
    max_tp_ratio: float
    sl_buffer_beyond_extreme_ratio: float
    min_sl_ratio: float
    max_sl_ratio: float
    breakeven_activation_ratio: float
    breakeven_profit_ratio: float
    max_hold_ms: int
    orderbook_hunter_enabled: bool
    hunter_min_target_vol_usd: float
    exit_slip_ratio: float


@dataclass(frozen=True)
class StrategyPassport:
    strategy_id: str
    description: str
    sides: SidesConfig
    windows_ms: WindowsMsConfig
    arming: ArmingConfig
    exhaustion: ExhaustionConfig
    execution: ExecutionConfig
    exit: ExitConfig

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "StrategyPassport":
        """Strictly parses strategy passport using direct ['key'] access (Protocol Rule 2)."""
        sides_r = raw["sides"]
        win_r = raw["windows_ms"]
        arm_r = raw["arming"]
        exh_r = raw["exhaustion"]
        exe_r = raw["execution"]
        ext_r = raw["exit"]

        passport = cls(
            strategy_id=str(raw["strategy_id"]),
            description=str(raw["description"]),
            sides=SidesConfig(
                mode=str(sides_r["mode"]).lower().strip(),
            ),
            windows_ms=WindowsMsConfig(
                baseline_window_ms=int(win_r["baseline_window_ms"]),
                min_baseline_warmup_ms=int(win_r["min_baseline_warmup_ms"]),
                burst_window_ms=int(win_r["burst_window_ms"]),
                decel_window_ms=int(win_r["decel_window_ms"]),
                liq_window_ms=int(win_r["liq_window_ms"]),
                spot_stability_window_ms=int(win_r["spot_stability_window_ms"]),
                arm_ttl_ms=int(win_r["arm_ttl_ms"]),
                max_oracle_desync_ms=int(win_r["max_oracle_desync_ms"]),
                symbol_cooldown_ms=int(win_r["symbol_cooldown_ms"]),
            ),
            arming=ArmingConfig(
                min_volume_surge_mult=float(arm_r["min_volume_surge_mult"]),
                min_burst_usd=float(arm_r["min_burst_usd"]),
                min_liq_usd=float(arm_r["min_liq_usd"]) if arm_r["min_liq_usd"] is not None else None,
                min_basis_divergence_ratio=float(arm_r["min_basis_divergence_ratio"]),
                max_spot_move_ratio=float(arm_r["max_spot_move_ratio"]),
                min_vwap_deviation_ratio=float(arm_r["min_vwap_deviation_ratio"]),
                min_vacuum_spread_ratio=(
                    float(arm_r["min_vacuum_spread_ratio"])
                    if arm_r["min_vacuum_spread_ratio"] is not None
                    else None
                ),
                max_entry_spread_ratio=float(arm_r["max_entry_spread_ratio"]),
                min_top_depth_usd=float(arm_r["min_top_depth_usd"]),
            ),
            exhaustion=ExhaustionConfig(
                max_deceleration_ratio=float(exh_r["max_deceleration_ratio"]),
                min_rebound_from_extreme_ratio=float(exh_r["min_rebound_from_extreme_ratio"]),
                max_rebound_from_extreme_ratio=float(exh_r["max_rebound_from_extreme_ratio"]),
                obi_depth_levels=int(exh_r["obi_depth_levels"]),
                max_adverse_obi_ratio=float(exh_r["max_adverse_obi_ratio"]),
            ),
            execution=ExecutionConfig(
                entry_order_type=str(exe_r["entry_order_type"]).upper().strip(),
                post_only_offset_ratio=float(exe_r["post_only_offset_ratio"]),
                entry_ttl_ms=int(exe_r["entry_ttl_ms"]),
                entry_slip_ratio=float(exe_r["entry_slip_ratio"]),
                volatility_discount_ratio=float(exe_r["volatility_discount_ratio"]),
                maker_fee_rate=float(exe_r["maker_fee_rate"]),
                taker_fee_rate=float(exe_r["taker_fee_rate"]),
            ),
            exit=ExitConfig(
                tp_anchor_mode=str(ext_r["tp_anchor_mode"]).upper().strip(),
                tp_capture_ratio=float(ext_r["tp_capture_ratio"]),
                min_tp_ratio=float(ext_r["min_tp_ratio"]),
                max_tp_ratio=float(ext_r["max_tp_ratio"]),
                sl_buffer_beyond_extreme_ratio=float(ext_r["sl_buffer_beyond_extreme_ratio"]),
                min_sl_ratio=float(ext_r["min_sl_ratio"]),
                max_sl_ratio=float(ext_r["max_sl_ratio"]),
                breakeven_activation_ratio=float(ext_r["breakeven_activation_ratio"]),
                breakeven_profit_ratio=float(ext_r["breakeven_profit_ratio"]),
                max_hold_ms=int(ext_r["max_hold_ms"]),
                orderbook_hunter_enabled=bool(ext_r["orderbook_hunter_enabled"]),
                hunter_min_target_vol_usd=float(ext_r["hunter_min_target_vol_usd"]),
                exit_slip_ratio=float(ext_r["exit_slip_ratio"]),
            ),
        )
        passport.validate()
        return passport

    @classmethod
    def from_file(cls, path: Path) -> "StrategyPassport":
        if not path.exists():
            raise FileNotFoundError(f"Strategy passport not found: {path}")
        return cls.from_dict(json.loads(path.read_text(encoding="utf-8")))

    def validate(self) -> None:
        if self.sides.mode not in ("both", "single", "long_only", "short_only"):
            raise ValueError(f"Unsupported sides.mode: {self.sides.mode}")
        if self.execution.entry_order_type not in ("POST_ONLY_LIMIT", "LIMIT_IOC"):
            raise ValueError(f"Unsupported entry_order_type: {self.execution.entry_order_type}")
        if self.exit.tp_anchor_mode not in ("MIN_SPOT_VWAP", "VWAP", "SPOT"):
            raise ValueError(f"Unsupported tp_anchor_mode: {self.exit.tp_anchor_mode}")
        if self.exit.min_tp_ratio > self.exit.max_tp_ratio:
            raise ValueError("exit.min_tp_ratio must be <= exit.max_tp_ratio")
        if self.exit.min_sl_ratio > self.exit.max_sl_ratio:
            raise ValueError("exit.min_sl_ratio must be <= exit.max_sl_ratio")
        if self.exhaustion.min_rebound_from_extreme_ratio >= self.exhaustion.max_rebound_from_extreme_ratio:
            raise ValueError("exhaustion.min_rebound_from_extreme_ratio must be < max_rebound_from_extreme_ratio")
        if not (0.0 < self.execution.volatility_discount_ratio <= 1.0):
            raise ValueError("execution.volatility_discount_ratio must be in (0, 1]")


@dataclass(frozen=True)
class SlotConfig:
    slot_id: str
    enabled: bool
    passport_filename: str
    start_balance_usd: float
    max_open_positions: int
    order_size_usd: float
    min_order_notional_usd: float
    symbols_source: str  # "volume_filter" | "top100" | "explicit"
    explicit_symbols: List[str]

    @classmethod
    def from_dict(cls, slot_id: str, raw: Dict[str, Any]) -> "SlotConfig":
        raw_syms = raw["symbols"]
        if isinstance(raw_syms, str):
            source = raw_syms.lower().strip()
            if source not in ("volume_filter", "top100"):
                raise ValueError(
                    f"Slot '{slot_id}': symbols string must be 'volume_filter' or 'top100', got '{raw_syms}'"
                )
            explicit: List[str] = []
        elif isinstance(raw_syms, list):
            explicit = [str(s).upper().strip() for s in raw_syms if isinstance(s, str) and s.strip()]
            if not explicit:
                raise ValueError(
                    f"Slot '{slot_id}': empty symbols list [] is forbidden; specify 'volume_filter', 'top100', or non-empty ticker list"
                )
            source = "explicit"
        else:
            raise ValueError(f"Slot '{slot_id}': symbols must be a string ('volume_filter'|'top100') or non-empty list")

        cfg = cls(
            slot_id=str(slot_id),
            enabled=bool(raw["enabled"]),
            passport_filename=str(raw["passport"]),
            start_balance_usd=float(raw["start_balance_usd"]),
            max_open_positions=int(raw["max_open_positions"]),
            order_size_usd=float(raw["order_size_usd"]),
            min_order_notional_usd=float(raw["min_order_notional_usd"]),
            symbols_source=source,
            explicit_symbols=explicit,
        )
        if cfg.order_size_usd <= 0.0:
            raise ValueError(f"Slot '{slot_id}': order_size_usd must be > 0")
        if cfg.max_open_positions < 1:
            raise ValueError(f"Slot '{slot_id}': max_open_positions must be >= 1")
        return cfg
