# ============================================================
# FILE: ANALYTICS/calibration_radar.py
# ROLE: O(1) CalibrationRadar & silent-stream watchdog for live threshold tuning (TD-05)
# ============================================================

from __future__ import annotations

import time
from collections import Counter
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional


@dataclass(frozen=True)
class RadarSnapshot:
    """Immutable telemetry snapshot for one calibration radar observation window."""

    window_sec: float
    depth_ticks: int
    agg_ticks: int
    liq_ticks: int
    spot_ticks: int
    eval_count: int
    armed_count: int
    triggered_count: int
    max_abs_basis_ratio: float
    max_basis_signed_ratio: float
    max_basis_symbol: Optional[str]
    max_abs_vwap_dev_ratio: float
    max_vwap_dev_symbol: Optional[str]
    max_burst_usd: float
    max_burst_symbol: Optional[str]
    max_liq_usd: float
    max_liq_symbol: Optional[str]
    reason_counts: Dict[str, int]
    silent_streams: List[str]


class CalibrationRadar:
    """
    Lightweight O(1) live calibration telemetry & dead-stream detector (inspired by ProdSpread Radar):
    - counts incoming ticks across all 4 WS streams (immediately flags 0-tick silent sockets);
    - tracks peak basis divergence, 3m VWAP deviation, burst USD, and liquidation USD per window;
    - aggregates detector rejection reasons (BASIS_TOO_SMALL, LIQ_TOO_SMALL, SPOT_UNSTABLE_RUG_GUARD, etc.).
    """

    def __init__(self, now_fn: Callable[[], float] = time.monotonic):
        self._now_fn = now_fn
        self.last_completed_snapshot: Optional[RadarSnapshot] = None
        self._reset_counters()

    def _reset_counters(self) -> None:
        self._window_start_mono: float = self._now_fn()
        self._depth_ticks: int = 0
        self._agg_ticks: int = 0
        self._liq_ticks: int = 0
        self._spot_ticks: int = 0
        self._eval_count: int = 0
        self._armed_count: int = 0
        self._triggered_count: int = 0

        self._max_abs_basis_ratio: float = 0.0
        self._max_basis_signed_ratio: float = 0.0
        self._max_basis_symbol: Optional[str] = None

        self._max_abs_vwap_dev_ratio: float = 0.0
        self._max_vwap_dev_symbol: Optional[str] = None

        self._max_burst_usd: float = 0.0
        self._max_burst_symbol: Optional[str] = None

        self._max_liq_usd: float = 0.0
        self._max_liq_symbol: Optional[str] = None

        self._reasons: Counter[str] = Counter()

    def record_depth(self) -> None:
        self._depth_ticks += 1

    def record_spot(self) -> None:
        self._spot_ticks += 1

    def record_agg_tick(self) -> None:
        self._agg_ticks += 1

    def record_liquidation(self, symbol: str, notional_usd: float) -> None:
        self._liq_ticks += 1
        if notional_usd > self._max_liq_usd:
            self._max_liq_usd = float(notional_usd)
            self._max_liq_symbol = symbol

    def record_evaluation(
        self,
        symbol: str,
        reason: str,
        *,
        basis_ratio: Optional[float] = None,
        vwap_dev_ratio: Optional[float] = None,
        burst_usd: Optional[float] = None,
        liq_5s_usd: Optional[float] = None,
    ) -> None:
        self._eval_count += 1
        self._reasons[reason] += 1
        if reason.startswith("ARMED_"):
            self._armed_count += 1
        elif reason == "TRIGGERED":
            self._triggered_count += 1

        if basis_ratio is not None:
            ab = abs(basis_ratio)
            if ab > self._max_abs_basis_ratio:
                self._max_abs_basis_ratio = ab
                self._max_basis_signed_ratio = basis_ratio
                self._max_basis_symbol = symbol

        if vwap_dev_ratio is not None:
            av = abs(vwap_dev_ratio)
            if av > self._max_abs_vwap_dev_ratio:
                self._max_abs_vwap_dev_ratio = av
                self._max_vwap_dev_symbol = symbol

        if burst_usd is not None and burst_usd > self._max_burst_usd:
            self._max_burst_usd = burst_usd
            self._max_burst_symbol = symbol

        if liq_5s_usd is not None and liq_5s_usd > self._max_liq_usd:
            self._max_liq_usd = liq_5s_usd
            self._max_liq_symbol = symbol

    def snapshot(self, *, reset: bool = False) -> RadarSnapshot:
        elapsed = max(0.0, self._now_fn() - self._window_start_mono)
        silent: List[str] = []
        if self._depth_ticks == 0:
            silent.append("DEPTH")
        if self._agg_ticks == 0:
            silent.append("AGG")
        if self._spot_ticks == 0:
            silent.append("SPOT")

        snap = RadarSnapshot(
            window_sec=elapsed,
            depth_ticks=self._depth_ticks,
            agg_ticks=self._agg_ticks,
            liq_ticks=self._liq_ticks,
            spot_ticks=self._spot_ticks,
            eval_count=self._eval_count,
            armed_count=self._armed_count,
            triggered_count=self._triggered_count,
            max_abs_basis_ratio=self._max_abs_basis_ratio,
            max_basis_signed_ratio=self._max_basis_signed_ratio,
            max_basis_symbol=self._max_basis_symbol,
            max_abs_vwap_dev_ratio=self._max_abs_vwap_dev_ratio,
            max_vwap_dev_symbol=self._max_vwap_dev_symbol,
            max_burst_usd=self._max_burst_usd,
            max_burst_symbol=self._max_burst_symbol,
            max_liq_usd=self._max_liq_usd,
            max_liq_symbol=self._max_liq_symbol,
            reason_counts=dict(self._reasons),
            silent_streams=silent,
        )
        if reset:
            self.last_completed_snapshot = snap
            self._reset_counters()
        return snap

    @staticmethod
    def _top_reasons_str(reason_counts: Dict[str, int], limit: int = 5) -> str:
        if not reason_counts:
            return "none"
        top = sorted(reason_counts.items(), key=lambda kv: kv[1], reverse=True)[:limit]
        return ", ".join(f"{k}={v}" for k, v in top)

    @classmethod
    def format_log_line(cls, snap: RadarSnapshot) -> str:
        mins = snap.window_sec / 60.0
        b_sym = snap.max_basis_symbol or "-"
        v_sym = snap.max_vwap_dev_symbol or "-"
        u_sym = snap.max_burst_symbol or "-"
        l_sym = snap.max_liq_symbol or "-"
        alert = f" | ⚠️ SILENT_STREAMS={','.join(snap.silent_streams)}" if snap.silent_streams else ""
        return (
            f"[RADAR {mins:.1f}m] ticks(agg={snap.agg_ticks} depth={snap.depth_ticks} "
            f"spot={snap.spot_ticks} liq={snap.liq_ticks}) | "
            f"peaks: basis={snap.max_basis_signed_ratio * 100.0:+.2f}%({b_sym}), "
            f"|vwap|={snap.max_abs_vwap_dev_ratio * 100.0:.2f}%({v_sym}), "
            f"burst=${snap.max_burst_usd:,.0f}({u_sym}), liq=${snap.max_liq_usd:,.0f}({l_sym}) | "
            f"armed={snap.armed_count} trig={snap.triggered_count} | "
            f"reasons: {cls._top_reasons_str(snap.reason_counts)}{alert}"
        )

    @classmethod
    def format_tg_html(cls, snap: RadarSnapshot, *, title: str = "📡 Radar (тек. окно)") -> str:
        mins = snap.window_sec / 60.0
        b_sym = snap.max_basis_symbol or "-"
        v_sym = snap.max_vwap_dev_symbol or "-"
        l_sym = snap.max_liq_symbol or "-"
        lines = [
            f"<b>{title}</b> ({mins:.1f} мин):",
            f"Тики: agg=<code>{snap.agg_ticks:,}</code> | depth=<code>{snap.depth_ticks:,}</code> | "
            f"spot=<code>{snap.spot_ticks:,}</code> | liq=<code>{snap.liq_ticks:,}</code>",
            f"Пики: basis=<code>{snap.max_basis_signed_ratio * 100.0:+.2f}%</code> ({b_sym}) | "
            f"|vwap|=<code>{snap.max_abs_vwap_dev_ratio * 100.0:.2f}%</code> ({v_sym}) | "
            f"burst=<code>${snap.max_burst_usd:,.0f}</code> | liq=<code>${snap.max_liq_usd:,.0f}</code> ({l_sym})",
            f"События: armed=<code>{snap.armed_count}</code> | trig=<code>{snap.triggered_count}</code> | "
            f"Топ отказов: <code>{cls._top_reasons_str(snap.reason_counts, limit=4)}</code>",
        ]
        if snap.silent_streams:
            lines.append(f"⚠️ <b>Нет тиков в стримах:</b> <code>{', '.join(snap.silent_streams)}</code>")
        return "\n".join(lines)
