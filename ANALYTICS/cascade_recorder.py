# ============================================================
# FILE: ANALYTICS/cascade_recorder.py
# ROLE: Forward-outcome cascade event telemetry recorder (+5s/+15s/+60s/+180s EV verification)
# ============================================================

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Sequence

from CORE.models import CascadeSignal


@dataclass
class _PendingCascadeTrack:
    signal: CascadeSignal
    broker_status: str
    captured_returns: Dict[int, float] = field(default_factory=dict)
    max_favorable_ratio: float = 0.0
    max_adverse_ratio: float = 0.0


class CascadeEventRecorder:
    """
    Records every triggered cascade climax event together with realized directional forward
    returns at configured horizons (e.g. +5s, +15s, +60s, +180s) plus MFE/MAE into CSV.
    Provides objective empirical EV validation independent of execution mode.
    """

    def __init__(self, strategy_id: str, ledgers_dir: Path, forward_horizons_sec: Sequence[int]):
        self.strategy_id = str(strategy_id)
        self.horizons_sec: List[int] = sorted({max(1, int(h)) for h in forward_horizons_sec})
        if not self.horizons_sec:
            raise ValueError("forward_horizons_sec must contain at least one positive horizon")
        self.csv_path: Path = Path(ledgers_dir) / f"cascade_events_{self.strategy_id}.csv"
        self.csv_path.parent.mkdir(parents=True, exist_ok=True)
        self._active_tracks: List[_PendingCascadeTrack] = []
        self.recorded_count: int = 0

    def _headers(self) -> List[str]:
        base = [
            "signal_time_utc",
            "signal_ts_ms",
            "symbol",
            "side",
            "broker_status",
            "entry_ref_price",
            "extreme_price",
            "spot_price",
            "vwap_price",
            "basis_ratio",
            "vwap_dev_ratio",
            "burst_usd",
            "volume_surge_mult",
            "liq_usd",
            "obi_ratio",
            "spread_ratio",
            "mfe_ratio",
            "mae_ratio",
        ]
        return base + [f"ret_{h}s_ratio" for h in self.horizons_sec]

    def register_signal(self, signal: CascadeSignal, broker_status: str) -> None:
        self._active_tracks.append(_PendingCascadeTrack(signal=signal, broker_status=broker_status))

    def active_tracks_count(self) -> int:
        return len(self._active_tracks)

    def update(self, last_prices: Dict[str, float], now_ms: int) -> int:
        """
        Updates MFE/MAE and captures forward horizon returns for all tracked cascades.
        Flushes completed tracks to CSV and returns the number of newly flushed rows.
        """
        flushed = 0
        remaining: List[_PendingCascadeTrack] = []
        max_horizon_ms = self.horizons_sec[-1] * 1000

        for track in self._active_tracks:
            sig = track.signal
            cur_px = last_prices.get(sig.symbol)
            elapsed_ms = now_ms - sig.signal_ts_ms

            if cur_px is not None and cur_px > 0.0 and sig.entry_ref_price > 0.0:
                dir_ret = (
                    (cur_px - sig.entry_ref_price) / sig.entry_ref_price
                    if sig.side == "LONG"
                    else (sig.entry_ref_price - cur_px) / sig.entry_ref_price
                )
                if dir_ret > track.max_favorable_ratio:
                    track.max_favorable_ratio = dir_ret
                if dir_ret < track.max_adverse_ratio:
                    track.max_adverse_ratio = dir_ret

                for h_sec in self.horizons_sec:
                    if h_sec not in track.captured_returns and elapsed_ms >= (h_sec * 1000):
                        track.captured_returns[h_sec] = dir_ret

            all_done = len(track.captured_returns) == len(self.horizons_sec) or elapsed_ms >= (max_horizon_ms + 5000)
            if all_done:
                self._write_row(track)
                flushed += 1
                self.recorded_count += 1
            else:
                remaining.append(track)

        self._active_tracks = remaining
        return flushed

    def _write_row(self, track: _PendingCascadeTrack) -> None:
        sig = track.signal
        write_header = not self.csv_path.exists()
        dt_str = datetime.fromtimestamp(sig.signal_ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        row: List[object] = [
            dt_str,
            sig.signal_ts_ms,
            sig.symbol,
            sig.side,
            track.broker_status,
            round(sig.entry_ref_price, 8),
            round(sig.extreme_price, 8),
            round(sig.spot_price, 8),
            round(sig.vwap_price, 8),
            round(sig.basis_ratio, 6),
            round(sig.vwap_dev_ratio, 6),
            round(sig.burst_usd, 2),
            round(sig.volume_surge_mult, 2),
            round(sig.liq_usd, 2),
            round(sig.obi_ratio, 4),
            round(sig.spread_ratio, 6),
            round(track.max_favorable_ratio, 6),
            round(track.max_adverse_ratio, 6),
        ]
        for h_sec in self.horizons_sec:
            val: Optional[float] = track.captured_returns.get(h_sec)
            row.append(round(val, 6) if val is not None else "")

        with self.csv_path.open("a", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh)
            if write_header:
                writer.writerow(self._headers())
            writer.writerow(row)
