# ============================================================
# FILE: ANALYTICS/plotter.py
# ROLE: Dark-theme matplotlib equity curve and ATH balance chart generator
# ============================================================

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, List, Optional, Tuple

try:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt
    import numpy as np

    MATPLOTLIB_AVAILABLE = True
except ImportError:
    MATPLOTLIB_AVAILABLE = False

if TYPE_CHECKING:
    from ANALYTICS.live_analytics import LiveAnalyticsManager


def generate_equity_curve(
    analytics: "LiveAnalyticsManager",
    title_prefix: str = "CascadeClimax",
) -> Optional[Path]:
    """Renders PNG equity curve with ATH marker and summary banner into ANALYTICS/images/."""
    if not MATPLOTLIB_AVAILABLE:
        return None

    st = analytics.state
    start_balance = float(st["start_balance_usd"])
    cur_balance = float(st["current_equity_usd"])
    net_pnl = float(st["net_pnl_usd"])
    roi_pct = float(st["roi_pct"])
    peak_eq = max(float(st["peak_equity_usd"]), cur_balance, start_balance)
    peak_ts_ms = st.get("peak_equity_ts_ms")
    max_dd_pct = float(st["max_drawdown_pct"])
    trades_total = int(st["trades_total"])
    winrate_pct = float(st["winrate_pct"])

    started_ts_ms = st.get("started_ts_ms")
    start_dt = (
        datetime.fromtimestamp(float(started_ts_ms) / 1000.0, tz=timezone.utc).replace(tzinfo=None)
        if started_ts_ms
        else None
    )
    now_dt = datetime.now(timezone.utc).replace(tzinfo=None)

    ledger_points: List[Tuple[int, float]] = analytics.read_ledger_equity_points()
    if peak_ts_ms is not None and peak_eq > start_balance + 1e-4:
        ledger_points.append((int(peak_ts_ms), round(peak_eq, 4)))

    times, _, balances = analytics.snapshot_store.extract_series(
        scope_id=analytics.strategy_id,
        start_balance=start_balance,
        current_equity=cur_balance,
        start_dt=start_dt,
        now_dt=now_dt,
        ledger_points=ledger_points,
    )

    series_max_idx = max(range(len(balances)), key=lambda idx: balances[idx])
    plot_peak_dt = times[series_max_idx]
    ath_val = max(peak_eq, balances[series_max_idx])
    peak_roi_pct = ((ath_val - start_balance) / max(1e-9, start_balance)) * 100.0

    analytics.images_dir.mkdir(parents=True, exist_ok=True)
    plot_file = analytics.images_dir / f"equity_curve_{analytics.strategy_id}.png"

    plt.style.use("dark_background")
    fig, ax = plt.subplots(figsize=(11.0, 5.8), dpi=130)
    try:
        fig.patch.set_facecolor("#0F131A")
        ax.set_facecolor("#161B24")

        ax.plot(times, balances, color="#29B6F6", linewidth=2.2, label="Equity (USDT)", zorder=4)
        ax.axhline(start_balance, color="#78909C", linestyle="--", linewidth=1.2, alpha=0.75, label=f"Start ({start_balance:.2f} $)")
        ax.axhline(ath_val, color="#FFD54F", linestyle=":", linewidth=1.2, alpha=0.70, label=f"ATH ({ath_val:.2f} $)")

        b_arr = np.asarray(balances, dtype=float)
        ax.fill_between(times, b_arr, start_balance, where=(b_arr >= start_balance), color="#00D26A", alpha=0.18, interpolate=True)
        ax.fill_between(times, b_arr, start_balance, where=(b_arr < start_balance), color="#FF5252", alpha=0.18, interpolate=True)

        ax.scatter([plot_peak_dt], [balances[series_max_idx]], color="#FFD54F", marker="*", s=160, zorder=6)
        ax.set_title(
            f"{title_prefix} [{st['mode']}] — {analytics.strategy_id} | "
            f"Eq: {cur_balance:,.2f}$ ({net_pnl:+,.2f}$ / {roi_pct:+.2f}%) | "
            f"ATH: {ath_val:,.2f}$ ({peak_roi_pct:+.2f}%) | "
            f"Trades: {trades_total} | WR: {winrate_pct:.1f}% | MaxDD: {max_dd_pct:.2f}%",
            fontsize=10,
            color="#ECEFF1",
            pad=12,
        )
        ax.set_ylabel("USDT", color="#B0BEC5")
        ax.grid(True, linestyle="--", alpha=0.22, color="#607D8B")
        ax.legend(loc="upper left", framealpha=0.85, facecolor="#1C222D", edgecolor="#37474F")
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%m-%d %H:%M"))
        fig.autofmt_xdate()
        fig.tight_layout()
        fig.savefig(str(plot_file), dpi=130, facecolor=fig.get_facecolor())
    finally:
        plt.close(fig)
    return plot_file
