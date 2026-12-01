# ============================================================
# FILE: ANALYTICS/live_analytics.py
# ROLE: Polymorphic live analytics manager (JSON stats, CSV trades ledger, TXT summary)
# ============================================================

from __future__ import annotations

import csv
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from ANALYTICS.equity_trajectory import EquitySnapshotStore
from CORE.EXECUTION.runtime_state_store import atomic_write_json
from CORE.models import ClosedTrade, OpenPosition, PositionKey


class LiveAnalyticsManager:
    """
    Polymorphic analytics service shared across PAPER and PROD modes (adapted from MarioBot/HRON_3):
    - persists STATS/analytics_<slot>.json, LEDGERS/trades_ledger_<slot>.csv, STATS/summary_<slot>.txt;
    - tracks Net PnL, ROI%, ATH, MaxDD (% and $), Winrate, Profit Factor, Hold time (sec), exit breakdown.
    """

    LEDGER_HEADERS = [
        "exit_time_utc",
        "exit_ts_ms",
        "symbol",
        "side",
        "entry_order_type",
        "qty",
        "entry_price",
        "exit_price",
        "margin_usd",
        "leverage",
        "gross_pnl_usd",
        "fees_usd",
        "net_pnl_usd",
        "roi_on_margin_pct",
        "hold_sec",
        "exit_reason",
        "equity_after_usd",
    ]

    def __init__(
        self,
        strategy_id: str,
        mode: str,
        start_balance_usd: float,
        storage_dir: Path,
        snapshot_interval_sec: int,
        snapshot_retention_days: float,
    ):
        self.strategy_id = str(strategy_id)
        self.mode = str(mode).upper().strip()
        self.start_balance_usd = float(start_balance_usd)
        self.storage_dir = Path(storage_dir)
        self.stats_dir = self.storage_dir / "STATS"
        self.ledgers_dir = self.storage_dir / "LEDGERS"
        self.images_dir = self.storage_dir / "images"
        self.stats_dir.mkdir(parents=True, exist_ok=True)
        self.ledgers_dir.mkdir(parents=True, exist_ok=True)
        self.images_dir.mkdir(parents=True, exist_ok=True)

        self.json_path = self.stats_dir / f"analytics_{self.strategy_id}.json"
        self.ledger_path = self.ledgers_dir / f"trades_ledger_{self.strategy_id}.csv"
        self.report_path = self.stats_dir / f"summary_{self.strategy_id}.txt"
        self.snapshot_store = EquitySnapshotStore(
            cache_file=self.stats_dir / "equity_snapshots_cache.json",
            interval_sec=snapshot_interval_sec,
            retention_days=snapshot_retention_days,
        )
        self.state: Dict[str, Any] = self._load_or_init()

    def _load_or_init(self) -> Dict[str, Any]:
        now_ms = int(time.time() * 1000)
        if self.json_path.exists():
            try:
                loaded = json.loads(self.json_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict) and "start_balance_usd" in loaded:
                    return loaded
            except Exception:
                pass
        return {
            "strategy_id": self.strategy_id,
            "mode": self.mode,
            "started_ts_ms": now_ms,
            "updated_ts_ms": now_ms,
            "start_balance_usd": self.start_balance_usd,
            "current_equity_usd": self.start_balance_usd,
            "realized_pnl_usd": 0.0,
            "unrealized_pnl_usd": 0.0,
            "total_fees_usd": 0.0,
            "net_pnl_usd": 0.0,
            "roi_pct": 0.0,
            "peak_equity_usd": self.start_balance_usd,
            "peak_equity_ts_ms": now_ms,
            "min_equity_usd": self.start_balance_usd,
            "min_equity_ts_ms": now_ms,
            "max_drawdown_pct": 0.0,
            "max_drawdown_usd": 0.0,
            "trades_total": 0,
            "winning_trades": 0,
            "losing_trades": 0,
            "winrate_pct": 0.0,
            "gross_wins_usd": 0.0,
            "gross_losses_usd": 0.0,
            "profit_factor": 0.0,
            "avg_trade_pnl_usd": 0.0,
            "avg_margin_roi_pct": 0.0,
            "_sum_margin_roi_pct": 0.0,
            "hold_min_sec": None,
            "hold_avg_sec": 0.0,
            "hold_max_sec": 0.0,
            "_sum_hold_sec": 0.0,
            "best_trade_usd": 0.0,
            "worst_trade_usd": 0.0,
            "open_longs": 0,
            "open_shorts": 0,
            "exit_reasons": {},
            "per_coin": {},
        }

    @staticmethod
    def _empty_coin() -> Dict[str, Any]:
        return {
            "trades": 0,
            "wins": 0,
            "winrate_pct": 0.0,
            "net_pnl_usd": 0.0,
            "fees_usd": 0.0,
        }

    def _update_equity_extrema(self, current_equity_usd: float, now_ms: int) -> None:
        st = self.state
        eq = round(max(0.0, float(current_equity_usd)), 4)
        st["current_equity_usd"] = eq
        st["updated_ts_ms"] = now_ms
        st["net_pnl_usd"] = round(eq - self.start_balance_usd, 4)
        st["roi_pct"] = round((st["net_pnl_usd"] / max(1e-9, self.start_balance_usd)) * 100.0, 2)

        if eq > float(st["peak_equity_usd"]):
            st["peak_equity_usd"] = eq
            st["peak_equity_ts_ms"] = now_ms
        if eq < float(st["min_equity_usd"]):
            st["min_equity_usd"] = eq
            st["min_equity_ts_ms"] = now_ms

        peak = float(st["peak_equity_usd"])
        dd_usd = max(0.0, peak - eq)
        dd_pct = (dd_usd / max(1e-9, peak)) * 100.0
        if dd_usd > float(st["max_drawdown_usd"]):
            st["max_drawdown_usd"] = round(dd_usd, 4)
        if dd_pct > float(st["max_drawdown_pct"]):
            st["max_drawdown_pct"] = round(dd_pct, 2)

    def update_open_positions(
        self,
        positions: Dict[PositionKey, OpenPosition],
        last_prices: Dict[str, float],
        current_equity_usd: float,
        now_ms: Optional[int] = None,
    ) -> None:
        ts_ms = int(now_ms) if now_ms is not None else int(time.time() * 1000)
        longs = 0
        shorts = 0
        unr = 0.0
        for (sym, _side), pos in positions.items():
            if pos.side == "LONG":
                longs += 1
            else:
                shorts += 1
            px = float(last_prices.get(sym, pos.entry_price))
            raw = (px - pos.entry_price) * pos.qty if pos.side == "LONG" else (pos.entry_price - px) * pos.qty
            unr += max(-pos.margin_usd, raw)

        self.state["open_longs"] = longs
        self.state["open_shorts"] = shorts
        self.state["unrealized_pnl_usd"] = round(unr, 4)
        self._update_equity_extrema(current_equity_usd, now_ms=ts_ms)
        self.snapshot_store.record_snapshot(self.strategy_id, current_equity_usd, now_ms=ts_ms, force=False)

    def record_closed_trade(self, trade: ClosedTrade, current_equity_usd: float) -> None:
        st = self.state
        sym = trade.symbol.upper()
        st["trades_total"] += 1
        if trade.net_pnl_usd > 0.0:
            st["winning_trades"] += 1
            st["gross_wins_usd"] = round(float(st["gross_wins_usd"]) + trade.net_pnl_usd, 4)
        else:
            st["losing_trades"] += 1
            st["gross_losses_usd"] = round(float(st["gross_losses_usd"]) + abs(trade.net_pnl_usd), 4)

        st["realized_pnl_usd"] = round(float(st["realized_pnl_usd"]) + trade.net_pnl_usd, 4)
        st["total_fees_usd"] = round(float(st["total_fees_usd"]) + trade.fees_usd, 4)

        total = int(st["trades_total"])
        st["winrate_pct"] = round((int(st["winning_trades"]) / max(1, total)) * 100.0, 2)
        losses = float(st["gross_losses_usd"])
        wins = float(st["gross_wins_usd"])
        st["profit_factor"] = round(wins / losses, 2) if losses > 0.0 else (round(wins, 2) if wins > 0.0 else 0.0)
        st["avg_trade_pnl_usd"] = round(float(st["realized_pnl_usd"]) / max(1, total), 4)

        margin_roi_pct = trade.roi_on_margin_ratio * 100.0
        st["_sum_margin_roi_pct"] = round(float(st["_sum_margin_roi_pct"]) + margin_roi_pct, 4)
        st["avg_margin_roi_pct"] = round(float(st["_sum_margin_roi_pct"]) / max(1, total), 2)

        hold_sec = max(0.0, (trade.exit_ts_ms - trade.entry_ts_ms) / 1000.0)
        st["_sum_hold_sec"] = round(float(st["_sum_hold_sec"]) + hold_sec, 3)
        st["hold_avg_sec"] = round(float(st["_sum_hold_sec"]) / max(1, total), 1)
        if st["hold_min_sec"] is None or hold_sec < float(st["hold_min_sec"]):
            st["hold_min_sec"] = round(hold_sec, 1)
        if hold_sec > float(st["hold_max_sec"]):
            st["hold_max_sec"] = round(hold_sec, 1)

        if total == 1 or trade.net_pnl_usd > float(st["best_trade_usd"]):
            st["best_trade_usd"] = round(trade.net_pnl_usd, 4)
        if total == 1 or trade.net_pnl_usd < float(st["worst_trade_usd"]):
            st["worst_trade_usd"] = round(trade.net_pnl_usd, 4)

        reasons = st["exit_reasons"]
        reasons[trade.exit_reason] = int(reasons.get(trade.exit_reason, 0)) + 1

        coin = st["per_coin"].setdefault(sym, self._empty_coin())
        coin["trades"] += 1
        if trade.net_pnl_usd > 0.0:
            coin["wins"] += 1
        coin["winrate_pct"] = round((coin["wins"] / max(1, coin["trades"])) * 100.0, 2)
        coin["net_pnl_usd"] = round(float(coin["net_pnl_usd"]) + trade.net_pnl_usd, 4)
        coin["fees_usd"] = round(float(coin["fees_usd"]) + trade.fees_usd, 4)

        self._update_equity_extrema(current_equity_usd, now_ms=trade.exit_ts_ms)
        self.snapshot_store.record_snapshot(self.strategy_id, current_equity_usd, now_ms=trade.exit_ts_ms, force=True)
        self._append_ledger_row(trade, hold_sec, current_equity_usd)
        self.flush()

    def _append_ledger_row(self, trade: ClosedTrade, hold_sec: float, equity_after: float) -> None:
        write_header = not self.ledger_path.exists()
        exit_dt = datetime.fromtimestamp(trade.exit_ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        with self.ledger_path.open("a", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh)
            if write_header:
                writer.writerow(self.LEDGER_HEADERS)
            writer.writerow(
                [
                    exit_dt,
                    trade.exit_ts_ms,
                    trade.symbol,
                    trade.side,
                    trade.entry_order_type,
                    round(trade.qty, 8),
                    round(trade.entry_price, 8),
                    round(trade.exit_price, 8),
                    round(trade.margin_usd, 2),
                    trade.leverage,
                    round(trade.gross_pnl_usd, 4),
                    round(trade.fees_usd, 4),
                    round(trade.net_pnl_usd, 4),
                    round(trade.roi_on_margin_ratio * 100.0, 2),
                    round(hold_sec, 1),
                    trade.exit_reason,
                    round(equity_after, 4),
                ]
            )

    def read_ledger_equity_points(self) -> List[Tuple[int, float]]:
        if not self.ledger_path.exists():
            return []
        pts: List[Tuple[int, float]] = []
        try:
            with self.ledger_path.open("r", encoding="utf-8", newline="") as fh:
                reader = csv.DictReader(fh)
                for row in reader:
                    pts.append((int(row["exit_ts_ms"]), float(row["equity_after_usd"])))
        except Exception:
            return []
        return pts

    def format_summary_text(self) -> str:
        st = self.state
        hold_min = st["hold_min_sec"] if st["hold_min_sec"] is not None else 0.0
        lines = [
            f"=== CASCADE CLIMAX ANALYTICS [{st['mode']}] : {st['strategy_id']} ===",
            f"Start Balance : ${st['start_balance_usd']:.2f}",
            f"Current Equity: ${st['current_equity_usd']:.2f} (Net PnL: ${st['net_pnl_usd']:+.2f} | ROI: {st['roi_pct']:+.2f}%)",
            f"Realized PnL  : ${st['realized_pnl_usd']:+.2f} | Unrealized: ${st['unrealized_pnl_usd']:+.2f}",
            f"Peak Equity   : ${st['peak_equity_usd']:.2f} | Min Equity: ${st['min_equity_usd']:.2f}",
            f"Max Drawdown  : {st['max_drawdown_pct']:.2f}% (${st['max_drawdown_usd']:.2f})",
            f"Trades Total  : {st['trades_total']} (Wins: {st['winning_trades']} | Losses: {st['losing_trades']})",
            f"Winrate       : {st['winrate_pct']:.2f}% | Profit Factor: {st['profit_factor']:.2f}",
            f"Total Fees    : -${abs(st['total_fees_usd']):.4f}",
            f"Avg Trade PnL : ${st['avg_trade_pnl_usd']:+.4f} (Avg Margin ROI: {st['avg_margin_roi_pct']:+.2f}%)",
            f"Best / Worst  : ${st['best_trade_usd']:+.4f} / ${st['worst_trade_usd']:+.4f}",
            f"Hold Sec      : min={hold_min}s | avg={st['hold_avg_sec']}s | max={st['hold_max_sec']}s",
            f"Exit Reasons  : {json.dumps(st['exit_reasons'], ensure_ascii=False)}",
        ]
        return "\n".join(lines)

    def flush(self) -> None:
        atomic_write_json(self.json_path, self.state)
        self.report_path.write_text(self.format_summary_text() + "\n", encoding="utf-8")
