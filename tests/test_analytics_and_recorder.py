# ============================================================
# FILE: tests/test_analytics_and_recorder.py
# ROLE: Unit tests for LiveAnalyticsManager, EquitySnapshotStore, CascadeEventRecorder, and Plotter
# ============================================================

from __future__ import annotations

import csv
import os
import tempfile
import unittest
from pathlib import Path

os.environ["CASCADE_SILENT_MODE"] = "1"

from ANALYTICS.calibration_radar import CalibrationRadar
from ANALYTICS.cascade_recorder import CascadeEventRecorder
from ANALYTICS.live_analytics import LiveAnalyticsManager
from ANALYTICS.plotter import MATPLOTLIB_AVAILABLE, generate_equity_curve
from CORE.models import CascadeSignal, ClosedTrade


class TestAnalyticsAndRecorder(unittest.TestCase):
    def test_live_analytics_metrics_ledger_and_chart(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            an = LiveAnalyticsManager("slot_an", "PAPER", 200.0, Path(tmp), 300, 30.0)
            t0 = 1_700_000_000_000

            win = ClosedTrade(
                symbol="SUIUSDT",
                side="LONG",
                qty=1.0,
                entry_price=100.0,
                exit_price=103.0,
                entry_ts_ms=t0,
                exit_ts_ms=t0 + 45_000,
                notional_usd=100.0,
                stop_loss=99.0,
                take_profit=103.0,
                gross_pnl_usd=3.0,
                fees_usd=0.07,
                net_pnl_usd=2.93,
                trade_roi_ratio=0.0293,
                exit_reason="TAKE_PROFIT_HUNTER",
                entry_order_type="POST_ONLY_LIMIT",
            )
            loss = ClosedTrade(
                symbol="ARBUSDT",
                side="SHORT",
                qty=100.0,
                entry_price=1.0,
                exit_price=1.01,
                entry_ts_ms=t0 + 60_000,
                exit_ts_ms=t0 + 90_000,
                notional_usd=100.0,
                stop_loss=1.01,
                take_profit=0.97,
                gross_pnl_usd=-1.0,
                fees_usd=0.07,
                net_pnl_usd=-1.07,
                trade_roi_ratio=-0.0107,
                exit_reason="STOP_LOSS",
                entry_order_type="POST_ONLY_LIMIT",
            )
            an.record_closed_trade(win, 202.93)
            an.record_closed_trade(loss, 201.86)

            st = an.state
            self.assertEqual(st["trades_total"], 2)
            self.assertEqual(st["winning_trades"], 1)
            self.assertEqual(st["losing_trades"], 1)
            self.assertAlmostEqual(st["winrate_pct"], 50.0)
            self.assertAlmostEqual(st["realized_pnl_usd"], 1.86, places=4)
            self.assertAlmostEqual(st["peak_equity_usd"], 202.93, places=4)
            self.assertGreater(st["max_drawdown_usd"], 1.0)
            self.assertAlmostEqual(st["profit_factor"], round(2.93 / 1.07, 2), places=2)
            self.assertTrue(an.json_path.exists())
            self.assertTrue(an.ledger_path.exists())
            self.assertTrue(an.report_path.exists())

            if MATPLOTLIB_AVAILABLE:
                png = generate_equity_curve(an)
                self.assertIsNotNone(png)
                assert png is not None
                self.assertTrue(png.exists())
                self.assertGreater(png.stat().st_size, 1024)

    def test_cascade_recorder_captures_forward_horizons_mfe_and_mae(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            rec = CascadeEventRecorder("slot_rec", Path(tmp), forward_horizons_sec=[5, 15, 60])
            t0 = 1_700_000_000_000
            sig = CascadeSignal(
                symbol="SUIUSDT",
                side="LONG",
                signal_ts_ms=t0,
                entry_ref_price=100.0,
                extreme_price=99.7,
                spot_price=101.8,
                vwap_price=102.0,
                basis_ratio=-0.0177,
                vwap_dev_ratio=-0.0196,
                burst_usd=35000.0,
                volume_surge_mult=6.2,
                liq_usd=8000.0,
                obi_ratio=0.58,
                spread_ratio=0.0005,
            )
            rec.register_signal(sig, "PENDING_POST_ONLY")
            self.assertEqual(rec.active_tracks_count(), 1)

            rec.update({"SUIUSDT": 99.5}, t0 + 2_000)   # MAE = -0.5%
            rec.update({"SUIUSDT": 100.8}, t0 + 5_000)  # +5s = +0.8%
            rec.update({"SUIUSDT": 102.5}, t0 + 15_000) # +15s = +2.5% (MFE)
            flushed = rec.update({"SUIUSDT": 101.9}, t0 + 60_000)  # +60s = +1.9% -> flush
            self.assertEqual(flushed, 1)
            self.assertEqual(rec.active_tracks_count(), 0)
            self.assertTrue(rec.csv_path.exists())

            with rec.csv_path.open("r", encoding="utf-8", newline="") as fh:
                rows = list(csv.DictReader(fh))
            self.assertEqual(len(rows), 1)
            self.assertAlmostEqual(float(rows[0]["ret_5s_ratio"]), 0.008, places=5)
            self.assertAlmostEqual(float(rows[0]["ret_15s_ratio"]), 0.025, places=5)
            self.assertAlmostEqual(float(rows[0]["ret_60s_ratio"]), 0.019, places=5)
            self.assertAlmostEqual(float(rows[0]["mfe_ratio"]), 0.025, places=5)
            self.assertAlmostEqual(float(rows[0]["mae_ratio"]), -0.005, places=5)

    def test_calibration_radar_tracks_peaks_reasons_and_silent_streams(self) -> None:
        fake_now = [100.0]
        radar = CalibrationRadar(now_fn=lambda: fake_now[0])
        radar.record_depth()
        radar.record_spot()
        # No agg ticks recorded yet -> AGG flagged as silent
        snap_silent = radar.snapshot(reset=False)
        self.assertEqual(snap_silent.silent_streams, ["AGG"])
        self.assertIn("SILENT_STREAMS=AGG", CalibrationRadar.format_log_line(snap_silent))

        radar.record_agg_tick()
        radar.record_liquidation("SUIUSDT", 8500.0)
        radar.record_evaluation(
            "SUIUSDT", "BASIS_TOO_SMALL", basis_ratio=-0.0042, vwap_dev_ratio=-0.0095, burst_usd=18500.0, liq_5s_usd=8500.0
        )
        radar.record_evaluation("ARBUSDT", "ARMED_LONG", basis_ratio=-0.0091, vwap_dev_ratio=-0.015, burst_usd=31000.0)
        fake_now[0] = 1900.0
        snap = radar.snapshot(reset=True)
        self.assertEqual(snap.silent_streams, [])
        self.assertEqual(snap.armed_count, 1)
        self.assertEqual(snap.max_basis_symbol, "ARBUSDT")
        self.assertAlmostEqual(snap.max_basis_signed_ratio, -0.0091, places=5)
        self.assertEqual(snap.max_liq_symbol, "SUIUSDT")
        self.assertEqual(snap.reason_counts["BASIS_TOO_SMALL"], 1)
        self.assertIn("ARBUSDT", CalibrationRadar.format_log_line(snap))
        self.assertIn("Radar", CalibrationRadar.format_tg_html(snap))
        # Reset cleared counters cleanly
        self.assertEqual(radar.snapshot(reset=False).eval_count, 0)


if __name__ == "__main__":
    unittest.main()
