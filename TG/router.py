# ============================================================
# FILE: TG/router.py
# ROLE: aiogram 3 command and callback router for CascadeClimaxBot control panel
# ============================================================

from __future__ import annotations

import asyncio
import contextlib
from datetime import datetime, timezone
from typing import Any, Optional

from aiogram import F, Router
from aiogram.filters import Command
from aiogram.types import CallbackQuery, FSInputFile, Message

from ANALYTICS.calibration_radar import CalibrationRadar
from ANALYTICS.plotter import MATPLOTLIB_AVAILABLE, generate_equity_curve
from c_log import UnifiedLogger
from TG.keyboards import get_analytics_inline_keyboard, get_logs_inline_keyboard, get_main_keyboard
from TG.log_export_service import LogExportService


class CascadeTelegramRouter:
    """
    Portable Telegram control panel router (Dumb Executor over BotOrchestrator):
    - idempotent Start / Stop / Status;
    - strategy analytics card + Equity PNG + Trades CSV + Cascades CSV + Summary TXT;
    - log slicing, ZIP archives, and Runtime JSON Backup.
    """

    def __init__(self, orchestrator: Any, log_service: LogExportService, log_tail_lines: int):
        self.orchestrator = orchestrator
        self.log_service = log_service
        self.log_tail_lines = int(log_tail_lines)
        self.logger = UnifiedLogger("TGCascadeRouter")
        self.router = Router(name="cascade_router")
        self._register_routes()

    def _register_routes(self) -> None:
        r = self.router
        r.message(Command("start"))(self.on_status)
        r.message(Command("help"))(self.on_status)
        r.message(Command("status"))(self.on_status)
        r.message(Command("analytics"))(self.on_analytics)
        r.message(Command("logs"))(self.on_logs)
        r.message(F.text == "▶️ Start")(self.on_start_trading)
        r.message(F.text == "⏸️ Stop")(self.on_stop_trading)
        r.message(F.text == "ℹ️ Status")(self.on_status)
        r.message(F.text == "📊 Analytics")(self.on_analytics)
        r.message(F.text == "📜 Logs")(self.on_logs)
        r.callback_query(F.data == "cc_an_chart")(self.cb_analytics_chart)
        r.callback_query(F.data == "cc_an_refresh")(self.cb_analytics_refresh)
        r.callback_query(F.data == "cc_an_csv")(self.cb_analytics_csv)
        r.callback_query(F.data == "cc_an_cascades")(self.cb_analytics_cascades)
        r.callback_query(F.data == "cc_an_txt")(self.cb_analytics_txt)
        r.callback_query(F.data == "cc_logs_tail")(self.cb_logs_tail)
        r.callback_query(F.data == "cc_logs_zip")(self.cb_logs_zip)
        r.callback_query(F.data == "cc_logs_all")(self.cb_logs_all)
        r.callback_query(F.data == "cc_logs_backup")(self.cb_logs_backup)

    def _primary_slot(self) -> Optional[Any]:
        slots = getattr(self.orchestrator, "slots", None)
        return slots[0] if slots else None

    def format_status_text(self) -> str:
        orch = self.orchestrator
        mode = str(getattr(orch, "mode", "PAPER"))
        dry_run = bool(orch.app_cfg["binance"]["dry_run"])
        mode_badge = "PAPER" if mode == "PAPER" else ("PROD [DRY_RUN]" if dry_run else "PROD [LIVE HEDGE]")
        run_badge = "⏸️ Paused" if getattr(orch, "is_paused", False) else "▶️ Running"
        sym_cnt = len(getattr(orch, "symbols", []))

        lines = [
            f"⚡ <b>CascadeClimax Control Panel</b> (<code>{mode_badge}</code>)",
            f"Статус торговли: <b>{run_badge}</b>",
            f"Вселенная (Futures ∩ Spot): <code>{sym_cnt}</code> монет",
        ]

        slot = self._primary_slot()
        if slot is not None:
            eq = slot.broker.get_equity_usd()
            open_pos = slot.broker.get_all_open_positions()
            pending_cnt = slot.broker.pending_orders_count()
            last_px = slot.broker.get_last_prices()
            lines.extend(
                [
                    "",
                    f"🎯 <b>Слот #1:</b> <code>{slot.slot_cfg.slot_id}</code> "
                    f"({slot.passport.execution.entry_order_type} | sides=<code>{slot.passport.sides.mode}</code>)",
                    f"Сайз: <code>${slot.slot_cfg.order_size_usd:.2f}</code> | Источник: <code>{slot.slot_cfg.symbols_source}</code>",
                    f"Equity: <b>${eq:,.2f}</b> | Открыто ног: <b>{len(open_pos)}/{slot.slot_cfg.max_open_positions}</b> "
                    f"| Pending: <code>{pending_cnt}</code>",
                    f"CascadeRecorder: <code>{slot.recorder.recorded_count}</code> заверш. / "
                    f"<code>{slot.recorder.active_tracks_count()}</code> актив.",
                ]
            )
            if open_pos:
                lines.append("")
                lines.append("📌 <b>Открытые позиции:</b>")
                for (sym, _side), pos in sorted(open_pos.items()):
                    px = float(last_px.get(sym, pos.entry_price))
                    upnl = (px - pos.entry_price) * pos.qty if pos.side == "LONG" else (pos.entry_price - px) * pos.qty
                    be_tag = " [BE]" if pos.breakeven_activated else ""
                    lines.append(
                        f"• <b>{sym}</b> <code>{pos.side}</code>{be_tag} "
                        f"in=<code>{pos.entry_price:.6g}</code> now=<code>{px:.6g}</code> "
                        f"TP=<code>{pos.take_profit:.6g}</code> SL=<code>{pos.stop_loss:.6g}</code> "
                        f"uPnL=<b>${upnl:+.2f}</b>"
                    )
        radar = getattr(orch, "radar", None)
        if radar is not None:
            lines.append("")
            lines.append(CalibrationRadar.format_tg_html(radar.snapshot(reset=False)))
        return "\n".join(lines)

    def format_primary_analytics_text(self) -> str:
        slot = self._primary_slot()
        if slot is None:
            return "⚠️ Активные слоты стратегий не найдены."
        slot.analytics.update_open_positions(
            slot.broker.get_all_open_positions(),
            slot.broker.get_last_prices(),
            slot.broker.get_equity_usd(),
        )
        st = slot.analytics.state
        open_cnt = int(st["open_longs"]) + int(st["open_shorts"])
        hold_min = st["hold_min_sec"] if st["hold_min_sec"] is not None else 0.0
        peak_ts = st.get("peak_equity_ts_ms")
        peak_time_s = ""
        if peak_ts:
            pt_dt = datetime.fromtimestamp(float(peak_ts) / 1000.0, tz=timezone.utc)
            peak_time_s = f" @ {pt_dt.strftime('%m-%d %H:%M')} UTC"

        return (
            f"📊 <b>Аналитика CascadeClimax</b> (<code>{st['mode']}</code>)\n"
            f"Слот: <code>{st['strategy_id']}</code>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"Старт: <code>${st['start_balance_usd']:,.2f}</code> → Equity: <b>${st['current_equity_usd']:,.2f}</b>\n"
            f"Net PnL: <b>${st['net_pnl_usd']:+,.2f}</b> (<b>{st['roi_pct']:+.2f}%</b>)\n"
            f"🏆 ATH: <code>${st['peak_equity_usd']:,.2f}</code>{peak_time_s} | "
            f"MinEq: <code>${st['min_equity_usd']:,.2f}</code>\n"
            f"MaxDD: <code>{st['max_drawdown_pct']:.2f}%</code> (<code>${st['max_drawdown_usd']:,.2f}</code>)\n"
            f"Сделок: <b>{st['trades_total']}</b> | WR: <b>{st['winrate_pct']:.1f}%</b> | "
            f"PF: <b>{st['profit_factor']:.2f}</b>\n"
            f"Комиссии: <code>-${abs(st['total_fees_usd']):.4f}</code> | "
            f"Ср. ROI сделки: <code>{st['avg_trade_roi_pct']:+.2f}%</code>\n"
            f"Удержание (с): min <code>{hold_min}</code> / avg <code>{st['hold_avg_sec']}</code> / max <code>{st['hold_max_sec']}</code>\n"
            f"Лучшая: <code>${st['best_trade_usd']:+.2f}</code> | Худшая: <code>${st['worst_trade_usd']:+.2f}</code>\n"
            f"Открыто: <b>{open_cnt}</b> (<code>{st['open_longs']}L / {st['open_shorts']}S</code>)"
        )

    async def on_start_trading(self, message: Message) -> None:
        if not getattr(self.orchestrator, "is_paused", False):
            await message.answer("ℹ️ Торговля уже активна (▶️ Running).", reply_markup=get_main_keyboard())
            return
        self.orchestrator.resume_trading()
        await message.answer("▶️ Торговля запущена! Новые входы разрешены.", reply_markup=get_main_keyboard())

    async def on_stop_trading(self, message: Message) -> None:
        if getattr(self.orchestrator, "is_paused", False):
            await message.answer("ℹ️ Торговля уже на паузе (⏸️ Paused).", reply_markup=get_main_keyboard())
            return
        self.orchestrator.pause_trading()
        await message.answer(
            "⏸️ Торговля поставлена на паузу (новые входы отключены, сопровождение открытых позиций активно).",
            reply_markup=get_main_keyboard(),
        )

    async def on_status(self, message: Message) -> None:
        await message.answer(self.format_status_text(), parse_mode="HTML", reply_markup=get_main_keyboard())

    async def on_analytics(self, message: Message) -> None:
        await message.answer(
            self.format_primary_analytics_text(),
            parse_mode="HTML",
            reply_markup=get_analytics_inline_keyboard(),
        )

    async def on_logs(self, message: Message) -> None:
        await message.answer(
            "📜 <b>Меню логов и бэкапов</b>\nВыберите действие:",
            parse_mode="HTML",
            reply_markup=get_logs_inline_keyboard(self.log_tail_lines),
        )

    async def cb_analytics_refresh(self, callback: CallbackQuery) -> None:
        await callback.answer("Обновлено")
        with contextlib.suppress(Exception):
            await callback.message.edit_text(
                self.format_primary_analytics_text(),
                parse_mode="HTML",
                reply_markup=get_analytics_inline_keyboard(),
            )

    async def cb_analytics_chart(self, callback: CallbackQuery) -> None:
        await callback.answer("Генерирую график...")
        slot = self._primary_slot()
        if slot is None:
            await callback.message.answer("⚠️ Стратегия не найдена.")
            return
        if not MATPLOTLIB_AVAILABLE:
            await callback.message.answer("⚠️ matplotlib не установлен.")
            return
        chart_path = await asyncio.to_thread(generate_equity_curve, slot.analytics)
        if chart_path is None or not chart_path.exists():
            await callback.message.answer("❌ Не удалось сгенерировать график.")
            return
        await callback.message.answer_photo(
            FSInputFile(str(chart_path)),
            caption=f"📈 <b>Эквити {slot.slot_cfg.slot_id}</b>",
            parse_mode="HTML",
        )

    async def cb_analytics_csv(self, callback: CallbackQuery) -> None:
        await callback.answer("Отправляю Trades CSV...")
        slot = self._primary_slot()
        if slot is None or not slot.analytics.ledger_path.exists():
            await callback.message.answer("⚠️ Файл сделок ещё не создан (нет закрытых сделок).")
            return
        await self.log_service.send_document_with_retry(
            callback,
            slot.analytics.ledger_path,
            filename=slot.analytics.ledger_path.name,
            caption=f"📝 <b>Trades Ledger ({slot.slot_cfg.slot_id})</b>",
        )

    async def cb_analytics_cascades(self, callback: CallbackQuery) -> None:
        await callback.answer("Отправляю Cascades CSV...")
        slot = self._primary_slot()
        if slot is None or not slot.recorder.csv_path.exists():
            await callback.message.answer("⚠️ Файл каскадов ещё не создан (нет завершённых форвард-замеров).")
            return
        await self.log_service.send_document_with_retry(
            callback,
            slot.recorder.csv_path,
            filename=slot.recorder.csv_path.name,
            caption=f"⚡ <b>Cascade Forward EV Events ({slot.slot_cfg.slot_id})</b>",
        )

    async def cb_analytics_txt(self, callback: CallbackQuery) -> None:
        await callback.answer("Отправляю Summary TXT...")
        slot = self._primary_slot()
        if slot is None:
            await callback.message.answer("⚠️ Стратегия не найдена.")
            return
        slot.analytics.flush()
        await self.log_service.send_document_with_retry(
            callback,
            slot.analytics.report_path,
            filename=slot.analytics.report_path.name,
            caption=f"📄 <b>Summary Report ({slot.slot_cfg.slot_id})</b>",
        )

    async def cb_logs_tail(self, callback: CallbackQuery) -> None:
        await callback.answer("Готовлю срез...")
        await self.log_service.send_part_tail(callback, max_lines=self.log_tail_lines)

    async def cb_logs_zip(self, callback: CallbackQuery) -> None:
        await callback.answer("Архивирую all.log...")
        await self.log_service.send_current_zip(callback)

    async def cb_logs_all(self, callback: CallbackQuery) -> None:
        await callback.answer("Собираю все ротации...")
        await self.log_service.send_all_archives(callback)

    async def cb_logs_backup(self, callback: CallbackQuery) -> None:
        await callback.answer("Делаю Runtime Backup...")
        await self.log_service.send_runtime_backup(callback)
