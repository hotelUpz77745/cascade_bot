# ============================================================
# FILE: TG/keyboards.py
# ROLE: Reply and Inline keyboards for CascadeClimaxBot Telegram panel
# ============================================================

from __future__ import annotations

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, KeyboardButton, ReplyKeyboardMarkup


def get_main_keyboard() -> ReplyKeyboardMarkup:
    """Main Reply keyboard: Start, Status, Stop, Analytics, Logs."""
    return ReplyKeyboardMarkup(
        keyboard=[
            [
                KeyboardButton(text="▶️ Start"),
                KeyboardButton(text="ℹ️ Status"),
                KeyboardButton(text="⏸️ Stop"),
            ],
            [
                KeyboardButton(text="📊 Analytics"),
                KeyboardButton(text="📜 Logs"),
            ],
        ],
        resize_keyboard=True,
    )


def get_analytics_inline_keyboard() -> InlineKeyboardMarkup:
    """Inline controls attached to the strategy analytics card."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📈 График эквити", callback_data="cc_an_chart")],
            [
                InlineKeyboardButton(text="📝 Trades CSV", callback_data="cc_an_csv"),
                InlineKeyboardButton(text="⚡ Cascades CSV", callback_data="cc_an_cascades"),
            ],
            [
                InlineKeyboardButton(text="📄 Summary TXT", callback_data="cc_an_txt"),
                InlineKeyboardButton(text="🔄 Обновить", callback_data="cc_an_refresh"),
            ],
        ]
    )


def get_logs_inline_keyboard(tail_lines: int) -> InlineKeyboardMarkup:
    """Inline menu for log slices, ZIP archives, and runtime backup export."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=f"📄 1. Срез лога (хвост {tail_lines} строк)", callback_data="cc_logs_tail")],
            [InlineKeyboardButton(text="📦 2. Текущий all.log (.zip)", callback_data="cc_logs_zip")],
            [InlineKeyboardButton(text="📚 3. Все ротации логов (.zip)", callback_data="cc_logs_all")],
            [InlineKeyboardButton(text="💾 4. Runtime Backup (.json)", callback_data="cc_logs_backup")],
        ]
    )
