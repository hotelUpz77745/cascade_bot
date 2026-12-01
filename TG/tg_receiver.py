# ============================================================
# FILE: TG/tg_receiver.py
# ROLE: Resilient aiogram 3 polling supervisor with IPv4 session and user whitelist
# ============================================================

from __future__ import annotations

import asyncio
import socket
from pathlib import Path
from typing import Any, List, Optional, Sequence

from aiogram import Bot, Dispatcher
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.exceptions import (
    TelegramConflictError,
    TelegramNetworkError,
    TelegramRetryAfter,
    TelegramServerError,
)
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import CallbackQuery, ErrorEvent, Message

from c_log import UnifiedLogger
from TG.log_export_service import LogExportService
from TG.router import CascadeTelegramRouter


class ResilientAiohttpSession(AiohttpSession):
    """Forces IPv4 (AF_INET) and resets stale connectors on transient Telegram timeouts."""

    def __init__(self, timeout: float, **kwargs: Any) -> None:
        super().__init__(timeout=timeout, **kwargs)
        self._connector_init["family"] = socket.AF_INET
        self._connector_init["force_close"] = True

    async def make_request(self, bot: Bot, method: Any, timeout: Optional[int] = None) -> Any:
        try:
            return await super().make_request(bot, method, timeout=timeout)
        except (TelegramNetworkError, asyncio.TimeoutError):
            self._should_reset_connector = True
            raise


class CascadeTelegramReceiver:
    """Manages aiogram 3 Telegram polling lifecycle for CascadeClimaxBot (PAPER & PROD)."""

    def __init__(
        self,
        orchestrator: Any,
        token: Optional[str],
        allowed_users: Sequence[int],
        logs_dir: Path,
        log_tail_lines: int,
        polling_timeout_sec: float,
        conflict_retry_sec: float,
    ):
        self.logger = UnifiedLogger("TGCascadeReceiver")
        self.orchestrator = orchestrator
        self.token: str = str(token or "").strip()
        self.allowed_users: List[int] = [int(uid) for uid in allowed_users]
        self.polling_timeout_sec: float = float(polling_timeout_sec)
        self.conflict_retry_sec: float = float(conflict_retry_sec)

        self.log_service = LogExportService(
            logs_dir=logs_dir,
            runtime_store=getattr(orchestrator, "runtime_store", None),
        )
        self.router_handler = CascadeTelegramRouter(
            orchestrator=orchestrator,
            log_service=self.log_service,
            log_tail_lines=log_tail_lines,
        )
        self.bot: Optional[Bot] = None
        self.dp = Dispatcher(storage=MemoryStorage())
        self._setup_middlewares()
        self._setup_routes()

    def is_user_allowed(self, user_id: int) -> bool:
        """Empty allowed_users [] grants access to all users; non-empty enforces strict whitelist."""
        if not self.allowed_users:
            return True
        return int(user_id) in self.allowed_users

    def _setup_middlewares(self) -> None:
        async def check_msg(handler: Any, event: Message, data: dict) -> Any:
            uid = event.from_user.id if event.from_user else 0
            if not self.is_user_allowed(uid):
                self.logger.warning(f"[TG] Unauthorized message from user_id={uid}")
                return None
            return await handler(event, data)

        async def check_cb(handler: Any, event: CallbackQuery, data: dict) -> Any:
            uid = event.from_user.id if event.from_user else 0
            if not self.is_user_allowed(uid):
                self.logger.warning(f"[TG] Unauthorized callback from user_id={uid}")
                return None
            return await handler(event, data)

        self.dp.message.outer_middleware.register(check_msg)
        self.dp.callback_query.outer_middleware.register(check_cb)

    def _setup_routes(self) -> None:
        @self.dp.errors()
        async def handle_errors(event: ErrorEvent) -> bool:
            if isinstance(event.exception, (TelegramNetworkError, TelegramServerError, TelegramRetryAfter)):
                self.logger.warning(f"[TG] Transient error: {event.exception}")
                return True
            self.logger.error(f"[TG] Unhandled error: {event.exception}")
            return True

        self.dp.include_router(self.router_handler.router)

    async def start(self) -> None:
        if not self.token:
            self.logger.warning("[TG] Token not set in .env -> Telegram polling skipped.")
            return
        self.logger.info(
            f"[TG] Starting polling | allowed_users={'ALL' if not self.allowed_users else self.allowed_users}"
        )
        backoff_sec = 5.0
        while True:
            try:
                if self.bot is None:
                    self.bot = Bot(
                        token=self.token,
                        session=ResilientAiohttpSession(timeout=self.polling_timeout_sec),
                    )
                await self.bot.delete_webhook(drop_pending_updates=True)
                await self.dp.start_polling(
                    self.bot,
                    handle_signals=False,
                    allowed_updates=["message", "callback_query"],
                )
                break
            except asyncio.CancelledError:
                break
            except TelegramConflictError as exc:
                self.logger.error(
                    f"[TG] Conflict (409): token already active elsewhere! "
                    f"Use dedicated TG_TOKEN_PAPER / TG_TOKEN_PROD ({exc}). Retrying in {self.conflict_retry_sec}s..."
                )
                await self.stop()
                await asyncio.sleep(self.conflict_retry_sec)
            except Exception as exc:
                self.logger.warning(f"[TG] Polling error: {exc}. Reconnecting in {backoff_sec:.0f}s...")
                await self.stop()
                await asyncio.sleep(backoff_sec)
                backoff_sec = min(backoff_sec * 2.0, 60.0)
        await self.stop()

    async def stop(self) -> None:
        try:
            await self.dp.stop_polling()
        except Exception:
            pass
        if self.bot is not None:
            try:
                if self.bot.session:
                    await self.bot.session.close()
            except Exception:
                pass
            self.bot = None
