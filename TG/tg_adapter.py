# ============================================================
# FILE: TG/tg_adapter.py
# ROLE: Async IPv4 Telegram Bot API adapter for trade alerts and silent auto-updating Heartbeat
# ============================================================

from __future__ import annotations

import asyncio
import os
import socket
import time
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Union

import aiohttp

from c_log import UnifiedLogger

TgPostFn = Callable[[str, Dict[str, Any]], Awaitable[Optional[Dict[str, Any]]]]


class TelegramAdapter:
    """
    Portable async HTML alert & silent Heartbeat sender (IPv4 aiohttp, adapted from HRON_3/MarioBot).
    Supports injectable post_fn for deterministic offline unit testing.
    """

    def __init__(
        self,
        token: Optional[str],
        chat_ids: Sequence[Union[int, str]],
        http_timeout_sec: float,
        post_fn: Optional[TgPostFn] = None,
        now_fn: Callable[[], float] = time.time,
    ):
        self.logger = UnifiedLogger("TelegramAdapter")
        self.token: str = str(token or "").strip()
        self.chat_ids: List[Union[int, str]] = list(chat_ids)
        self.http_timeout_sec: float = float(http_timeout_sec)
        self._post_fn = post_fn
        self._now_fn = now_fn

        self._session: Optional[aiohttp.ClientSession] = None
        self._lock: Optional[asyncio.Lock] = None
        self._heartbeat_msg_id: Optional[int] = None
        self._heartbeat_msg_ts: float = 0.0
        self._last_http_status: Optional[int] = None

    @staticmethod
    def _is_silent() -> bool:
        return os.environ.get("CASCADE_SILENT_MODE") == "1"

    def _api_url(self, method: str) -> str:
        return f"https://api.telegram.org/bot{self.token}/{method}"

    def _create_ipv4_session(self) -> aiohttp.ClientSession:
        connector = aiohttp.TCPConnector(family=socket.AF_INET, ttl_dns_cache=300, force_close=True)
        return aiohttp.ClientSession(
            connector=connector,
            timeout=aiohttp.ClientTimeout(total=self.http_timeout_sec),
        )

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is not None and not self._session.closed:
            return self._session
        if self._lock is None:
            self._lock = asyncio.Lock()
        async with self._lock:
            if self._session is None or self._session.closed:
                self._session = self._create_ipv4_session()
            return self._session

    async def aclose(self) -> None:
        if self._session is not None and not self._session.closed:
            try:
                await self._session.close()
            except Exception:
                pass
        self._session = None

    async def _post_json(self, url: str, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if self._post_fn is not None:
            self._last_http_status = 200
            return await self._post_fn(url, payload)
        try:
            session = await self._get_session()
            async with session.post(url, json=payload) as resp:
                self._last_http_status = resp.status
                if resp.status == 200:
                    data = await resp.json()
                    return data if isinstance(data, dict) else {"ok": True}
                err = await resp.text()
                self.logger.warning(f"[TG] HTTP {resp.status}: {err[:200]}")
                return None
        except Exception as exc:
            self._last_http_status = None
            self.logger.warning(f"[TG] Request error: {exc}")
            await self.aclose()
            return None

    async def send_message(
        self,
        chat_id: Union[int, str],
        text: str,
        parse_mode: str = "HTML",
        disable_notification: bool = False,
    ) -> Optional[int]:
        if self._is_silent() or not self.token:
            return None
        payload: Dict[str, Any] = {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": parse_mode,
            "disable_notification": bool(disable_notification),
        }
        res = await self._post_json(self._api_url("sendMessage"), payload)
        if not res:
            return None
        msg = res.get("result")
        if isinstance(msg, dict) and "message_id" in msg:
            return int(msg["message_id"])
        return 1

    async def send_alert(self, text: str, *, disable_notification: bool = False) -> None:
        if self._is_silent() or not self.token or not self.chat_ids:
            return
        for cid in self.chat_ids:
            await self.send_message(cid, text, disable_notification=disable_notification)

    async def send_or_update_heartbeat(
        self,
        bot_name: str,
        autodelete_sec: float,
        status_line: str,
    ) -> bool:
        """Edits existing silent Heartbeat in place and recreates it every autodelete_sec."""
        if self._is_silent() or not self.token or not self.chat_ids:
            return False
        chat_id = self.chat_ids[0]
        now = self._now_fn()
        utc_now = datetime.fromtimestamp(now, tz=timezone.utc)
        msg_text = "\n".join(
            [
                f"🟢 <b>{utc_now.strftime('%Y-%m-%d')}</b> | <b>{bot_name}</b>",
                status_line,
                f"🕒 <code>{utc_now.strftime('%H:%M:%S UTC')}</code>",
            ]
        )

        if self._heartbeat_msg_id is not None and (now - self._heartbeat_msg_ts) >= autodelete_sec:
            await self._post_json(
                self._api_url("deleteMessage"),
                {"chat_id": chat_id, "message_id": self._heartbeat_msg_id},
            )
            self._heartbeat_msg_id = None

        if self._heartbeat_msg_id is not None:
            edited = await self._post_json(
                self._api_url("editMessageText"),
                {
                    "chat_id": chat_id,
                    "message_id": self._heartbeat_msg_id,
                    "text": msg_text,
                    "parse_mode": "HTML",
                },
            )
            if edited is not None:
                return True
            if self._last_http_status == 429:
                return False
            self._heartbeat_msg_id = None

        msg_id = await self.send_message(chat_id, msg_text, disable_notification=True)
        if msg_id is not None:
            self._heartbeat_msg_id = msg_id
            self._heartbeat_msg_ts = now
            return True
        return False
