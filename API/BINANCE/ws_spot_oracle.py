# ============================================================
# FILE: API/BINANCE/ws_spot_oracle.py
# ROLE: Chunked Binance Spot @bookTicker WebSocket stream acting as price Oracle
# ============================================================

from __future__ import annotations

import asyncio
import contextlib
import json
import random
import time
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Optional

import aiohttp

from c_log import UnifiedLogger
from CORE.models import SpotTick

SpotCallback = Callable[[SpotTick], Awaitable[None]]


class SpotOracleStream:
    """
    Streams Binance Spot best bid/ask (<symbol>@bookTicker) on the same exchange region
    to provide a low-desync fair-value anchor against Futures liquidation cascades.
    """

    def __init__(self, symbols: Iterable[str], binance_cfg: Dict[str, Any]):
        self.symbols: List[str] = [s.upper().strip() for s in symbols if isinstance(s, str) and s.strip()]
        if not self.symbols:
            raise ValueError("SpotOracleStream requires a non-empty symbol list")

        self.ws_base: str = str(binance_cfg["spot_ws_url"]).rstrip("/")
        self.chunk_size: int = max(1, int(binance_cfg["ws_chunk_size"]))
        self.ping_sec: float = float(binance_cfg["ws_ping_sec"])
        self.reconnect_min_sec: float = float(binance_cfg["ws_reconnect_min_sec"])
        self.reconnect_max_sec: float = float(binance_cfg["ws_reconnect_max_sec"])

        self.logger = UnifiedLogger("SpotOracleWS")
        self._stop = asyncio.Event()
        self._tasks: List[asyncio.Task[Any]] = []
        self._session: Optional[aiohttp.ClientSession] = None

    def make_url(self, chunk: List[str]) -> str:
        streams = "/".join(f"{s.lower()}@bookTicker" for s in chunk)
        return f"{self.ws_base}/stream?streams={streams}"

    @staticmethod
    def parse_message(payload: Dict[str, Any], recv_ts_ms: Optional[int] = None) -> Optional[SpotTick]:
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            return None
        sym = data.get("s")
        if not sym:
            return None
        try:
            bid = float(data["b"])
            ask = float(data["a"])
            if bid <= 0.0 or ask <= 0.0:
                return None
            ts_raw = data.get("E")
            event_ms = int(ts_raw) if ts_raw is not None else int(recv_ts_ms if recv_ts_ms is not None else time.time() * 1000)
        except (KeyError, TypeError, ValueError):
            return None
        return SpotTick(
            symbol=str(sym).upper(),
            bid=bid,
            ask=ask,
            mid=(bid + ask) * 0.5,
            event_time_ms=event_ms,
        )

    async def _run_chunk(self, chunk: List[str], on_spot: SpotCallback) -> None:
        url = self.make_url(chunk)
        backoff = self.reconnect_min_sec
        while not self._stop.is_set():
            try:
                if self._session is None or self._session.closed:
                    self._session = aiohttp.ClientSession()
                async with self._session.ws_connect(url, heartbeat=self.ping_sec) as ws:
                    self.logger.info(f"[SPOT_WS] Connected Oracle chunk ({len(chunk)} symbols)")
                    backoff = self.reconnect_min_sec
                    async for msg in ws:
                        if self._stop.is_set():
                            break
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            tick = self.parse_message(json.loads(msg.data))
                            if tick is not None:
                                await on_spot(tick)
                        elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.logger.warning(f"[SPOT_WS] Chunk error ({len(chunk)} syms): {exc}")

            if self._stop.is_set():
                break
            sleep_sec = min(self.reconnect_max_sec, backoff) * random.uniform(0.85, 1.15)
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=sleep_sec)
            backoff = min(self.reconnect_max_sec, backoff * 2.0)

    def start(self, on_spot: SpotCallback) -> None:
        self._stop.clear()
        chunks = [self.symbols[i : i + self.chunk_size] for i in range(0, len(self.symbols), self.chunk_size)]
        for chunk in chunks:
            self._tasks.append(asyncio.create_task(self._run_chunk(chunk, on_spot)))

    async def aclose(self) -> None:
        self._stop.set()
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(asyncio.gather(*self._tasks, return_exceptions=True), timeout=2.0)
        self._tasks.clear()
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None
