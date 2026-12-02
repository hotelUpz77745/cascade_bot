# ============================================================
# FILE: API/BINANCE/ws_depth_stream.py
# ROLE: Chunked Binance USD-M Futures L2 orderbook WebSocket stream (depth10@100ms)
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
from CORE.models import DepthSnapshot, PriceLevel

DepthCallback = Callable[[DepthSnapshot], Awaitable[None]]


class FuturesDepthStream:
    """
    Multiplexed Binance USD-M Futures L2 orderbook stream (adapted from ProdSpread).
    Splits large symbol universes into chunks (ws_chunk_size) with auto-reconnect backoff.
    """

    def __init__(self, symbols: Iterable[str], binance_cfg: Dict[str, Any]):
        self.symbols: List[str] = [s.upper().strip() for s in symbols if isinstance(s, str) and s.strip()]
        if not self.symbols:
            raise ValueError("FuturesDepthStream requires a non-empty symbol list")

        self.ws_base: str = str(binance_cfg["futures_ws_public_url"]).rstrip("/")
        self.chunk_size: int = max(1, int(binance_cfg["ws_chunk_size"]))
        self.ping_sec: float = float(binance_cfg["ws_ping_sec"])
        self.reconnect_min_sec: float = float(binance_cfg["ws_reconnect_min_sec"])
        self.reconnect_max_sec: float = float(binance_cfg["ws_reconnect_max_sec"])
        self.depth_levels: int = int(binance_cfg["depth_levels"])
        self.depth_speed_ms: int = int(binance_cfg["depth_speed_ms"])

        self.logger = UnifiedLogger("FuturesDepthWS")
        self._stop = asyncio.Event()
        self._tasks: List[asyncio.Task[Any]] = []
        self._session: Optional[aiohttp.ClientSession] = None

    def _chunks(self) -> List[List[str]]:
        return [self.symbols[i : i + self.chunk_size] for i in range(0, len(self.symbols), self.chunk_size)]

    def make_url(self, chunk: List[str]) -> str:
        streams = "/".join(f"{s.lower()}@depth{self.depth_levels}@{self.depth_speed_ms}ms" for s in chunk)
        return f"{self.ws_base}/stream?streams={streams}"

    @staticmethod
    def _parse_levels(raw_levels: Any) -> List[PriceLevel]:
        out: List[PriceLevel] = []
        if not isinstance(raw_levels, list):
            return out
        for item in raw_levels:
            if not isinstance(item, (list, tuple)) or len(item) < 2:
                continue
            try:
                price = float(item[0])
                qty = float(item[1])
                if price > 0.0 and qty > 0.0:
                    out.append((price, qty))
            except (TypeError, ValueError):
                continue
        return out

    @classmethod
    def parse_message(cls, payload: Dict[str, Any]) -> Optional[DepthSnapshot]:
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            return None
        sym = data.get("s")
        if not sym:
            return None
        bids = cls._parse_levels(data.get("b"))
        asks = cls._parse_levels(data.get("a"))
        if not bids or not asks:
            return None
        ts_raw = data.get("E")
        event_ms = int(ts_raw) if ts_raw is not None else int(time.time() * 1000)
        return DepthSnapshot(symbol=str(sym).upper(), bids=bids, asks=asks, event_time_ms=event_ms)

    async def _run_chunk(self, chunk: List[str], on_depth: DepthCallback) -> None:
        url = self.make_url(chunk)
        backoff = self.reconnect_min_sec
        while not self._stop.is_set():
            try:
                if self._session is None or self._session.closed:
                    self._session = aiohttp.ClientSession()
                async with self._session.ws_connect(url, heartbeat=self.ping_sec) as ws:
                    self.logger.info(f"[DEPTH_WS] Connected chunk ({len(chunk)} symbols)")
                    backoff = self.reconnect_min_sec
                    async for msg in ws:
                        if self._stop.is_set():
                            break
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            snap = self.parse_message(json.loads(msg.data))
                            if snap is not None:
                                await on_depth(snap)
                        elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.logger.warning(f"[DEPTH_WS] Chunk error ({len(chunk)} syms): {exc}")

            if self._stop.is_set():
                break
            sleep_sec = min(self.reconnect_max_sec, backoff) * random.uniform(0.85, 1.15)
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=sleep_sec)
            backoff = min(self.reconnect_max_sec, backoff * 2.0)

    def start(self, on_depth: DepthCallback) -> None:
        self._stop.clear()
        for chunk in self._chunks():
            self._tasks.append(asyncio.create_task(self._run_chunk(chunk, on_depth)))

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
