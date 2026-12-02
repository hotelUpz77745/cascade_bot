# ============================================================
# FILE: API/BINANCE/ws_flow_stream.py
# ROLE: Binance USD-M Futures aggTrade and !forceOrder@arr WebSocket streams
# ============================================================

from __future__ import annotations

import asyncio
import contextlib
import json
import random
import time
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Optional, Set

import aiohttp

from c_log import UnifiedLogger
from CORE.models import AggTrade, LiquidationEvent

AggTradeCallback = Callable[[AggTrade], Awaitable[None]]
LiquidationCallback = Callable[[LiquidationEvent], Awaitable[None]]


class FuturesAggTradeStream:
    """Chunked Binance USD-M Futures <symbol>@aggTrade stream for aggressive order flow."""

    def __init__(self, symbols: Iterable[str], binance_cfg: Dict[str, Any]):
        self.symbols: List[str] = [s.upper().strip() for s in symbols if isinstance(s, str) and s.strip()]
        if not self.symbols:
            raise ValueError("FuturesAggTradeStream requires a non-empty symbol list")

        self.ws_base: str = str(binance_cfg["futures_ws_market_url"]).rstrip("/")
        self.chunk_size: int = max(1, int(binance_cfg["ws_chunk_size"]))
        self.ping_sec: float = float(binance_cfg["ws_ping_sec"])
        self.reconnect_min_sec: float = float(binance_cfg["ws_reconnect_min_sec"])
        self.reconnect_max_sec: float = float(binance_cfg["ws_reconnect_max_sec"])

        self.logger = UnifiedLogger("FuturesAggTradeWS")
        self._stop = asyncio.Event()
        self._tasks: List[asyncio.Task[Any]] = []
        self._session: Optional[aiohttp.ClientSession] = None

    def make_url(self, chunk: List[str]) -> str:
        streams = "/".join(f"{s.lower()}@aggTrade" for s in chunk)
        return f"{self.ws_base}/stream?streams={streams}"

    @staticmethod
    def parse_message(payload: Dict[str, Any]) -> Optional[AggTrade]:
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            return None
        sym = data.get("s")
        if not sym:
            return None
        try:
            price = float(data["p"])
            qty = float(data["q"])
            if price <= 0.0 or qty <= 0.0:
                return None
            ts_raw = data.get("T") if data.get("T") is not None else data.get("E")
            event_ms = int(ts_raw) if ts_raw is not None else int(time.time() * 1000)
            is_buyer_maker = bool(data["m"])
        except (KeyError, TypeError, ValueError):
            return None

        return AggTrade(
            symbol=str(sym).upper(),
            price=price,
            qty=qty,
            notional_usd=price * qty,
            is_buyer_maker=is_buyer_maker,
            event_time_ms=event_ms,
        )

    async def _run_chunk(self, chunk: List[str], on_trade: AggTradeCallback) -> None:
        url = self.make_url(chunk)
        backoff = self.reconnect_min_sec
        while not self._stop.is_set():
            try:
                if self._session is None or self._session.closed:
                    self._session = aiohttp.ClientSession()
                async with self._session.ws_connect(url, heartbeat=self.ping_sec) as ws:
                    self.logger.info(f"[AGGTRADE_WS] Connected chunk ({len(chunk)} symbols)")
                    backoff = self.reconnect_min_sec
                    async for msg in ws:
                        if self._stop.is_set():
                            break
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            trade = self.parse_message(json.loads(msg.data))
                            if trade is not None:
                                await on_trade(trade)
                        elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.logger.warning(f"[AGGTRADE_WS] Chunk error ({len(chunk)} syms): {exc}")

            if self._stop.is_set():
                break
            sleep_sec = min(self.reconnect_max_sec, backoff) * random.uniform(0.85, 1.15)
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=sleep_sec)
            backoff = min(self.reconnect_max_sec, backoff * 2.0)

    def start(self, on_trade: AggTradeCallback) -> None:
        self._stop.clear()
        chunks = [self.symbols[i : i + self.chunk_size] for i in range(0, len(self.symbols), self.chunk_size)]
        for chunk in chunks:
            self._tasks.append(asyncio.create_task(self._run_chunk(chunk, on_trade)))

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


class FuturesLiquidationStream:
    """Single multiplexed stream (!forceOrder@arr) filtering forced liquidations for tracked symbols."""

    def __init__(self, symbols: Iterable[str], binance_cfg: Dict[str, Any]):
        self.tracked_symbols: Set[str] = {s.upper().strip() for s in symbols if isinstance(s, str) and s.strip()}
        self.ws_base: str = str(binance_cfg["futures_ws_market_url"]).rstrip("/")
        self.ping_sec: float = float(binance_cfg["ws_ping_sec"])
        self.reconnect_min_sec: float = float(binance_cfg["ws_reconnect_min_sec"])
        self.reconnect_max_sec: float = float(binance_cfg["ws_reconnect_max_sec"])

        self.logger = UnifiedLogger("FuturesLiqWS")
        self._stop = asyncio.Event()
        self._task: Optional[asyncio.Task[Any]] = None
        self._session: Optional[aiohttp.ClientSession] = None

    def make_url(self) -> str:
        return f"{self.ws_base}/ws/!forceOrder@arr"

    @staticmethod
    def parse_message(payload: Dict[str, Any]) -> Optional[LiquidationEvent]:
        if not isinstance(payload, dict):
            return None
        inner = payload.get("data") if isinstance(payload.get("data"), dict) else payload
        order = inner.get("o")
        if not isinstance(order, dict):
            return None
        sym = order.get("s")
        side = order.get("S")
        if not sym or not side:
            return None
        try:
            price = float(order.get("ap") or order.get("p") or 0.0)
            qty = float(order.get("z") or order.get("l") or order.get("q") or 0.0)
            if price <= 0.0 or qty <= 0.0:
                return None
            ts_raw = order.get("T") if order.get("T") is not None else inner.get("E")
            event_ms = int(ts_raw) if ts_raw is not None else int(time.time() * 1000)
        except (TypeError, ValueError):
            return None

        return LiquidationEvent(
            symbol=str(sym).upper(),
            side=str(side).upper(),
            price=price,
            qty=qty,
            notional_usd=price * qty,
            event_time_ms=event_ms,
        )

    async def _run(self, on_liq: LiquidationCallback) -> None:
        url = self.make_url()
        backoff = self.reconnect_min_sec
        while not self._stop.is_set():
            try:
                if self._session is None or self._session.closed:
                    self._session = aiohttp.ClientSession()
                async with self._session.ws_connect(url, heartbeat=self.ping_sec) as ws:
                    self.logger.info(f"[LIQ_WS] Connected !forceOrder@arr ({len(self.tracked_symbols)} tracked)")
                    backoff = self.reconnect_min_sec
                    async for msg in ws:
                        if self._stop.is_set():
                            break
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            event = self.parse_message(json.loads(msg.data))
                            if event is not None and (
                                not self.tracked_symbols or event.symbol in self.tracked_symbols
                            ):
                                await on_liq(event)
                        elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.logger.warning(f"[LIQ_WS] Stream error: {exc}")

            if self._stop.is_set():
                break
            sleep_sec = min(self.reconnect_max_sec, backoff) * random.uniform(0.85, 1.15)
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=sleep_sec)
            backoff = min(self.reconnect_max_sec, backoff * 2.0)

    def start(self, on_liq: LiquidationCallback) -> None:
        self._stop.clear()
        self._task = asyncio.create_task(self._run(on_liq))

    async def aclose(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self._task, timeout=2.0)
            self._task = None
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None
