# ============================================================
# FILE: API/BINANCE/public.py
# ROLE: Public REST client for Binance USD-M Futures and Spot market metadata
# ============================================================

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional

import aiohttp

from c_log import UnifiedLogger

VALID_SYMBOL_REGEX = re.compile(r"^[A-Za-z0-9]+$")


def is_valid_symbol(symbol: Any) -> bool:
    """Accepts strictly Latin alphanumeric tickers (rejects malformed/non-ASCII symbols)."""
    return isinstance(symbol, str) and VALID_SYMBOL_REGEX.fullmatch(symbol) is not None


class BinancePublicClient:
    """Async public REST wrapper for Binance Futures and Spot discovery endpoints."""

    def __init__(self, binance_cfg: Dict[str, Any]):
        self.futures_rest_url: str = str(binance_cfg["futures_rest_url"]).rstrip("/")
        self.spot_rest_url: str = str(binance_cfg["spot_rest_url"]).rstrip("/")
        self.req_timeout_sec: float = float(binance_cfg["req_timeout_sec"])
        self.logger = UnifiedLogger("BinancePublic")

    async def _get_json(self, url: str, params: Optional[Dict[str, Any]] = None) -> Optional[Any]:
        timeout = aiohttp.ClientTimeout(total=self.req_timeout_sec)
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(url, params=params) as resp:
                    if resp.status != 200:
                        self.logger.warning(f"[PUBLIC] HTTP {resp.status} for {url}")
                        return None
                    return await resp.json()
        except Exception as exc:
            self.logger.warning(f"[PUBLIC] GET failed for {url}: {exc}")
            return None

    async def get_futures_exchange_info(self) -> Optional[List[Dict[str, Any]]]:
        data = await self._get_json(f"{self.futures_rest_url}/fapi/v1/exchangeInfo")
        if not isinstance(data, dict) or not isinstance(data.get("symbols"), list):
            return None
        return [
            item for item in data["symbols"]
            if isinstance(item, dict) and is_valid_symbol(item.get("symbol"))
        ]

    async def get_spot_exchange_info(self) -> Optional[List[Dict[str, Any]]]:
        data = await self._get_json(f"{self.spot_rest_url}/api/v3/exchangeInfo")
        if not isinstance(data, dict) or not isinstance(data.get("symbols"), list):
            return None
        return [
            item for item in data["symbols"]
            if isinstance(item, dict) and is_valid_symbol(item.get("symbol"))
        ]

    async def get_futures_24h_tickers(self) -> Optional[List[Dict[str, Any]]]:
        data = await self._get_json(f"{self.futures_rest_url}/fapi/v1/ticker/24hr")
        if not isinstance(data, list):
            return None
        return [
            item for item in data
            if isinstance(item, dict) and is_valid_symbol(item.get("symbol"))
        ]

    async def get_futures_price(self, symbol: str) -> Optional[float]:
        data = await self._get_json(
            f"{self.futures_rest_url}/fapi/v1/ticker/price",
            params={"symbol": symbol.upper().strip()},
        )
        if isinstance(data, dict) and data.get("price") is not None:
            try:
                return float(data["price"])
            except (TypeError, ValueError):
                return None
        return None
