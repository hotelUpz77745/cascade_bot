# ============================================================
# FILE: API/BINANCE/rest_client.py
# ROLE: Signed Binance USD-M Futures REST client (HEDGE mode, ISOLATED margin, dry_run guard)
# ============================================================

from __future__ import annotations

import asyncio
import hashlib
import hmac
import time
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from typing import Any, Dict, Optional
from urllib.parse import urlencode

import aiohttp

from API.BINANCE.validator import APIResponse, OrderValidator
from c_log import UnifiedLogger
from CORE.models import SymbolSpec


class BinanceFuturesRestClient:
    """
    Production-ready signed Binance USD-M Futures REST client (a priori HEDGE mode):
    - HMAC-SHA256 signing + recvWindow;
    - enforces dualSidePosition=true (HEDGE mode) and sends positionSide=LONG|SHORT (never reduceOnly);
    - directional tick/lot quantization (ROUND_CEILING for BUY, ROUND_FLOOR for SELL/QTY);
    - explicit dry_run safety lock preventing accidental live orders.
    """

    def __init__(
        self,
        binance_cfg: Dict[str, Any],
        api_key: Optional[str],
        api_secret: Optional[str],
    ):
        self.base_url: str = str(binance_cfg["futures_rest_url"]).rstrip("/")
        self.position_mode: str = str(binance_cfg["position_mode"]).upper().strip()
        self.req_timeout_sec: float = float(binance_cfg["req_timeout_sec"])
        self.api_rate_limit_sec: float = float(binance_cfg["api_rate_limit_sec"])
        self.recv_window_ms: int = int(binance_cfg["recv_window_ms"])
        self.dry_run: bool = bool(binance_cfg["dry_run"])
        self.qty_zero_epsilon: float = float(binance_cfg["qty_zero_epsilon"])
        self.api_key: Optional[str] = api_key
        self.api_secret: Optional[str] = api_secret

        self.logger = UnifiedLogger("BinanceFuturesREST")
        self.validator = OrderValidator(self.logger)
        self._session: Optional[aiohttp.ClientSession] = None
        self._rate_lock = asyncio.Lock()
        self._last_req_mono: float = 0.0

    @staticmethod
    def quantize_price(price: float, spec: SymbolSpec, *, is_buy: bool) -> float:
        """BUY rounds up (ceiling) to guarantee fill; SELL rounds down (floor)."""
        d_price = Decimal(str(price))
        d_tick = Decimal(str(spec.tick_size))
        rounding = ROUND_CEILING if is_buy else ROUND_FLOOR
        quantized = (d_price / d_tick).to_integral_value(rounding=rounding) * d_tick
        return float(quantized)

    def quantize_qty(self, qty: float, spec: SymbolSpec) -> float:
        """Quantizes order quantity strictly down (ROUND_FLOOR) with epsilon guard."""
        if qty <= 0.0:
            return 0.0
        d_qty = Decimal(str(qty + self.qty_zero_epsilon))
        d_step = Decimal(str(spec.step_size))
        quantized = (d_qty / d_step).to_integral_value(rounding=ROUND_FLOOR) * d_step
        res = float(quantized)
        return res if res >= spec.min_qty else 0.0

    def sign_params(self, params: Dict[str, Any], timestamp_ms: Optional[int] = None) -> str:
        if not self.api_secret:
            raise RuntimeError("BINANCE_API_SECRET is not configured in .env")
        signed = dict(params)
        signed["recvWindow"] = self.recv_window_ms
        signed["timestamp"] = int(timestamp_ms if timestamp_ms is not None else time.time() * 1000)
        query = urlencode(signed)
        sig = hmac.new(self.api_secret.encode("utf-8"), query.encode("utf-8"), hashlib.sha256).hexdigest()
        return f"{query}&signature={sig}"

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(total=self.req_timeout_sec)
            self._session = aiohttp.ClientSession(timeout=timeout)
        return self._session

    async def aclose(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def _signed_request(self, method: str, path: str, params: Dict[str, Any]) -> APIResponse:
        if not self.api_key or not self.api_secret:
            return APIResponse(success=False, error_code=-1, error_msg="MISSING_API_CREDENTIALS")

        async with self._rate_lock:
            elapsed = time.monotonic() - self._last_req_mono
            if elapsed < self.api_rate_limit_sec:
                await asyncio.sleep(self.api_rate_limit_sec - elapsed)
            self._last_req_mono = time.monotonic()

        query_with_sig = self.sign_params(params)
        url = f"{self.base_url}{path}?{query_with_sig}"
        headers = {"X-MBX-APIKEY": self.api_key}

        try:
            session = await self._get_session()
            async with session.request(method.upper(), url, headers=headers) as resp:
                status = resp.status
                raw_text = await resp.text()
                try:
                    data = await resp.json()
                except Exception:
                    data = raw_text

                if status != 200:
                    err_code = data.get("code") if isinstance(data, dict) else status
                    err_msg = data.get("msg") if isinstance(data, dict) else raw_text[:250]
                    return APIResponse(
                        success=False,
                        data=data,
                        error_code=int(err_code) if err_code is not None else status,
                        error_msg=str(err_msg),
                        meta={"http_status": status, "path": path},
                    )
                return APIResponse(success=True, data=data, meta={"http_status": status, "path": path})
        except asyncio.TimeoutError:
            return APIResponse(success=False, error_code=-1, error_msg="TIMEOUT", meta={"path": path})
        except Exception as exc:
            return APIResponse(success=False, error_code=-1, error_msg=str(exc), meta={"path": path})

    async def set_position_mode_hedge(self) -> APIResponse:
        """Enables Binance Futures HEDGE (dual-side) position mode on the account."""
        params = {"dualSidePosition": "true"}
        if self.dry_run:
            self.logger.info(f"[DRY_RUN] set_position_mode_hedge {params}")
            return APIResponse(success=True, data={"msg": "DRY_RUN_HEDGE_OK"})
        res = await self._signed_request("POST", "/fapi/v1/positionSide/dual", params)
        # -4059 = No need to change position side (already in Hedge Mode)
        if not res.success and res.error_code == -4059:
            return APIResponse(success=True, data={"msg": "ALREADY_HEDGE"})
        return res

    async def set_isolated_margin(self, symbol: str) -> APIResponse:
        params = {"symbol": symbol.upper(), "marginType": "ISOLATED"}
        if self.dry_run:
            self.logger.info(f"[DRY_RUN] set_isolated_margin {params}")
            return APIResponse(success=True, data={"msg": "DRY_RUN_OK"})
        res = await self._signed_request("POST", "/fapi/v1/marginType", params)
        # -4046 = No need to change margin type (already ISOLATED)
        if not res.success and res.error_code == -4046:
            return APIResponse(success=True, data={"msg": "ALREADY_ISOLATED"})
        return res

    async def set_leverage(self, symbol: str, leverage: int) -> APIResponse:
        params = {"symbol": symbol.upper(), "leverage": int(leverage)}
        if self.dry_run:
            self.logger.info(f"[DRY_RUN] set_leverage {params}")
            return APIResponse(success=True, data={"leverage": int(leverage)})
        return await self._signed_request("POST", "/fapi/v1/leverage", params)

    async def place_order(
        self,
        symbol: str,
        order_side: str,
        position_side: str,
        order_type: str,
        qty: float,
        price: Optional[float] = None,
    ) -> APIResponse:
        """
        Places a Hedge-Mode order (positionSide='LONG'|'SHORT').
        Note: Binance strictly forbids reduceOnly in Hedge Mode (-1106), so positionSide
        together with order_side uniquely determines open vs close.
        """
        pos_side_u = position_side.upper().strip()
        if pos_side_u not in ("LONG", "SHORT"):
            return APIResponse(success=False, error_code=-1, error_msg=f"INVALID_POSITION_SIDE:{pos_side_u}")

        params: Dict[str, Any] = {
            "symbol": symbol.upper(),
            "side": order_side.upper(),
            "positionSide": pos_side_u,
            "quantity": f"{qty:.12f}".rstrip("0").rstrip("."),
        }

        ot_u = order_type.upper()
        if ot_u == "MARKET":
            params["type"] = "MARKET"
        elif ot_u == "POST_ONLY_LIMIT":
            if price is None:
                return APIResponse(success=False, error_code=-1, error_msg="LIMIT_PRICE_REQUIRED")
            params["type"] = "LIMIT"
            params["timeInForce"] = "GTX"
            params["price"] = f"{price:.12f}".rstrip("0").rstrip(".")
        elif ot_u == "LIMIT_IOC":
            if price is None:
                return APIResponse(success=False, error_code=-1, error_msg="LIMIT_PRICE_REQUIRED")
            params["type"] = "LIMIT"
            params["timeInForce"] = "IOC"
            params["price"] = f"{price:.12f}".rstrip("0").rstrip(".")
        else:
            return APIResponse(success=False, error_code=-1, error_msg=f"UNSUPPORTED_ORDER_TYPE:{ot_u}")

        if self.dry_run:
            self.logger.info(f"[DRY_RUN] place_order {params}")
            return APIResponse(
                success=True,
                data={
                    "orderId": int(time.time() * 1000),
                    "symbol": symbol.upper(),
                    "positionSide": pos_side_u,
                    "status": "FILLED" if ot_u in ("MARKET", "LIMIT_IOC") else "NEW",
                    "executedQty": str(qty) if ot_u in ("MARKET", "LIMIT_IOC") else "0",
                    "avgPrice": str(price if price is not None else 0.0),
                },
            )
        raw = await self._signed_request("POST", "/fapi/v1/order", params)
        return self.validator.validate_order_create(raw, order_type=ot_u)

    async def cancel_order(self, symbol: str, order_id: str) -> APIResponse:
        params = {"symbol": symbol.upper(), "orderId": order_id}
        if self.dry_run:
            self.logger.info(f"[DRY_RUN] cancel_order {params}")
            return APIResponse(success=True, data={"status": "CANCELED", "orderId": order_id})
        raw = await self._signed_request("DELETE", "/fapi/v1/order", params)
        return self.validator.validate_order_cancel(raw)

    async def get_open_positions(self) -> APIResponse:
        if self.dry_run:
            return APIResponse(success=True, data=[])
        return await self._signed_request("GET", "/fapi/v2/positionRisk", {})

    async def get_usdt_balance(self) -> Optional[float]:
        if self.dry_run:
            return None
        res = await self._signed_request("GET", "/fapi/v2/balance", {})
        if not res.success or not isinstance(res.data, list):
            return None
        for item in res.data:
            if isinstance(item, dict) and str(item.get("asset") or "").upper() == "USDT":
                return float(item.get("balance") or 0.0)
        return None
