# ============================================================
# FILE: API/BINANCE/validator.py
# ROLE: Binance Futures API response container and order response validator
# ============================================================

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional

from c_log import UnifiedLogger


@dataclass
class APIResponse:
    """Unified envelope for all REST interactions with Binance."""

    success: bool
    data: Any = None
    error_code: Optional[int] = None
    error_msg: Optional[str] = None
    meta: Dict[str, Any] = field(default_factory=dict)


class OrderValidator:
    """Validates Binance Futures order creation and cancellation payloads (adapted from HRON_3)."""

    def __init__(self, logger: UnifiedLogger):
        self.logger = logger

    def validate_order_create(self, res: APIResponse, *, order_type: str) -> APIResponse:
        if not res.success:
            if res.error_code is not None:
                self.logger.error(f"[BINANCE] Order create error code={res.error_code} msg={res.error_msg}")
            return res

        data = res.data
        if not isinstance(data, dict):
            res.success = False
            res.error_msg = "INVALID_RESPONSE_FORMAT"
            return res

        status = str(data.get("status") or "").upper()
        executed_qty = float(data.get("executedQty") or 0.0)
        order_type_u = order_type.upper()

        if order_type_u == "MARKET":
            if status != "FILLED" or executed_qty <= 0.0:
                res.success = False
                res.error_msg = f"MARKET_NOT_FILLED (status={status}, qty={executed_qty})"
            return res

        if order_type_u == "LIMIT_IOC":
            if status in ("FILLED", "PARTIALLY_FILLED", "EXPIRED"):
                return res
            res.success = False
            res.error_msg = f"IOC_UNEXPECTED_STATUS={status}"
            return res

        if status in ("NEW", "PARTIALLY_FILLED", "FILLED"):
            return res

        res.success = False
        res.error_msg = f"ORDER_STATUS={status}"
        return res

    def validate_order_cancel(self, res: APIResponse) -> APIResponse:
        if not res.success:
            if res.error_code == -2011:
                self.logger.debug("[BINANCE] Order already canceled or unknown (-2011)")
                res.success = True
                res.error_code = None
                res.error_msg = None
            elif res.error_code is not None:
                self.logger.error(f"[BINANCE] Cancel error code={res.error_code} msg={res.error_msg}")
            return res

        data = res.data
        if isinstance(data, dict):
            status = str(data.get("status") or "").upper()
            if status in ("CANCELED", "FILLED", "EXPIRED"):
                return res
            res.success = False
            res.error_msg = f"CANCEL_UNEXPECTED_STATUS={status}"
            return res

        res.success = False
        res.error_msg = "INVALID_CANCEL_RESPONSE"
        return res
