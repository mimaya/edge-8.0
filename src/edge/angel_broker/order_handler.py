# edge/angel_broker/order_handler.py
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

from edge.angel_broker.instrument_provider import InstrumentProvider
from edge.angel_broker.session import AngelSession
from edge.core.models import (
    CreateOrderRequest,
    ModifyOrderRequest,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    OrderVariety,
    ProductType,
    TimeInForce,
)
from edge.core.utils import IST, parse_iso_datetime

logger = logging.getLogger("angel.order_handler")


class AngelOrderHandler:
    """
    Handles order execution, modifications, cancellations, and order-state 
    lookups via Angel One SmartAPI.
    """

    MAX_ORDER_TAG_LEN = 19
    AUTH_FAILURE_CODES = {"AG8001", "AB1010", "AB8050", "AB8051"}

    STATUS_MAP: dict[str, OrderStatus] = {
        "COMPLETE": OrderStatus.COMPLETE,
        "OPEN": OrderStatus.OPEN,
        "OPEN PENDING": OrderStatus.OPEN_PENDING,
        "MODIFIED": OrderStatus.MODIFIED,
        "CANCELLED": OrderStatus.CANCELLED,
        "REJECTED": OrderStatus.REJECTED,
        "TRIGGER PENDING": OrderStatus.TRIGGER_PENDING,
    }

    def __init__(
        self,
        session: AngelSession,
        instrument_provider: InstrumentProvider,
    ) -> None:
        self.session = session
        self.instrument_provider = instrument_provider

    # ------------------------------------------------------------------
    # Core Network Dispatcher (Handles Threading & Auto-Relogin)
    # ------------------------------------------------------------------

    async def _execute_request(self, op_name: str, api_func: Callable[[Any], Any]) -> dict[str, Any]:
        """
        Executes a synchronous SmartAPI SDK function in a separate thread.
        Automatically catches token expiration and re-authenticates once.
        """
        for attempt in range(2):
            handle = await self.session.get_handle()
            try:
                # SmartAPI's python SDK is synchronous (uses requests.Session)
                # We wrap it in asyncio.to_thread so it doesn't freeze our event loop
                response = await asyncio.to_thread(api_func, handle)
            except Exception as exc:
                exc_str = str(exc).upper()
                if any(code in exc_str for code in self.AUTH_FAILURE_CODES) and attempt == 0:
                    logger.warning("Auth token expired during %s (%s). Re-authenticating...", op_name, exc)
                    self.session.invalidate("Token expired during API call")
                    continue
                raise

            if isinstance(response, dict):
                error_code = str(response.get("errorcode", "")).upper()
                message = str(response.get("message", "")).upper()

                # Check if the response body contains token expiration warnings
                if error_code in self.AUTH_FAILURE_CODES or "INVALID TOKEN" in message or "SESSION EXPIRED" in message:
                    if attempt == 0:
                        logger.warning("Session expired in %s response payload. Re-authenticating...", op_name)
                        self.session.invalidate("Token expired in response check")
                        continue

                # Check for general order rejections
                if not response.get("status", False):
                    err_msg = response.get("message") or response.get("errorcode") or f"{op_name} rejected"
                    logger.error("SmartAPI error in %s: %s (code: %s)", op_name, err_msg, error_code)
                    raise RuntimeError(f"SmartAPI rejected {op_name}: {err_msg} [{error_code}]")

                return response

            return response or {}

        raise RuntimeError(f"Failed to execute {op_name} after auth re-attempt.")
    
    # ------------------------------------------------------------------
    # Data Sanitation & Normalization Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _normalize_tick(price: float | None, tick_size: float | None = 0.05) -> float | None:
        """
        Aligns price to the instrument's minimum tick size using Decimal arithmetic 
        to prevent IEEE-754 floating-point inaccuracies.
        """
        if price is None or price <= 0:
            return price
        try:
            step = Decimal(str(tick_size or 0.05))
            if step <= 0:
                return float(price)
            raw = Decimal(str(price))
            normalized = (raw / step).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * step
            return float(normalized.quantize(Decimal("0.01")))
        except (InvalidOperation, TypeError, ValueError):
            return float(price)

    @classmethod
    def _sanitize_tag(cls, tag: str) -> str:
        """
        Clamps order tags to 19 characters and strips non-alphanumeric characters 
        as required by SmartAPI.
        """
        clean = "".join(c for c in tag if c.isalnum() or c in ":-_")
        return clean[: cls.MAX_ORDER_TAG_LEN]

    @staticmethod
    def _extract_order_id(response: dict[str, Any]) -> str:
        data = response.get("data")
        if isinstance(data, dict):
            return str(data.get("orderid", "")).strip()
        if isinstance(data, str):
            return data.strip()
        return ""
    
    # ------------------------------------------------------------------
    # Order Mutations
    # ------------------------------------------------------------------

    async def place_order(self, request: CreateOrderRequest) -> str:
        """
        Submits an order to Angel One.
        Returns the assigned broker order_id string.
        """
        # 1. Lookup instrument to get exchange token and symbol
        instrument = self.instrument_provider.get_by_exchange_symbol(request.exchange, request.symbol)
        if instrument is None:
            raise ValueError(f"Instrument not found for {request.exchange}:{request.symbol}")

        # 2. Normalize price & trigger price to tick size
        normalized_price = self._normalize_tick(request.price, getattr(instrument, "tick_size", 0.05))
        normalized_trigger = self._normalize_tick(request.trigger_price, getattr(instrument, "tick_size", 0.05))

        # 3. Construct SmartAPI all-lowercase payload
        payload: dict[str, Any] = {
            "variety": request.variety.value,
            "tradingsymbol": instrument.symbol,
            "symboltoken": str(instrument.token),
            "transactiontype": request.side.value,
            "exchange": request.exchange.upper(),
            "ordertype": request.order_type.value,
            "producttype": request.product_type.value,
            "duration": request.time_in_force.value,
            "quantity": str(int(request.quantity)),
            "price": f"{normalized_price:.2f}" if normalized_price is not None else "0",
        }

        if normalized_trigger is not None:
            payload["triggerprice"] = f"{normalized_trigger:.2f}"

        if request.order_tag:
            payload["ordertag"] = self._sanitize_tag(request.order_tag)

        # 4. Dispatch using _execute_request
        response = await self._execute_request(
            op_name="place_order",
            api_func=lambda client: client.placeOrder(payload),
        )

        order_id = self._extract_order_id(response)
        logger.info(
            "Order submitted: ID=%s [%s %s x %s @ %s]",
            order_id,
            request.side.value,
            instrument.symbol,
            request.quantity,
            payload.get("price"),
        )
        return order_id    