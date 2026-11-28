from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

from edge.angel_broker.candle_provider import RequestPacer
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
    AUTH_FAILURE_CODES = {"AG8001", "AG8002", "AG8003", "AB1010", "AB1011", "AB8050", "AB8051"}
    RATE_LIMIT_CODES = {"AB1004", "AG8003"}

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
        max_rate_per_sec: float = 2.0,
        max_retries: int = 4,
    ) -> None:
        self.session = session
        self.instrument_provider = instrument_provider
        self.pacer = RequestPacer(requests_per_second=max_rate_per_sec)
        self.max_retries = max(1, int(max_retries))

    # ------------------------------------------------------------------
    # Core Network Dispatcher (Pacing, Rate-Limit Backoff & Auto-Relogin)
    # ------------------------------------------------------------------

    @staticmethod
    def _is_rate_limit_error(exc: Exception) -> bool:
        msg = str(exc).lower()
        return (
            "exceeding access rate" in msg
            or "access denied" in msg
            or "too many requests" in msg
            or "429" in msg
        )

    async def _execute_request(self, op_name: str, api_func: Callable[[Any], Any]) -> dict[str, Any]:
        """
        Executes a synchronous SmartAPI SDK function in a separate thread with
        global pacing, gateway 429 rate-limit backoff, and automatic token refresh.
        """
        backoff = 1.5
        auth_retried = False

        for attempt in range(1, self.max_retries + 1):
            await self.pacer.wait()
            handle = await self.session.get_handle()

            try:
                response = await asyncio.to_thread(api_func, handle)
            except Exception as exc:
                if self._is_rate_limit_error(exc) and attempt < self.max_retries:
                    logger.warning(
                        "Angel gateway rate-limit hit during %s (attempt %d/%d). Backing off %.2fs...",
                        op_name,
                        attempt,
                        self.max_retries,
                        backoff,
                    )
                    self.pacer.delay_next(backoff)
                    await asyncio.sleep(backoff)
                    backoff *= 2.0
                    continue

                exc_str = str(exc).upper()
                if any(code in exc_str for code in self.AUTH_FAILURE_CODES) and not auth_retried:
                    auth_retried = True
                    logger.warning("Auth token expired during %s (%s). Re-authenticating...", op_name, exc)
                    self.session.invalidate("Token expired during API call")
                    continue

                raise

            if response is None:
                raise RuntimeError(f"SmartAPI returned empty response for {op_name}")

            if isinstance(response, dict):
                error_code = str(response.get("errorcode") or response.get("errorCode") or "").upper()
                message = str(response.get("message") or response.get("errorMessage") or "").upper()

                if (
                    error_code in self.RATE_LIMIT_CODES
                    or "RATE" in message
                    or "LIMIT" in message
                ) and attempt < self.max_retries:
                    logger.warning(
                        "SmartAPI rate-limit payload during %s (attempt %d/%d). Backing off %.2fs...",
                        op_name,
                        attempt,
                        self.max_retries,
                        backoff,
                    )
                    self.pacer.delay_next(backoff)
                    await asyncio.sleep(backoff)
                    backoff *= 2.0
                    continue

                if (
                    error_code in self.AUTH_FAILURE_CODES
                    or "INVALID TOKEN" in message
                    or "SESSION EXPIRED" in message
                ):
                    if not auth_retried:
                        auth_retried = True
                        logger.warning("Session expired in %s response payload. Re-authenticating...", op_name)
                        self.session.invalidate("Token expired in response check")
                        continue

                is_ok = response.get("status") is True or response.get("success") is True
                if not is_ok:
                    err_msg = response.get("message") or error_code or f"{op_name} rejected"
                    logger.error("SmartAPI error in %s: %s (code: %s)", op_name, err_msg, error_code)
                    raise RuntimeError(f"SmartAPI rejected {op_name}: {err_msg} [{error_code}]")

                return response

            return {"data": response}

        raise RuntimeError(f"Failed to execute {op_name} after {self.max_retries} attempts.")

    # ------------------------------------------------------------------
    # Data Sanitation & Normalization Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _normalize_tick(price: float | None, tick_size: float | None = 0.05) -> float | None:
        """Aligns price to the instrument's minimum tick size using Decimal arithmetic."""
        if price is None or price <= 0:
            return price
        try:
            step = Decimal(str(tick_size or 0.05)).normalize()
            if step <= 0:
                return float(price)
            raw = Decimal(str(price))
            normalized = (raw / step).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * step
            return float(normalized.quantize(step))
        except (InvalidOperation, TypeError, ValueError):
            return float(price)

    @staticmethod
    def _format_price(price: float | None, tick_size: float | None = 0.05) -> str:
        """Formats a tick-normalized price to match the instrument's decimal precision."""
        if price is None or price <= 0:
            return "0"
        step = Decimal(str(tick_size or 0.05)).normalize()
        decimals = max(2, -step.as_tuple().exponent)
        return f"{price:.{decimals}f}"

    @classmethod
    def _sanitize_tag(cls, tag: str) -> str:
        """Clamps order tags to 19 characters and strips unsupported characters."""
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
        """Submits an order to Angel One using placeOrderFullResponse and returns the order_id."""
        instrument = self.instrument_provider.get_by_exchange_symbol(request.exchange, request.symbol)
        if instrument is None:
            raise ValueError(f"Instrument not found for {request.exchange}:{request.symbol}")

        tick_size = getattr(instrument, "tick_size", 0.05)
        normalized_price = self._normalize_tick(request.price, tick_size)
        normalized_trigger = self._normalize_tick(request.trigger_price, tick_size)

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
            "price": self._format_price(normalized_price, tick_size),
        }

        if normalized_trigger is not None:
            payload["triggerprice"] = self._format_price(normalized_trigger, tick_size)

        if request.order_tag:
            payload["ordertag"] = self._sanitize_tag(request.order_tag)

        response = await self._execute_request(
            op_name="place_order",
            api_func=lambda client: client.placeOrderFullResponse(payload),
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

    async def modify_order(self, request: ModifyOrderRequest) -> str:
        """Modifies an active open or trigger-pending order."""
        instrument = self.instrument_provider.get_by_exchange_symbol(request.exchange, request.symbol)
        if instrument is None:
            raise ValueError(f"Instrument not found for {request.exchange}:{request.symbol}")

        # SmartAPI requires ordertype, producttype, quantity, and price on modifyOrder;
        # backfill any omitted fields from the current order in the order book.
        existing: Order | None = None
        if (
            request.order_type is None
            or request.product_type is None
            or request.quantity is None
            or request.price is None
        ):
            existing = await self.get_order(request.order_id)

        resolved_order_type = request.order_type or (existing.order_type if existing else None)
        if resolved_order_type is None:
            raise ValueError(f"order_type is required to modify order {request.order_id}")

        resolved_product_type = (
            request.product_type
            or (existing.product_type if existing else None)
            or ProductType.INTRADAY
        )
        resolved_tif = (
            request.time_in_force
            or (existing.time_in_force if existing else None)
            or TimeInForce.DAY
        )

        resolved_qty = request.quantity if request.quantity is not None else (existing.quantity if existing else None)
        if resolved_qty is None:
            raise ValueError(f"quantity is required to modify order {request.order_id}")

        raw_price = request.price if request.price is not None else (existing.price if existing else 0.0)
        raw_trigger = (
            request.trigger_price
            if request.trigger_price is not None
            else (existing.trigger_price if existing else None)
        )

        tick_size = getattr(instrument, "tick_size", 0.05)
        normalized_price = self._normalize_tick(raw_price, tick_size)
        normalized_trigger = self._normalize_tick(raw_trigger, tick_size)

        payload: dict[str, Any] = {
            "variety": request.variety.value,
            "orderid": str(request.order_id),
            "tradingsymbol": instrument.symbol,
            "symboltoken": str(instrument.token),
            "exchange": request.exchange.upper(),
            "ordertype": resolved_order_type.value,
            "producttype": resolved_product_type.value,
            "duration": resolved_tif.value,
            "quantity": str(int(resolved_qty)),
            "price": self._format_price(normalized_price, tick_size),
        }

        if normalized_trigger is not None and normalized_trigger > 0:
            payload["triggerprice"] = self._format_price(normalized_trigger, tick_size)

        response = await self._execute_request(
            op_name="modify_order",
            api_func=lambda client: client.modifyOrder(payload),
        )

        order_id = self._extract_order_id(response) or str(request.order_id)
        logger.info("Order modified: ID=%s [%s @ %s]", order_id, instrument.symbol, payload["price"])
        return order_id

    async def cancel_order(self, order_id: str, variety: OrderVariety = OrderVariety.NORMAL) -> str:
        """Cancels an open or trigger-pending order."""
        safe_variety = (
            variety
            if variety in {OrderVariety.NORMAL, OrderVariety.STOPLOSS, OrderVariety.ROBO}
            else OrderVariety.NORMAL
        )
        response = await self._execute_request(
            op_name="cancel_order",
            api_func=lambda client: client.cancelOrder(str(order_id), safe_variety.value),
        )

        cancelled_id = self._extract_order_id(response) or str(order_id)
        logger.info("Order cancelled: ID=%s (variety=%s)", cancelled_id, safe_variety.value)
        return cancelled_id
    
    # ------------------------------------------------------------------
    # Order Book & Quote Queries
    # ------------------------------------------------------------------

    async def get_order_book(self) -> list[Order]:
        """Fetches today's order book and maps entries into typed Order models."""
        response = await self._execute_request(
            op_name="get_order_book",
            api_func=lambda client: client.orderBook(),
        )

        raw_orders = response.get("data") if isinstance(response, dict) else []
        if not isinstance(raw_orders, list):
            return []

        orders: list[Order] = []
        for raw in raw_orders:
            if not isinstance(raw, dict):
                continue
            parsed = self._map_to_order_model(raw)
            if parsed is not None:
                orders.append(parsed)
        return orders

    async def get_order(self, order_id: str) -> Order | None:
        """Finds a specific order by order_id from today's order book."""
        target_id = str(order_id).strip()
        for order in await self.get_order_book():
            if order.order_id == target_id:
                return order
        return None

    async def get_ltp(self, exchange: str, symbol: str) -> float:
        """Fetches current Last Traded Price (LTP) for an instrument."""
        instrument = self.instrument_provider.get_by_exchange_symbol(exchange, symbol)
        if instrument is None:
            raise ValueError(f"Instrument not found for {exchange}:{symbol}")

        response = await self._execute_request(
            op_name="get_ltp",
            api_func=lambda client: client.ltpData(exchange.upper(), instrument.symbol, str(instrument.token)),
        )
        data = response.get("data") if isinstance(response, dict) else None
        if isinstance(data, dict) and data.get("ltp") is not None:
            return float(data["ltp"])
        return 0.0

    # ------------------------------------------------------------------
    # SmartAPI -> Edge Model Mapper
    # ------------------------------------------------------------------

    def _map_to_order_model(self, raw: dict[str, Any]) -> Order | None:
        """Maps a raw SmartAPI orderBook dictionary into an `Order` model."""
        try:
            status_key = str(raw.get("status", "")).strip().upper()
            status = self.STATUS_MAP.get(status_key, OrderStatus.UNKNOWN)

            side_str = str(raw.get("transactiontype", "")).strip().upper()
            side = OrderSide(side_str) if side_str in OrderSide.__members__ else None

            variety_str = str(raw.get("variety", "NORMAL")).strip().upper()
            variety = OrderVariety(variety_str) if variety_str in OrderVariety.__members__ else OrderVariety.NORMAL

            otype_str = str(raw.get("ordertype", "")).strip().upper()
            order_type = OrderType(otype_str) if otype_str in OrderType.__members__ else None

            prod_str = str(raw.get("producttype", "")).strip().upper()
            product_type = ProductType(prod_str) if prod_str in ProductType.__members__ else None

            tif_str = str(raw.get("duration", "DAY")).strip().upper()
            tif = TimeInForce(tif_str) if tif_str in TimeInForce.__members__ else TimeInForce.DAY

            updated_at = None
            raw_time = raw.get("updatetime") or raw.get("exchtime")
            if raw_time:
                try:
                    updated_at = datetime.strptime(str(raw_time).strip(), "%d-%b-%Y %H:%M:%S").replace(tzinfo=IST)
                except ValueError:
                    try:
                        updated_at = parse_iso_datetime(str(raw_time), default_tz=IST)
                    except Exception:
                        pass

            price_val = float(raw["price"]) if raw.get("price") not in (None, "") else None
            trigger_val = float(raw["triggerprice"]) if raw.get("triggerprice") not in (None, "") else None
            avg_price_val = float(raw["averageprice"]) if raw.get("averageprice") not in (None, "", "0", 0) else None

            return Order(
                order_id=str(raw.get("orderid", "")).strip(),
                exchange=str(raw.get("exchange", "")).strip().upper(),
                symbol=str(raw.get("tradingsymbol", "")).strip(),
                side=side,
                quantity=int(float(raw.get("quantity", 0) or 0)),
                status=status,
                variety=variety,
                order_type=order_type,
                product_type=product_type,
                lot_size=int(float(raw.get("lotsize", 1) or 1)),
                time_in_force=tif,
                price=price_val,
                trigger_price=trigger_val,
                order_tag=raw.get("ordertag") or None,
                filled_qty=float(raw.get("filledshares", 0) or 0),
                unfilled_qty=float(raw.get("unfilledshares", 0) or 0),
                avg_fill_price=avg_price_val,
                created_at=updated_at,
                updated_at=updated_at,
            )
        except Exception as exc:
            logger.warning("Skipping malformed orderBook entry: %s | raw=%s", exc, raw)
            return None