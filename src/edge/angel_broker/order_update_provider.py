from __future__ import annotations

import asyncio
from datetime import datetime
import json
import logging
import random
from typing import Any

import websockets
from websockets.exceptions import ConnectionClosed, InvalidStatus

from edge.angel_broker.instrument_provider import InstrumentProvider
from edge.angel_broker.session import AngelSession
from edge.core.interfaces import (
    OrderUpdateCallback,
    OrderUpdateProvider,
    ReconnectCallback,
)
from edge.core.models import (
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    OrderVariety,
    ProductType,
    TimeInForce,
)
from edge.core.utils import IST, parse_iso_datetime

logger = logging.getLogger("angel.order_stream")

ORDER_WS_URL = "wss://tns.angelone.in/smart-order-update"

_AUTH_ERROR_MARKERS = (
    "401",
    "403",
    "AG8001",
    "AG8002",
    "AB1010",
    "AB8050",
    "INVALID TOKEN",
    "UNAUTHORIZED",
)

_STATUS_TEXT_MAP: dict[str, OrderStatus] = {
    "OPEN": OrderStatus.OPEN,
    "OPEN PENDING": OrderStatus.OPEN_PENDING,
    "VALIDATION PENDING": OrderStatus.OPEN_PENDING,
    "PUT ORDER REQ RECEIVED": OrderStatus.OPEN_PENDING,
    "AFTER MARKET ORDER REQ RECEIVED": OrderStatus.OPEN_PENDING,
    "MODIFIED": OrderStatus.MODIFIED,
    "MODIFY PENDING": OrderStatus.MODIFIED,
    "MODIFY VALIDATION PENDING": OrderStatus.MODIFIED,
    "MODIFY AFTER MARKET ORDER REQ RECEIVED": OrderStatus.MODIFIED,
    "CANCELLED": OrderStatus.CANCELLED,
    "CANCEL PENDING": OrderStatus.CANCELLED,
    "CANCELLED AFTER MARKET ORDER": OrderStatus.CANCELLED,
    "REJECTED": OrderStatus.REJECTED,
    "COMPLETE": OrderStatus.COMPLETE,
    "COMPLETED": OrderStatus.COMPLETE,
    "TRIGGER PENDING": OrderStatus.TRIGGER_PENDING,
}

_STATUS_CODE_MAP: dict[str, OrderStatus] = {
    "AB01": OrderStatus.OPEN,
    "AB02": OrderStatus.CANCELLED,
    "AB03": OrderStatus.REJECTED,
    "AB04": OrderStatus.MODIFIED,
    "AB05": OrderStatus.COMPLETE,
    "AB06": OrderStatus.OPEN_PENDING,
    "AB07": OrderStatus.CANCELLED,
    "AB08": OrderStatus.MODIFIED,
    "AB09": OrderStatus.OPEN_PENDING,
    "AB10": OrderStatus.TRIGGER_PENDING,
    "AB11": OrderStatus.MODIFIED,
}


class AngelOrderUpdateProvider(OrderUpdateProvider):
    """
    Pure-asyncio WebSocket implementation of OrderUpdateProvider for Angel One
    SmartAPI (wss://tns.angelone.in/smart-order-update).
    """

    def __init__(
        self,
        session: AngelSession,
        instrument_provider: InstrumentProvider,
        *,
        ws_url: str = ORDER_WS_URL,
        backoff_min_sec: float = 1.0,
        backoff_max_sec: float = 30.0,
        ping_interval_sec: float = 20.0,
        ping_timeout_sec: float = 10.0,
    ) -> None:
        self._session = session
        self._instrument_provider = instrument_provider
        self._ws_url = ws_url
        self._backoff_min = max(0.5, float(backoff_min_sec))
        self._backoff_max = max(self._backoff_min, float(backoff_max_sec))
        self._ping_interval = float(ping_interval_sec)
        self._ping_timeout = float(ping_timeout_sec)

        self._on_order_update: OrderUpdateCallback | None = None
        self._on_reconnect: ReconnectCallback | None = None

        self._task: asyncio.Task[None] | None = None
        self._ws: Any | None = None
        self._stop_event = asyncio.Event()
        self._connected = False
        self._has_connected_once = False

    @property
    def is_connected(self) -> bool:
        return self._connected

    def set_handlers(
        self,
        *,
        on_order_update: OrderUpdateCallback | None = None,
        on_reconnect: ReconnectCallback | None = None,
    ) -> None:
        if on_order_update is not None:
            self._on_order_update = on_order_update
        if on_reconnect is not None:
            self._on_reconnect = on_reconnect

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._run_loop(), name="angel_order_stream")
        logger.info("AngelOrderStream background task started.")

    async def stop(self) -> None:
        self._stop_event.set()
        self._connected = False

        ws = self._ws
        self._ws = None
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass

        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

        logger.info("AngelOrderStream stopped.")

    async def _run_loop(self) -> None:
        backoff = self._backoff_min

        while not self._stop_event.is_set():
            connected_at: float | None = None
            try:
                creds = await self._session.get_ws_credentials()
                headers = self._build_headers(creds)

                async with websockets.connect(
                    self._ws_url,
                    additional_headers=headers,
                    ping_interval=self._ping_interval,
                    ping_timeout=self._ping_timeout,
                    close_timeout=5.0,
                ) as ws:
                    self._ws = ws
                    self._connected = True
                    connected_at = asyncio.get_running_loop().time()
                    is_reconnect = self._has_connected_once
                    self._has_connected_once = True

                    logger.info(
                        "AngelOrderStream connected (%s).",
                        "reconnected" if is_reconnect else "initial",
                    )

                    if is_reconnect and self._on_reconnect is not None:
                        asyncio.create_task(self._safe_run_reconnect_hook())

                    async for raw_message in ws:
                        if self._stop_event.is_set():
                            break
                        await self._handle_raw_message(raw_message)

            except asyncio.CancelledError:
                break

            except InvalidStatus as exc:
                status_code = getattr(getattr(exc, "response", None), "status_code", None)
                logger.warning("AngelOrderStream handshake rejected (HTTP %s): %s", status_code, exc)
                if status_code in (401, 403):
                    self._session.invalidate(f"Order stream HTTP {status_code}")

            except ConnectionClosed as exc:
                if not self._stop_event.is_set():
                    logger.warning(
                        "AngelOrderStream closed (code=%s, reason=%s).",
                        exc.code,
                        exc.reason,
                    )

            except Exception as exc:
                if not self._stop_event.is_set():
                    err_upper = str(exc).upper()
                    logger.warning("AngelOrderStream connection error: %s", exc)
                    if any(marker in err_upper for marker in _AUTH_ERROR_MARKERS):
                        self._session.invalidate(f"Order stream auth error: {exc}")

            finally:
                self._connected = False
                self._ws = None

            if self._stop_event.is_set():
                break

            if connected_at is not None:
                lived = asyncio.get_running_loop().time() - connected_at
                if lived >= 10.0:
                    backoff = self._backoff_min

            delay = backoff * random.uniform(0.8, 1.2)
            logger.info("Reconnecting AngelOrderStream in %.2fs...", delay)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
            except TimeoutError:
                pass
            backoff = min(backoff * 2.0, self._backoff_max)

    @staticmethod
    def _build_headers(creds: dict[str, str]) -> dict[str, str]:
        token = creds["auth_token"].strip()
        if token and not token.lower().startswith("bearer "):
            token = f"Bearer {token}"
        return {
            "Authorization": token,
            "x-api-key": creds["api_key"],
            "x-client-code": creds["client_code"],
            "x-feed-token": creds["feed_token"],
        }

    async def _safe_run_reconnect_hook(self) -> None:
        if self._on_reconnect is None:
            return
        try:
            await self._on_reconnect()
        except Exception:
            logger.exception("Error inside AngelOrderStream on_reconnect callback.")

    async def _handle_raw_message(self, raw_message: str | bytes) -> None:
        if isinstance(raw_message, bytes):
            try:
                raw_message = raw_message.decode("utf-8")
            except UnicodeDecodeError:
                return

        text = raw_message.strip()
        if not text or text in ("\x00", "ping", "pong"):
            return

        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            logger.debug("Ignoring non-JSON order stream frame: %r", text[:120])
            return

        if not isinstance(payload, dict):
            return

        status_code = str(payload.get("order-status") or payload.get("order_status") or "").strip().upper()
        err_msg = str(payload.get("error-message") or "").strip()

        if status_code == "AB00":
            logger.debug("AngelOrderStream heartbeat/handshake OK (user=%s).", payload.get("user-id"))
            return

        if err_msg and any(marker in err_msg.upper() for marker in _AUTH_ERROR_MARKERS):
            logger.warning("AngelOrderStream auth error frame: %s", err_msg)
            self._session.invalidate(f"Order stream frame error: {err_msg}")
            if self._ws is not None:
                await self._ws.close()
            return

        order = self._parse_order_payload(payload, status_code)
        if order is None:
            return

        if self._on_order_update is not None:
            try:
                await self._on_order_update(order)
            except Exception:
                logger.exception("Order update handler failed for order_id=%s", order.order_id)

    def _parse_order_payload(self, payload: dict[str, Any], status_code: str) -> Order | None:
        data = payload.get("orderData")
        if not isinstance(data, dict):
            data = payload if payload.get("orderid") else None
        if not isinstance(data, dict):
            return None

        order_id = str(data.get("orderid") or "").strip()
        if not order_id:
            return None

        exchange = str(data.get("exchange") or "").strip().upper()
        symbol = str(data.get("tradingsymbol") or "").strip().upper()

        status = self._resolve_status(status_code, data.get("orderstatus"))
        side = self._parse_enum(OrderSide, data.get("transactiontype"))
        variety = self._parse_enum(OrderVariety, data.get("variety"), default=OrderVariety.NORMAL)
        order_type = self._parse_enum(OrderType, data.get("ordertype"))
        product_type = self._parse_enum(ProductType, data.get("producttype"))
        tif = self._parse_enum(TimeInForce, data.get("duration"), default=TimeInForce.DAY)

        lot_size = self._resolve_lot_size(data, exchange, symbol)
        quantity = int(self._to_float(data.get("quantity")))
        filled_qty = self._to_float(data.get("filledshares"))
        unfilled_qty = self._to_float(data.get("unfilledshares"))

        if unfilled_qty == 0.0 and quantity > 0 and status not in {
            OrderStatus.COMPLETE,
            OrderStatus.CANCELLED,
            OrderStatus.REJECTED,
        }:
            unfilled_qty = max(0.0, float(quantity) - filled_qty)

        price = self._to_optional_float(data.get("price"))
        trigger_price = self._to_optional_float(data.get("triggerprice"))
        avg_fill_price = self._to_positive_float(data.get("averageprice"))

        raw_tag = data.get("ordertag") or data.get("order_tag")
        order_tag = str(raw_tag).strip() if raw_tag not in (None, "") else None
        rejection_reason = str(data.get("text") or "").strip() or None

        updated_at = self._parse_timestamp(
            data.get("updatetime") or data.get("exchtime") or data.get("filltime")
        )

        return Order(
            order_id=order_id,
            exchange=exchange,
            symbol=symbol,
            side=side,
            quantity=quantity,
            status=status,
            variety=variety,
            order_type=order_type,
            product_type=product_type,
            lot_size=lot_size,
            time_in_force=tif,
            price=price,
            trigger_price=trigger_price,
            order_tag=order_tag,
            filled_qty=filled_qty,
            unfilled_qty=unfilled_qty,
            avg_fill_price=avg_fill_price,
            rejection_reason=rejection_reason,
            created_at=updated_at,
            updated_at=updated_at,
            is_paper=False,
        )

    def _resolve_lot_size(self, data: dict[str, Any], exchange: str, symbol: str) -> int:
        raw_lot = self._to_positive_float(data.get("lotsize"))
        if raw_lot is not None:
            return int(raw_lot)
        if exchange and symbol:
            inst = self._instrument_provider.get_by_exchange_symbol(exchange, symbol)
            if inst is not None and inst.lot_size > 0:
                return int(inst.lot_size)
        return 1

    @staticmethod
    def _resolve_status(status_code: str, status_text: Any) -> OrderStatus:
        text_key = str(status_text or "").strip().upper()
        if text_key in _STATUS_TEXT_MAP:
            return _STATUS_TEXT_MAP[text_key]
        if status_code in _STATUS_CODE_MAP:
            return _STATUS_CODE_MAP[status_code]
        return OrderStatus.UNKNOWN

    @staticmethod
    def _parse_enum(enum_cls: Any, value: Any, default: Any = None) -> Any:
        raw = str(value or "").strip().upper()
        if not raw:
            return default
        try:
            return enum_cls(raw)
        except ValueError:
            return enum_cls.__members__.get(raw, default)

    @staticmethod
    def _parse_timestamp(value: Any) -> datetime | None:
        if not value:
            return None
        text = str(value).strip()
        for fmt in ("%d-%b-%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%H:%M:%S"):
            try:
                parsed = datetime.strptime(text, fmt)
                if fmt == "%H:%M:%S":
                    now_ist = datetime.now(IST)
                    return now_ist.replace(
                        hour=parsed.hour,
                        minute=parsed.minute,
                        second=parsed.second,
                        microsecond=0,
                    )
                return parsed.replace(tzinfo=IST)
            except ValueError:
                continue
        try:
            return parse_iso_datetime(text, default_tz=IST)
        except Exception:
            return None

    @staticmethod
    def _to_float(value: Any) -> float:
        if value in (None, ""):
            return 0.0
        try:
            return float(value)
        except (TypeError, ValueError):
            return 0.0

    @staticmethod
    def _to_optional_float(value: Any) -> float | None:
        if value in (None, ""):
            return None
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _to_positive_float(value: Any) -> float | None:
        val = AngelOrderUpdateProvider._to_optional_float(value)
        return val if (val is not None and val > 0) else None