import asyncio
from dataclasses import asdict, is_dataclass
from datetime import date, datetime
import json
import logging
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
import uvicorn

from edge.core.models import (
    CreateOrderRequest,
    ModifyOrderRequest,
    OrderSide,
    OrderType,
    OrderVariety,
    ProductType,
    TimeInForce,
)
from edge.core.msg_bus import Event, QueuePolicy, Topic

logger = logging.getLogger(__name__)


def _json_default(obj: Any) -> Any:
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if is_dataclass(obj):
        return asdict(obj)
    return str(obj)


class PlaceOrderBody(BaseModel):
    exchange: str
    symbol: str
    side: OrderSide
    quantity: int
    order_type: OrderType
    product_type: ProductType
    variety: OrderVariety = OrderVariety.NORMAL
    time_in_force: TimeInForce = TimeInForce.DAY
    price: float | None = None
    trigger_price: float | None = None
    order_tag: str | None = None


class ModifyOrderBody(BaseModel):
    exchange: str
    symbol: str
    variety: OrderVariety = OrderVariety.NORMAL
    product_type: ProductType
    time_in_force: TimeInForce = TimeInForce.DAY
    quantity: int | None = None
    price: float | None = None
    trigger_price: float | None = None
    order_type: OrderType | None = None


class PublishEventBody(BaseModel):
    topic: Topic
    payload: Any
    key: str | None = None
    source: str | None = "cli"
    meta: dict[str, Any] | None = None


class RegisterCandleBody(BaseModel):
    exchange: str = "NSE"
    symbol: str
    interval: int = 5
    buffer_size: int | None = 100
    poll_now: bool = False


class ApiServer:
    def __init__(self, application, host="127.0.0.1", port=8000):
        self.application = application
        self.host = host
        self.port = port
        self.app = FastAPI(title="Edge API", version="8.0.0")
        self.server = None
        self.task = None
        self._register_routes()

    def _register_routes(self):
        self.app.get("/")(self.welcome)
        self.app.get("/status")(self.status)
        self.app.get("/config/all")(self.get_all_configs)
        self.app.get("/config/{key:path}")(self.get_config)
        self.app.put("/config/{key:path}")(self.set_config)

        # Instrument & Quote routes
        self.app.get("/instruments/token/{token}")(self.get_instrument_by_token)
        self.app.get("/instruments/symbol/{exchange}/{symbol}")(self.get_instrument_by_symbol)
        self.app.get("/ltp/{exchange}/{symbol}")(self.get_ltp)

        # Order management routes
        self.app.get("/orders")(self.get_orders)
        self.app.get("/orders/{order_id}")(self.get_order)
        self.app.post("/orders")(self.place_order)
        self.app.put("/orders/{order_id}")(self.modify_order)
        self.app.delete("/orders/{order_id}")(self.cancel_order)

        # Candle Streamer routes
        self.app.post("/candles/register")(self.register_candle_stream)
        self.app.get("/candles")(self.list_candle_streams)
        self.app.delete("/candles/{reg_id}")(self.unregister_candle_stream)

        # Message Bus debug & streaming routes
        self.app.post("/bus/publish")(self.bus_publish)
        self.app.get("/bus/stream")(self.bus_stream)

    async def welcome(self):
        return {"message": "Welcome to the Edge API Server!"}

    async def status(self):
        return self.application.status()

    async def get_config(self, key: str):
        return {"key": key, "value": self.application.config.get(key)}

    async def get_all_configs(self):
        return self.application.config.all()

    async def set_config(self, key: str, payload: dict):
        self.application.config.set(key, payload["value"])
        return {
            "key": key,
            "value": self.application.config.get(key),
            "message": "Configuration set successfully.",
        }

    async def get_instrument_by_token(self, token: str):
        instrument = self.application.broker_client.get_instrument_by_token(token)
        if instrument is None:
            raise HTTPException(status_code=404, detail=f"Instrument not found for token: {token}")
        return instrument

    async def get_instrument_by_symbol(self, exchange: str, symbol: str):
        instrument = self.application.broker_client.get_instrument_by_symbol(exchange, symbol)
        if instrument is None:
            raise HTTPException(status_code=404, detail=f"Instrument not found for {exchange}:{symbol}")
        return instrument

    async def get_ltp(self, exchange: str, symbol: str):
        try:
            ltp = await self.application.broker_client.get_ltp(exchange, symbol)
            return {"exchange": exchange.upper(), "symbol": symbol.upper(), "ltp": ltp}
        except (ValueError, RuntimeError) as exc:
            raise HTTPException(status_code=400, detail=str(exc))

    async def get_orders(self):
        try:
            return await self.application.broker_client.get_order_book()
        except RuntimeError as exc:
            raise HTTPException(status_code=400, detail=str(exc))

    async def get_order(self, order_id: str):
        try:
            order = await self.application.broker_client.get_order(order_id)
            if order is None:
                raise HTTPException(status_code=404, detail=f"Order not found: {order_id}")
            return order
        except RuntimeError as exc:
            raise HTTPException(status_code=400, detail=str(exc))

    async def place_order(self, body: PlaceOrderBody):
        try:
            req = CreateOrderRequest(
                exchange=body.exchange,
                symbol=body.symbol,
                side=body.side,
                quantity=body.quantity,
                order_type=body.order_type,
                product_type=body.product_type,
                variety=body.variety,
                time_in_force=body.time_in_force,
                price=body.price,
                trigger_price=body.trigger_price,
                order_tag=body.order_tag,
            )
            order_id = await self.application.broker_client.place_order(req)
            return {"order_id": order_id, "status": "SUBMITTED"}
        except (ValueError, RuntimeError) as exc:
            raise HTTPException(status_code=400, detail=str(exc))

    async def modify_order(self, order_id: str, body: ModifyOrderBody):
        try:
            req = ModifyOrderRequest(
                order_id=order_id,
                exchange=body.exchange,
                symbol=body.symbol,
                variety=body.variety,
                product_type=body.product_type,
                time_in_force=body.time_in_force,
                quantity=body.quantity,
                price=body.price,
                trigger_price=body.trigger_price,
                order_type=body.order_type,
            )
            updated_id = await self.application.broker_client.modify_order(req)
            return {"order_id": updated_id, "status": "MODIFIED"}
        except (ValueError, RuntimeError) as exc:
            raise HTTPException(status_code=400, detail=str(exc))

    async def cancel_order(self, order_id: str, variety: OrderVariety = OrderVariety.NORMAL):
        try:
            cancelled_id = await self.application.broker_client.cancel_order(order_id, variety=variety)
            return {"order_id": cancelled_id, "status": "CANCELLED"}
        except RuntimeError as exc:
            raise HTTPException(status_code=400, detail=str(exc))

    async def register_candle_stream(self, body: RegisterCandleBody):
        try:
            reg_id = self.application.candle_streamer.register(
                exchange=body.exchange,
                symbol=body.symbol,
                interval=body.interval,
                buffer_size=body.buffer_size,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))

        stream_key = self.application.candle_streamer.stream_key_for(
            body.exchange, body.symbol, body.interval
        )
        if body.poll_now:
            await self.application.candle_streamer.trigger_poll(stream_key)

        return {
            "status": "REGISTERED",
            "reg_id": reg_id,
            "stream_key": stream_key,
        }

    async def list_candle_streams(self):
        return self.application.candle_streamer.list_registrations()

    async def unregister_candle_stream(self, reg_id: str):
        removed = await self.application.candle_streamer.unregister(reg_id)
        if not removed:
            raise HTTPException(status_code=404, detail=f"Candle registration not found: {reg_id}")
        return {
            "status": "UNREGISTERED",
            "reg_id": reg_id,
        }

    async def bus_publish(self, body: PublishEventBody):
        self.application.msg_bus.publish(
            topic=body.topic,
            payload=body.payload,
            key=body.key,
            source=body.source,
            meta=body.meta,
        )
        return {
            "status": "PUBLISHED",
            "topic": body.topic.value,
            "key": body.key,
        }

    async def bus_stream(
        self,
        request: Request,
        topic: Topic = Topic.SYSTEM,
        key: str | None = None,
        policy: QueuePolicy = QueuePolicy.FIFO,
    ):
        bridge_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

        async def _on_event(event: Event[Any]) -> None:
            await bridge_queue.put(
                {
                    "event_id": event.event_id,
                    "topic": event.topic.value,
                    "key": event.key,
                    "source": event.source,
                    "timestamp": event.timestamp.isoformat(),
                    "payload": event.payload,
                    "meta": event.meta,
                }
            )

        sub = self.application.msg_bus.subscribe(
            topic=topic,
            handler=_on_event,
            key=key,
            queue_policy=policy,
            name=f"sse:{topic.value}:{key or '*'}",
        )

        async def _event_generator():
            try:
                connected_meta = {
                    "subscription_id": sub.id,
                    "topic": topic.value,
                    "key": key,
                    "policy": policy.value,
                }
                yield f"event: connected\ndata: {json.dumps(connected_meta)}\n\n"
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        item = await asyncio.wait_for(bridge_queue.get(), timeout=5.0)
                        yield f"data: {json.dumps(item, default=_json_default)}\n\n"
                    except asyncio.TimeoutError:
                        yield ": ping\n\n"
            finally:
                await self.application.msg_bus.unsubscribe(sub)

        return StreamingResponse(
            _event_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",
            },
        )

    async def start(self):
        config = uvicorn.Config(
            self.app,
            host=self.host,
            port=self.port,
            log_config=None,
        )
        self.server = uvicorn.Server(config)
        self.task = asyncio.create_task(self.server.serve())
        logger.info(f"API server started on {self.host}:{self.port}")

    async def stop(self):
        if self.server is not None:
            self.server.should_exit = True

    async def wait(self):
        if self.task is not None:
            await self.task