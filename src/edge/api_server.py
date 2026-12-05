from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
import json
import logging
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from edge.app import Application
from edge.core.models import (
    Candle,
    CreateOrderRequest,
    ModifyOrderRequest,
    OrderSide,
    OrderType,
    OrderVariety,
    ProductType,
    Tick,
    TickMode,
    TimeInForce,
)
from edge.core.msg_bus import Event, QueuePolicy, Topic
from edge.core.utils import IST, ensure_tz, now, parse_iso_datetime
from edge.services.candle_streamer import is_candle_completed

logger = logging.getLogger("edge.api")


# ----------------------------------------------------------------------
# Pydantic Request Schemas
# ----------------------------------------------------------------------


class PlaceOrderBody(BaseModel):
    exchange: str = Field(..., examples=["NFO", "NSE"])
    symbol: str = Field(..., examples=["RELIANCE-EQ", "NIFTY26NOV24000CE"])
    side: OrderSide
    quantity: int = Field(..., gt=0)
    order_type: OrderType = OrderType.MARKET
    product_type: ProductType = ProductType.INTRADAY
    variety: OrderVariety = OrderVariety.NORMAL
    time_in_force: TimeInForce = TimeInForce.DAY
    price: float | None = None
    trigger_price: float | None = None
    order_tag: str | None = None
    strategy_id: str = "manual"
    group_id: str | None = None
    paper: bool = False


class ModifyOrderBody(BaseModel):
    exchange: str
    symbol: str
    order_type: OrderType | None = None
    product_type: ProductType | None = None
    variety: OrderVariety = OrderVariety.NORMAL
    time_in_force: TimeInForce = TimeInForce.DAY
    quantity: int | None = Field(default=None, gt=0)
    price: float | None = None
    trigger_price: float | None = None
    strategy_id: str | None = None


class CandleSubscribeBody(BaseModel):
    exchange: str
    symbol: str
    interval: int = Field(..., gt=0, description="Candle timeframe in minutes (e.g. 1, 5, 15)")
    buffer_size: int | None = Field(default=None, ge=2)


class TickSubscriptionBody(BaseModel):
    exchange: str = Field(..., examples=["NSE", "NFO"])
    symbol: str = Field(..., examples=["Nifty 50", "RELIANCE-EQ"])
    mode: TickMode = TickMode.QUOTE


class PublishTickBody(BaseModel):
    exchange: str = Field(..., min_length=1, examples=["MCX", "NFO"])
    symbol: str = Field(..., min_length=1, examples=["CRUDEOIL18DEC26FUT", "NIFTY26DEC24500CE"])
    ltp: float = Field(..., gt=0)
    open: float | None = None
    high: float | None = None
    low: float | None = None
    close: float | None = None
    volume: int | None = None
    last_traded_qty: int | None = None
    oi: int | None = None
    mode: TickMode = TickMode.QUOTE
    timestamp: str | None = None


class RegisterStrategyBody(BaseModel):
    strategy_id: str = Field(..., min_length=1)
    class_path: str = Field(..., examples=["edge.strategies.sample_orb:SampleTickBreakoutStrategy"])
    paper: bool = True
    config: dict[str, Any] = Field(default_factory=dict)
    auto_start: bool = False
    replace: bool = False


def _serialize_candle(
    c: Candle,
    *,
    exchange: str | None = None,
    symbol: str | None = None,
    interval: int | None = None,
    completed: bool | None = None,
) -> dict[str, Any]:
    resolved_interval = (
        getattr(c, "interval", None) if getattr(c, "interval", None) is not None else interval
    )
    candle_ts = ensure_tz(c.timestamp, IST)
    if completed is None and resolved_interval is not None:
        completed = is_candle_completed(c, int(resolved_interval))

    return {
        "exchange": (getattr(c, "exchange", None) or exchange or "").upper(),
        "symbol": (getattr(c, "symbol", None) or symbol or "").upper(),
        "interval": resolved_interval,
        "timestamp": candle_ts.isoformat(),
        "open": c.open,
        "high": c.high,
        "low": c.low,
        "close": c.close,
        "volume": c.volume,
        "completed": completed,
    }


def _build_synthetic_tick(edge: Application, body: PublishTickBody) -> Tick:
    ex = body.exchange.strip().upper()
    sym = body.symbol.strip().upper()
    inst = edge.broker_client.get_instrument_by_symbol(ex, sym)
    token = str(getattr(inst, "token", "") or "") if inst is not None else ""
    ts = parse_iso_datetime(body.timestamp, default_tz=IST) if body.timestamp else now(IST)
    ltp_val = float(body.ltp)

    kwargs: dict[str, Any] = {
        "exchange": ex,
        "symbol": sym,
        "token": token,
        "ltp": ltp_val,
        "timestamp": ts,
    }
    optional_fields = {
        "open": body.open,
        "high": body.high,
        "low": body.low,
        "close": body.close if body.close is not None else ltp_val,
        "volume": body.volume,
        "last_traded_qty": body.last_traded_qty,
        "oi": body.oi,
        "mode": body.mode,
    }
    tick_fields = getattr(Tick, "__dataclass_fields__", {})
    for field_name, val in optional_fields.items():
        if val is not None and (not tick_fields or field_name in tick_fields):
            kwargs[field_name] = val

    return Tick(**kwargs)


# ----------------------------------------------------------------------
# Application Lifespan & Factory
# ----------------------------------------------------------------------


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    edge_app: Application = app.state.edge_app
    await edge_app.start()
    try:
        yield
    finally:
        await edge_app.stop()


def create_api_app(edge_app: Application | None = None) -> FastAPI:
    instance = edge_app or Application()
    api = FastAPI(
        title="Edge Trading Engine",
        version="0.8.0",
        lifespan=lifespan,
    )
    api.state.edge_app = instance
    _register_routes(api)
    return api


def _get_edge(request: Request) -> Application:
    return request.app.state.edge_app


def _register_routes(api: FastAPI) -> None:
    # ------------------------------------------------------------------
    # Health & Diagnostics
    # ------------------------------------------------------------------

    @api.get("/health")
    async def health(request: Request) -> dict[str, Any]:
        edge = _get_edge(request)
        return {
            "status": "ok" if edge.is_started else "starting",
            "order_stream_connected": edge.order_streamer.is_stream_connected,
            "tick_stream_connected": edge.tick_streamer.is_stream_connected,
            "active_live_orders": sum(
                1 for o in edge.order_manager.list_orders(active_only=True) if not o.is_paper
            ),
            "active_paper_orders": sum(
                1 for o in edge.order_manager.list_orders(active_only=True) if o.is_paper
            ),
            "open_live_positions": len(
                edge.position_manager.list_positions(is_paper=False, include_flat=False)
            ),
            "open_paper_positions": len(
                edge.position_manager.list_positions(is_paper=True, include_flat=False)
            ),
            "registered_strategies": len(edge.strategy_manager.list_strategies()),
        }

    # ------------------------------------------------------------------
    # Instruments
    # ------------------------------------------------------------------

    @api.get("/instruments/lookup")
    async def lookup_instrument(
        request: Request,
        exchange: str = Query(...),
        symbol: str = Query(...),
    ) -> dict[str, Any]:
        edge = _get_edge(request)
        inst = edge.broker_client.get_instrument_by_symbol(exchange.upper(), symbol.upper())
        if inst is None:
            raise HTTPException(status_code=404, detail=f"Instrument not found: {exchange}:{symbol}")
        return {
            "token": inst.token,
            "symbol": inst.symbol,
            "name": inst.name,
            "exchange": inst.exchange,
            "instrument_type": inst.instrument_type,
            "lot_size": inst.lot_size,
            "tick_size": inst.tick_size,
            "expiry": inst.expiry,
            "strike": inst.strike,
        }

    @api.get("/instruments/search")
    async def search_instruments(
        request: Request,
        exchange: str = Query(...),
        q: str = Query(..., min_length=1),
        limit: int = Query(default=20, ge=1, le=100),
    ) -> list[dict[str, Any]]:
        edge = _get_edge(request)
        ex = exchange.strip().upper()
        query = " ".join(q.strip().upper().split())
        if not query:
            return []

        def _rank(inst: Any) -> tuple[int, str] | None:
            sym = " ".join(str(getattr(inst, "symbol", "") or "").upper().split())
            name = " ".join(str(getattr(inst, "name", "") or "").upper().split())
            if sym == query or name == query:
                return (0, sym)
            if sym.startswith(query) or name.startswith(query):
                return (1, sym)
            if query in sym or query in name:
                return (2, sym)
            return None

        ranked: list[tuple[tuple[int, str], Any]] = []
        for inst in edge.broker_client.find_instruments(lambda i: getattr(i, "exchange", "").upper() == ex):
            score = _rank(inst)
            if score is not None:
                ranked.append((score, inst))

        ranked.sort(key=lambda item: item[0])
        matches = [inst for _, inst in ranked[:limit]]
        return [
            {
                "token": inst.token,
                "symbol": inst.symbol,
                "name": inst.name,
                "exchange": inst.exchange,
                "lot_size": inst.lot_size,
                "tick_size": inst.tick_size,
                "expiry": inst.expiry,
                "strike": inst.strike,
            }
            for inst in matches
        ]

    # ------------------------------------------------------------------
    # Candles & LTP
    # ------------------------------------------------------------------

    @api.get("/ltp")
    async def get_ltp(
        request: Request,
        exchange: str = Query(...),
        symbol: str = Query(...),
    ) -> dict[str, Any]:
        edge = _get_edge(request)
        try:
            ltp = await edge.broker_client.get_ltp(exchange.upper(), symbol.upper())
            return {"exchange": exchange.upper(), "symbol": symbol.upper(), "ltp": ltp}
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @api.get("/candles")
    async def get_candles(
        request: Request,
        exchange: str = Query(...),
        symbol: str = Query(...),
        interval: int = Query(..., gt=0),
        start: str = Query(..., description="ISO timestamp in IST"),
        end: str = Query(..., description="ISO timestamp in IST"),
        include_incomplete: bool = Query(default=False),
    ) -> list[dict[str, Any]]:
        edge = _get_edge(request)
        try:
            start_dt = parse_iso_datetime(start, default_tz=IST)
            end_dt = parse_iso_datetime(end, default_tz=IST)
            candles = await edge.broker_client.get_candles(
                exchange=exchange.upper(),
                symbol=symbol.upper(),
                interval=interval,
                start=start_dt,
                end=end_dt,
                include_incomplete=include_incomplete,
            )
            return [
                _serialize_candle(
                    c,
                    exchange=exchange,
                    symbol=symbol,
                    interval=interval,
                )
                for c in candles
            ]
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @api.post("/candles/subscribe")
    async def subscribe_candles(request: Request, body: CandleSubscribeBody) -> dict[str, Any]:
        edge = _get_edge(request)
        ex = body.exchange.strip().upper()
        sym = body.symbol.strip().upper()
        try:
            reg_id = edge.candle_streamer.register(
                ex,
                sym,
                body.interval,
                buffer_size=body.buffer_size,
                name=f"api_candle_sub:{ex}:{sym}:{body.interval}",
            )
            return {
                "reg_id": reg_id,
                "exchange": ex,
                "symbol": sym,
                "interval": body.interval,
                "registrations": edge.candle_streamer.list_registrations(),
            }
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            logger.exception("Failed to register candle stream for %s:%s:%s", ex, sym, body.interval)
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @api.post("/candles/unsubscribe")
    async def unsubscribe_candles(
        request: Request,
        exchange: str | None = Query(default=None),
        symbol: str | None = Query(default=None),
        interval: int | None = Query(default=None, gt=0),
        reg_id: str | None = Query(default=None),
    ) -> dict[str, Any]:
        edge = _get_edge(request)
        removed = 0
        if reg_id:
            if await edge.candle_streamer.unregister(reg_id):
                removed += 1
        elif exchange and symbol and interval is not None:
            target_key = edge.candle_streamer.stream_key_for(exchange, symbol, interval)
            matching_ids = [
                r["reg_id"]
                for r in edge.candle_streamer.list_registrations()
                if r["stream_key"] == target_key
            ]
            for rid in matching_ids:
                if await edge.candle_streamer.unregister(rid):
                    removed += 1
        else:
            raise HTTPException(
                status_code=400,
                detail="Provide reg_id or all of exchange, symbol, and interval.",
            )
        return {
            "removed": removed,
            "registrations": edge.candle_streamer.list_registrations(),
        }

    @api.get("/candles/status")
    async def candle_status(request: Request) -> dict[str, Any]:
        edge = _get_edge(request)
        regs = edge.candle_streamer.list_registrations()
        return {
            "active_registrations": len(regs),
            "checked_at": datetime.now(IST).isoformat(),
            "registrations": regs,
        }

    @api.get("/candles/stream")
    async def stream_candles(
        request: Request,
        exchange: str | None = Query(default=None),
        symbol: str | None = Query(default=None),
        interval: int | None = Query(default=None, gt=0),
        buffer_size: int | None = Query(default=None, ge=2),
        tail: int = Query(default=2, ge=1, le=100, description="Bars from buffer tail to emit on each update"),
    ) -> StreamingResponse:
        """Chunked NDJSON stream of live Topic.CANDLE bar-close events."""
        edge = _get_edge(request)
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=256)
        ex = exchange.strip().upper() if exchange else None
        sym = symbol.strip().upper() if symbol else None
        auto_reg_id: str | None = None

        if ex and sym and interval is not None:
            try:
                auto_reg_id = edge.candle_streamer.register(
                    ex,
                    sym,
                    interval,
                    buffer_size=buffer_size,
                    name="api_candle_stream",
                )
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc

        async def _on_candle(event: Event) -> None:
            payload = event.payload
            candles = payload if isinstance(payload, list) else ([payload] if payload is not None else [])
            if not candles:
                return
            meta = event.meta or {}
            c_ex = str(meta.get("exchange") or getattr(candles[-1], "exchange", "") or ex or "").upper()
            c_sym = str(meta.get("symbol") or getattr(candles[-1], "symbol", "") or sym or "").upper()
            c_iv = (
                meta.get("interval")
                if meta.get("interval") is not None
                else getattr(candles[-1], "interval", interval)
            )

            if ex and c_ex != ex:
                return
            if sym and c_sym != sym:
                return
            if interval is not None and c_iv != interval:
                return

            flags = meta.get("completed_flags")
            paired: list[tuple[Candle, bool | None]] = []
            for idx, c in enumerate(candles):
                flag = flags[idx] if (isinstance(flags, list) and idx < len(flags)) else None
                paired.append((c, flag))

            window = paired[-tail:]
            for c, flag in window:
                record = {
                    "candle": _serialize_candle(
                        c,
                        exchange=c_ex,
                        symbol=c_sym,
                        interval=c_iv,
                        completed=flag,
                    ),
                    "meta": {
                        "exchange": c_ex,
                        "symbol": c_sym,
                        "interval": c_iv,
                        "latest_completed": meta.get("latest_completed"),
                    },
                }
                line = json.dumps(record) + "\n"
                if queue.full():
                    try:
                        queue.get_nowait()
                    except asyncio.QueueEmpty:
                        pass
                queue.put_nowait(line)

        stream_key = (
            edge.candle_streamer.stream_key_for(ex, sym, interval)
            if (ex and sym and interval is not None)
            else None
        )
        sub = edge.msg_bus.subscribe(
            topic=Topic.CANDLE,
            handler=_on_candle,
            key=stream_key,
            queue_policy=QueuePolicy.FIFO,
            name="api_candle_stream_bus",
        )

        async def _generator() -> AsyncIterator[str]:
            try:
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        chunk = await asyncio.wait_for(queue.get(), timeout=15.0)
                        yield chunk
                    except TimeoutError:
                        yield json.dumps({"heartbeat": datetime.now(IST).isoformat()}) + "\n"
            finally:
                await edge.msg_bus.unsubscribe(sub)
                if auto_reg_id is not None:
                    try:
                        await edge.candle_streamer.unregister(auto_reg_id)
                    except Exception:
                        logger.exception("Failed unregistering candle stream %s", auto_reg_id)

        return StreamingResponse(_generator(), media_type="application/x-ndjson")

    # ------------------------------------------------------------------
    # Orders (OrderManager + Real-Time Event Stream)
    # ------------------------------------------------------------------

    @api.post("/orders")
    async def place_order(request: Request, body: PlaceOrderBody) -> dict[str, Any]:
        edge = _get_edge(request)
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
            paper=body.paper,
        )
        try:
            managed = await edge.order_manager.place_order(
                req,
                strategy_id=body.strategy_id,
                group_id=body.group_id,
            )
            return managed.to_dict()
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            logger.exception("Failed to place order")
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @api.put("/orders/{order_id}")
    async def modify_order(
        request: Request,
        order_id: str,
        body: ModifyOrderBody,
    ) -> dict[str, Any]:
        edge = _get_edge(request)
        req = ModifyOrderRequest(
            order_id=order_id,
            exchange=body.exchange,
            symbol=body.symbol,
            order_type=body.order_type,
            product_type=body.product_type,
            variety=body.variety,
            time_in_force=body.time_in_force,
            quantity=body.quantity,
            price=body.price,
            trigger_price=body.trigger_price,
        )
        try:
            managed = await edge.order_manager.modify_order(req, strategy_id=body.strategy_id)
            return managed.to_dict()
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            logger.exception("Failed to modify order %s", order_id)
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @api.delete("/orders/{order_id}")
    async def cancel_order(
        request: Request,
        order_id: str,
        variety: OrderVariety = Query(default=OrderVariety.NORMAL),
        strategy_id: str | None = Query(default=None),
    ) -> dict[str, Any]:
        edge = _get_edge(request)
        try:
            managed = await edge.order_manager.cancel_order(
                order_id,
                variety=variety,
                strategy_id=strategy_id,
            )
            return managed.to_dict()
        except Exception as exc:
            logger.exception("Failed to cancel order %s", order_id)
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @api.get("/orders")
    async def list_orders(
        request: Request,
        strategy_id: str | None = Query(default=None),
        group_id: str | None = Query(default=None),
        active_only: bool = Query(default=False),
    ) -> list[dict[str, Any]]:
        edge = _get_edge(request)
        orders = edge.order_manager.list_orders(
            strategy_id=strategy_id,
            group_id=group_id,
            active_only=active_only,
        )
        return [o.to_dict() for o in orders]

    @api.post("/orders/reconcile")
    async def reconcile_orders(request: Request) -> dict[str, Any]:
        edge = _get_edge(request)
        updated = await edge.order_manager.reconcile_now()
        return {
            "updated": updated,
            "stream_connected": edge.order_streamer.is_stream_connected,
        }

    @api.get("/orders/stream")
    async def stream_order_updates(
        request: Request,
        strategy_id: str | None = Query(default=None),
    ) -> StreamingResponse:
        """Chunked NDJSON stream of Topic.ORDER_UPDATE events for CLI monitoring."""
        edge = _get_edge(request)
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=256)

        async def _on_event(event: Event) -> None:
            record = {
                "timestamp": datetime.now(IST).isoformat(),
                "meta": event.meta,
                "order": {
                    "order_id": event.payload.order_id,
                    "exchange": event.payload.exchange,
                    "symbol": event.payload.symbol,
                    "side": event.payload.side.value if event.payload.side else None,
                    "quantity": event.payload.quantity,
                    "filled_qty": event.payload.filled_qty,
                    "unfilled_qty": event.payload.unfilled_qty,
                    "avg_fill_price": event.payload.avg_fill_price,
                    "status": event.payload.status.value,
                    "is_paper": event.payload.is_paper,
                },
            }
            line = json.dumps(record) + "\n"
            if queue.full():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            queue.put_nowait(line)

        sub = edge.order_manager.register_listener(
            _on_event,
            strategy_id=strategy_id,
            policy=QueuePolicy.FIFO,
            name="api_order_stream",
        )

        async def _generator() -> AsyncIterator[str]:
            try:
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        chunk = await asyncio.wait_for(queue.get(), timeout=15.0)
                        yield chunk
                    except TimeoutError:
                        yield json.dumps({"heartbeat": datetime.now(IST).isoformat()}) + "\n"
            finally:
                await edge.order_manager.unregister_listener(sub)

        return StreamingResponse(_generator(), media_type="application/x-ndjson")

    @api.get("/orders/{order_id}")
    async def get_order(request: Request, order_id: str) -> dict[str, Any]:
        edge = _get_edge(request)
        managed = edge.order_manager.get_order(order_id)
        if managed is None:
            raise HTTPException(status_code=404, detail=f"Order not found: {order_id}")
        return managed.to_dict()

    # ------------------------------------------------------------------
    # Positions & P&L (PositionManager)
    # ------------------------------------------------------------------

    @api.get("/positions")
    async def list_positions(
        request: Request,
        strategy_id: str | None = Query(default=None),
        paper: bool | None = Query(default=None),
        include_flat: bool = Query(default=False),
        with_ltp: bool = Query(default=True),
    ) -> list[dict[str, Any]]:
        edge = _get_edge(request)
        return await edge.position_manager.valuate_positions(
            strategy_id=strategy_id,
            is_paper=paper,
            include_flat=include_flat,
            fetch_ltp=with_ltp,
        )

    @api.get("/positions/groups")
    async def list_position_groups(
        request: Request,
        strategy_id: str | None = Query(default=None),
        paper: bool | None = Query(default=None),
        include_flat: bool = Query(default=True),
    ) -> list[dict[str, Any]]:
        edge = _get_edge(request)
        list_fn = getattr(edge.position_manager, "list_order_groups", None)
        if not callable(list_fn):
            return []
        return list_fn(
            strategy_id=strategy_id,
            is_paper=paper,
            include_flat=include_flat,
        )

    @api.post("/positions/sync")
    async def sync_positions(request: Request) -> dict[str, Any]:
        edge = _get_edge(request)
        try:
            synced = await edge.position_manager.sync_live_positions()
            return {"synced": synced}
        except Exception as exc:
            logger.exception("Failed to sync broker positions")
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    # ------------------------------------------------------------------
    # Real-Time Ticks (TickStreamer + Synthetic Publish)
    # ------------------------------------------------------------------

    @api.post("/ticks/subscribe")
    async def subscribe_ticks(request: Request, body: TickSubscriptionBody) -> dict[str, Any]:
        edge = _get_edge(request)
        try:
            ref_count = await edge.tick_streamer.subscribe(
                body.exchange,
                body.symbol,
                mode=body.mode,
            )
            return {
                "exchange": body.exchange.upper(),
                "symbol": body.symbol.upper(),
                "mode": body.mode.value,
                "ref_count": ref_count,
                "stream_connected": edge.tick_streamer.is_stream_connected,
            }
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            logger.exception("Failed to subscribe ticks for %s:%s", body.exchange, body.symbol)
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @api.post("/ticks/unsubscribe")
    async def unsubscribe_ticks(
        request: Request,
        exchange: str = Query(...),
        symbol: str = Query(...),
        force: bool = Query(default=False),
    ) -> dict[str, Any]:
        edge = _get_edge(request)
        remaining = await edge.tick_streamer.unsubscribe(exchange, symbol, force=force)
        return {
            "exchange": exchange.upper(),
            "symbol": symbol.upper(),
            "ref_count": remaining,
        }

    @api.post("/ticks/publish")
    async def publish_tick(request: Request, body: PublishTickBody) -> dict[str, Any]:
        edge = _get_edge(request)
        try:
            tick = _build_synthetic_tick(edge, body)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        key = f"{tick.exchange}:{tick.symbol}"
        edge.msg_bus.publish(
            topic=Topic.TICK,
            payload=tick,
            key=key,
            source="synthetic_tick",
            meta={
                "exchange": tick.exchange,
                "symbol": tick.symbol,
                "synthetic": True,
            },
        )
        return {
            "published": True,
            "topic": Topic.TICK.value,
            "key": key,
            "ltp": tick.ltp,
            "timestamp": tick.timestamp.isoformat(),
        }

    @api.get("/ticks/status")
    async def tick_status(request: Request) -> dict[str, Any]:
        edge = _get_edge(request)
        return edge.tick_streamer.status()

    @api.get("/ticks/stream")
    async def stream_ticks(
        request: Request,
        exchange: str | None = Query(default=None),
        symbol: str | None = Query(default=None),
        mode: TickMode = Query(default=TickMode.QUOTE),
    ) -> StreamingResponse:
        """
        Chunked NDJSON stream of live Topic.TICK events.
        Automatically subscribes/unsubscribes when exchange & symbol are provided.
        """
        edge = _get_edge(request)
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=512)
        auto_subscribed = False

        if exchange and symbol:
            try:
                await edge.tick_streamer.subscribe(exchange, symbol, mode=mode)
                auto_subscribed = True
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc

        async def _on_tick(event: Event) -> None:
            line = json.dumps(edge.tick_streamer.serialize_tick(event.payload)) + "\n"
            if queue.full():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            queue.put_nowait(line)

        sub = edge.tick_streamer.register_listener(
            _on_tick,
            exchange=exchange,
            symbol=symbol,
            policy=QueuePolicy.LATEST_BY_KEY,
            name="api_tick_stream",
        )

        async def _generator() -> AsyncIterator[str]:
            try:
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        chunk = await asyncio.wait_for(queue.get(), timeout=15.0)
                        yield chunk
                    except TimeoutError:
                        yield json.dumps({"heartbeat": datetime.now(IST).isoformat()}) + "\n"
            finally:
                await edge.tick_streamer.unregister_listener(sub)
                if auto_subscribed and exchange and symbol:
                    await edge.tick_streamer.unsubscribe(exchange, symbol)

        return StreamingResponse(_generator(), media_type="application/x-ndjson")

    # ------------------------------------------------------------------
    # Strategies (StrategyManager)
    # ------------------------------------------------------------------

    @api.get("/strategies")
    async def list_strategies(request: Request) -> list[dict[str, Any]]:
        edge = _get_edge(request)
        return edge.strategy_manager.list_strategies()

    @api.post("/strategies")
    async def register_strategy(request: Request, body: RegisterStrategyBody) -> dict[str, Any]:
        edge = _get_edge(request)
        try:
            runner = edge.strategy_manager.register_from_spec(
                strategy_id=body.strategy_id,
                class_path=body.class_path,
                config=body.config,
                paper=body.paper,
                replace=body.replace,
            )
            if body.auto_start:
                return await edge.strategy_manager.start_strategy(body.strategy_id)
            return runner.to_dict()
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            logger.exception("Failed to register strategy %s", body.strategy_id)
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @api.get("/strategies/{strategy_id}")
    async def get_strategy(request: Request, strategy_id: str) -> dict[str, Any]:
        edge = _get_edge(request)
        try:
            return edge.strategy_manager.get_strategy(strategy_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @api.post("/strategies/{strategy_id}/start")
    async def start_strategy(request: Request, strategy_id: str) -> dict[str, Any]:
        edge = _get_edge(request)
        try:
            return await edge.strategy_manager.start_strategy(strategy_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @api.post("/strategies/{strategy_id}/pause")
    async def pause_strategy(request: Request, strategy_id: str) -> dict[str, Any]:
        edge = _get_edge(request)
        try:
            return await edge.strategy_manager.pause_strategy(strategy_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @api.post("/strategies/{strategy_id}/resume")
    async def resume_strategy(request: Request, strategy_id: str) -> dict[str, Any]:
        edge = _get_edge(request)
        try:
            return await edge.strategy_manager.resume_strategy(strategy_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @api.post("/strategies/{strategy_id}/stop")
    async def stop_strategy(request: Request, strategy_id: str) -> dict[str, Any]:
        edge = _get_edge(request)
        try:
            return await edge.strategy_manager.stop_strategy(strategy_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc


app = create_api_app()