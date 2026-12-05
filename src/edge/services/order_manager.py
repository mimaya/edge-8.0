from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass, field
from datetime import datetime
import logging
from typing import Any
import uuid

from edge.core.interfaces import BrokerClient
from edge.core.models import (
    CreateOrderRequest,
    ModifyOrderRequest,
    Order,
    OrderStatus,
    OrderType,
    OrderVariety,
)
from edge.core.msg_bus import EventHandler, MsgBus, QueuePolicy, Subscription, Topic
from edge.core.utils import IST, now

logger = logging.getLogger("edge.order_manager")

TERMINAL_ORDER_STATUSES = {
    OrderStatus.COMPLETE,
    OrderStatus.CANCELLED,
    OrderStatus.REJECTED,
}

VALID_ORDER_VARIETIES = {
    OrderVariety.NORMAL,
    OrderVariety.STOPLOSS,
    OrderVariety.ROBO,
}


@dataclass
class ManagedOrder:
    order_id: str
    strategy_id: str
    order: Order
    group_id: str | None = None
    is_paper: bool = False
    last_reported_filled_qty: float = 0.0
    terminal_emitted: bool = False
    created_at: datetime = field(default_factory=lambda: now(IST))
    updated_at: datetime = field(default_factory=lambda: now(IST))

    @property
    def is_terminal(self) -> bool:
        return self.order.status in TERMINAL_ORDER_STATUSES

    def to_dict(self) -> dict[str, Any]:
        order_dict = asdict(self.order)
        for k, v in list(order_dict.items()):
            if hasattr(v, "value"):
                order_dict[k] = v.value
            elif isinstance(v, datetime):
                order_dict[k] = v.isoformat()
        return {
            "order_id": self.order_id,
            "strategy_id": self.strategy_id,
            "group_id": self.group_id,
            "is_paper": self.is_paper,
            "is_terminal": self.is_terminal,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
            "order": order_dict,
        }


class OrderManager:
    """
    Broker-agnostic order execution wrapper, per-order paper trader, state tracker,
    and Topic.ORDER_UPDATE event publisher.
    """

    def __init__(
        self,
        broker_client: BrokerClient,
        msg_bus: MsgBus,
    ) -> None:
        self._broker = broker_client
        self._msg_bus = msg_bus
        self._lock = asyncio.Lock()
        self._orders: dict[str, ManagedOrder] = {}

    # ------------------------------------------------------------------
    # Listener Registration (Topic.ORDER_UPDATE)
    # ------------------------------------------------------------------

    def register_listener(
        self,
        handler: EventHandler,
        *,
        strategy_id: str | None = None,
        policy: QueuePolicy = QueuePolicy.FIFO,
        name: str | None = None,
    ) -> Subscription:
        return self._msg_bus.subscribe(
            topic=Topic.ORDER_UPDATE,
            handler=handler,
            key=strategy_id,
            queue_policy=policy,
            name=name or f"order_listener:{strategy_id or '*'}",
        )

    async def unregister_listener(self, subscription: Subscription) -> None:
        await self._msg_bus.unsubscribe(subscription)

    # ------------------------------------------------------------------
    # Place / Modify / Cancel Wrappers
    # ------------------------------------------------------------------

    async def place_order(
        self,
        request: CreateOrderRequest,
        *,
        strategy_id: str = "manual",
        group_id: str | None = None,
    ) -> ManagedOrder:
        exchange = request.exchange.strip().upper()
        symbol = request.symbol.strip().upper()
        normalized_group = group_id.strip() if group_id and group_id.strip() else None

        instrument = self._broker.get_instrument_by_symbol(exchange, symbol)
        if instrument is None:
            raise ValueError(f"Instrument not found for {exchange}:{symbol}")

        if request.quantity <= 0:
            raise ValueError(f"Order quantity must be positive, got {request.quantity}")

        if instrument.lot_size > 1 and (request.quantity % instrument.lot_size) != 0:
            raise ValueError(
                f"Quantity {request.quantity} for {exchange}:{symbol} must be a multiple of lot_size ({instrument.lot_size})"
            )

        effective_tag = (request.order_tag or normalized_group or strategy_id)[:19]
        tagged_request = CreateOrderRequest(
            exchange=exchange,
            symbol=symbol,
            side=request.side,
            quantity=request.quantity,
            order_type=request.order_type,
            product_type=request.product_type,
            variety=request.variety,
            time_in_force=request.time_in_force,
            price=request.price,
            trigger_price=request.trigger_price,
            order_tag=effective_tag,
            paper=request.paper,
            allow_lpp_retry=request.allow_lpp_retry,
            max_lpp_adjustment=request.max_lpp_adjustment,
        )

        if tagged_request.paper:
            return await self._place_paper_order(
                strategy_id,
                tagged_request,
                instrument.lot_size,
                group_id=normalized_group,
            )

        order_id = await self._broker.place_order(tagged_request)
        ts = now(IST)

        initial_order = Order(
            order_id=order_id,
            exchange=exchange,
            symbol=symbol,
            side=tagged_request.side,
            quantity=tagged_request.quantity,
            status=OrderStatus.OPEN_PENDING,
            variety=tagged_request.variety,
            order_type=tagged_request.order_type,
            product_type=tagged_request.product_type,
            lot_size=instrument.lot_size,
            time_in_force=tagged_request.time_in_force,
            price=tagged_request.price,
            trigger_price=tagged_request.trigger_price,
            order_tag=effective_tag,
            filled_qty=0.0,
            unfilled_qty=float(tagged_request.quantity),
            created_at=ts,
            updated_at=ts,
            is_paper=False,
        )

        managed = ManagedOrder(
            order_id=order_id,
            strategy_id=strategy_id,
            order=initial_order,
            group_id=normalized_group,
            is_paper=False,
            created_at=ts,
            updated_at=ts,
        )

        async with self._lock:
            self._orders[order_id] = managed

        self._emit_order_event(managed, event_kind="SUBMITTED")
        logger.info(
            "Order placed | strategy=%s group=%s order_id=%s %s %s:%s qty=%d",
            strategy_id,
            normalized_group or "-",
            order_id,
            tagged_request.side.value,
            exchange,
            symbol,
            tagged_request.quantity,
        )
        return managed

    async def modify_order(
        self,
        request: ModifyOrderRequest,
        *,
        strategy_id: str | None = None,
    ) -> ManagedOrder:
        managed = self._orders.get(request.order_id)
        owner_id = strategy_id or (managed.strategy_id if managed else "manual")

        if managed is not None and managed.is_paper:
            return await self._modify_paper_order(managed, request)

        order_id = await self._broker.modify_order(request)
        ts = now(IST)

        async with self._lock:
            if managed is None:
                fetched = await self._broker.get_order(order_id)
                order_obj = fetched or Order(
                    order_id=order_id,
                    exchange=request.exchange.upper(),
                    symbol=request.symbol.upper(),
                    side=None,
                    quantity=request.quantity or 0,
                    status=OrderStatus.MODIFIED,
                    variety=request.variety,
                    order_type=request.order_type,
                    product_type=request.product_type,
                    price=request.price,
                    trigger_price=request.trigger_price,
                    updated_at=ts,
                )
                if order_obj.variety not in VALID_ORDER_VARIETIES:
                    order_obj.variety = (
                        request.variety if request.variety in VALID_ORDER_VARIETIES else OrderVariety.NORMAL
                    )
                managed = ManagedOrder(
                    order_id=order_id,
                    strategy_id=owner_id,
                    order=order_obj,
                    is_paper=False,
                    created_at=ts,
                    updated_at=ts,
                )
                self._orders[order_id] = managed
            else:
                if request.quantity is not None:
                    managed.order.quantity = request.quantity
                    managed.order.unfilled_qty = max(
                        0.0, float(request.quantity) - managed.order.filled_qty
                    )
                if request.price is not None:
                    managed.order.price = request.price
                if request.trigger_price is not None:
                    managed.order.trigger_price = request.trigger_price
                if request.order_type is not None:
                    managed.order.order_type = request.order_type
                managed.order.status = OrderStatus.MODIFIED
                managed.order.updated_at = ts
                managed.updated_at = ts

        self._emit_order_event(managed, event_kind="MODIFIED")
        logger.info("Order modified | strategy=%s order_id=%s", owner_id, order_id)
        return managed

    async def cancel_order(
        self,
        order_id: str,
        *,
        variety: OrderVariety = OrderVariety.NORMAL,
        strategy_id: str | None = None,
    ) -> ManagedOrder:
        managed = self._orders.get(order_id)
        owner_id = strategy_id or (managed.strategy_id if managed else "manual")

        if managed is not None and managed.is_paper:
            return await self._cancel_paper_order(managed)

        raw_variety = managed.order.variety if (managed and managed.order.variety) else variety
        resolved_variety = raw_variety if raw_variety in VALID_ORDER_VARIETIES else OrderVariety.NORMAL

        await self._broker.cancel_order(order_id, variety=resolved_variety)
        ts = now(IST)

        async with self._lock:
            if managed is None:
                fetched = await self._broker.get_order(order_id)
                order_obj = fetched or Order(
                    order_id=order_id,
                    exchange="",
                    symbol="",
                    side=None,
                    quantity=0,
                    status=OrderStatus.CANCELLED,
                    variety=resolved_variety,
                    updated_at=ts,
                )
                order_obj.status = OrderStatus.CANCELLED
                managed = ManagedOrder(
                    order_id=order_id,
                    strategy_id=owner_id,
                    order=order_obj,
                    is_paper=False,
                    created_at=ts,
                    updated_at=ts,
                )
                self._orders[order_id] = managed
            else:
                managed.order.status = OrderStatus.CANCELLED
                managed.order.updated_at = ts
                managed.updated_at = ts

            pending_events = self._collect_state_transitions_locked(managed)

        for kind, extra in pending_events:
            self._emit_order_event(managed, event_kind=kind, extra_meta=extra)

        logger.info("Order cancelled | strategy=%s order_id=%s", owner_id, order_id)
        return managed

    # ------------------------------------------------------------------
    # Unified State Ingestion (Stream Push + OrderBook Poll)
    # ------------------------------------------------------------------

    async def on_broker_order_update(
        self,
        incoming: Order,
        *,
        source: str = "stream",
    ) -> ManagedOrder | None:
        if not incoming.order_id:
            return None

        pending_events: list[tuple[str, dict[str, Any] | None]] = []

        async with self._lock:
            managed = self._orders.get(incoming.order_id)
            if managed is None:
                inferred_strategy = (incoming.order_tag or "external").strip() or "external"
                if incoming.variety not in VALID_ORDER_VARIETIES:
                    incoming.variety = OrderVariety.NORMAL
                incoming.is_paper = False
                managed = ManagedOrder(
                    order_id=incoming.order_id,
                    strategy_id=inferred_strategy,
                    order=incoming,
                    is_paper=False,
                )
                self._orders[incoming.order_id] = managed
            else:
                if managed.is_paper or managed.is_terminal:
                    return managed
                incoming_filled = float(incoming.filled_qty or 0.0)
                if incoming_filled < managed.last_reported_filled_qty:
                    return managed

                if incoming.variety not in VALID_ORDER_VARIETIES:
                    incoming.variety = (
                        managed.order.variety
                        if managed.order.variety in VALID_ORDER_VARIETIES
                        else OrderVariety.NORMAL
                    )

                incoming.is_paper = False
                managed.order = incoming
                managed.updated_at = now(IST)

            pending_events = self._collect_state_transitions_locked(managed)

        for kind, extra in pending_events:
            self._emit_order_event(
                managed,
                event_kind=kind,
                extra_meta={**(extra or {}), "update_source": source},
            )

        return managed

    async def reconcile_now(self) -> int:
        active_live = [m for m in self._orders.values() if not m.is_terminal and not m.is_paper]
        if not active_live:
            return 0

        try:
            book = await self._broker.get_order_book()
        except Exception:
            logger.exception("Order book reconciliation failed; will retry on next poll.")
            return 0

        book_by_id = {o.order_id: o for o in book if o.order_id}
        updated = 0

        for managed in active_live:
            latest = book_by_id.get(managed.order_id)
            if latest is None:
                continue
            if (
                latest.filled_qty != managed.last_reported_filled_qty
                or latest.status != managed.order.status
            ):
                updated += 1
                await self.on_broker_order_update(latest, source="poll")

        return updated

    def _collect_state_transitions_locked(
        self,
        managed: ManagedOrder,
    ) -> list[tuple[str, dict[str, Any] | None]]:
        events: list[tuple[str, dict[str, Any] | None]] = []

        current_filled = float(managed.order.filled_qty or 0.0)
        if current_filled > managed.last_reported_filled_qty:
            fill_delta = current_filled - managed.last_reported_filled_qty
            managed.last_reported_filled_qty = current_filled
            events.append(
                (
                    "FILL",
                    {
                        "fill_delta": fill_delta,
                        "filled_qty": current_filled,
                        "fill_price": managed.order.avg_fill_price or managed.order.price or 0.0,
                    },
                )
            )

        if managed.is_terminal and not managed.terminal_emitted:
            managed.terminal_emitted = True
            events.append((managed.order.status.value, None))

        return events

    def _emit_order_event(
        self,
        managed: ManagedOrder,
        *,
        event_kind: str,
        extra_meta: dict[str, Any] | None = None,
    ) -> None:
        meta: dict[str, Any] = {
            "event": event_kind,
            "order_id": managed.order_id,
            "strategy_id": managed.strategy_id,
            "group_id": managed.group_id,
            "exchange": managed.order.exchange,
            "symbol": managed.order.symbol,
            "status": managed.order.status.value,
            "is_paper": managed.is_paper,
        }
        if extra_meta:
            meta.update(extra_meta)

        self._msg_bus.publish(
            topic=Topic.ORDER_UPDATE,
            payload=managed.order,
            key=managed.strategy_id,
            source="order_manager",
            meta=meta,
        )

    # ------------------------------------------------------------------
    # Paper Order Handlers
    # ------------------------------------------------------------------

    async def _place_paper_order(
        self,
        strategy_id: str,
        req: CreateOrderRequest,
        lot_size: int,
        *,
        group_id: str | None = None,
    ) -> ManagedOrder:
        ts = now(IST)
        order_id = f"paper_{uuid.uuid4().hex[:12]}"

        if req.order_type == OrderType.MARKET:
            fill_price = req.price or await self._broker.get_ltp(req.exchange, req.symbol)
            status = OrderStatus.COMPLETE
            filled_qty = float(req.quantity)
            unfilled_qty = 0.0
            avg_price = float(fill_price)
        else:
            status = OrderStatus.OPEN
            filled_qty = 0.0
            unfilled_qty = float(req.quantity)
            avg_price = None

        order_obj = Order(
            order_id=order_id,
            exchange=req.exchange,
            symbol=req.symbol,
            side=req.side,
            quantity=req.quantity,
            status=status,
            variety=req.variety,
            order_type=req.order_type,
            product_type=req.product_type,
            lot_size=lot_size,
            time_in_force=req.time_in_force,
            price=req.price,
            trigger_price=req.trigger_price,
            order_tag=req.order_tag,
            filled_qty=filled_qty,
            unfilled_qty=unfilled_qty,
            avg_fill_price=avg_price,
            created_at=ts,
            updated_at=ts,
            is_paper=True,
        )

        managed = ManagedOrder(
            order_id=order_id,
            strategy_id=strategy_id,
            order=order_obj,
            group_id=group_id,
            is_paper=True,
            created_at=ts,
            updated_at=ts,
        )

        async with self._lock:
            self._orders[order_id] = managed
            pending_events = self._collect_state_transitions_locked(managed)

        self._emit_order_event(managed, event_kind="SUBMITTED")
        for kind, extra in pending_events:
            self._emit_order_event(managed, event_kind=kind, extra_meta=extra)
        return managed

    async def _modify_paper_order(
        self,
        managed: ManagedOrder,
        request: ModifyOrderRequest,
    ) -> ManagedOrder:
        if managed.is_terminal:
            raise ValueError(f"Cannot modify terminal paper order {managed.order_id}")

        ts = now(IST)
        async with self._lock:
            if request.quantity is not None:
                managed.order.quantity = request.quantity
                managed.order.unfilled_qty = max(
                    0.0, float(request.quantity) - managed.order.filled_qty
                )
            if request.price is not None:
                managed.order.price = request.price
            if request.trigger_price is not None:
                managed.order.trigger_price = request.trigger_price
            if request.order_type is not None:
                managed.order.order_type = request.order_type

            managed.order.status = OrderStatus.MODIFIED
            managed.order.updated_at = ts
            managed.updated_at = ts

        self._emit_order_event(managed, event_kind="MODIFIED")

        if managed.order.order_type == OrderType.MARKET:
            fill_price = managed.order.price or await self._broker.get_ltp(
                managed.order.exchange, managed.order.symbol
            )
            async with self._lock:
                managed.order.status = OrderStatus.COMPLETE
                managed.order.filled_qty = float(managed.order.quantity)
                managed.order.unfilled_qty = 0.0
                managed.order.avg_fill_price = float(fill_price)
                pending_events = self._collect_state_transitions_locked(managed)

            for kind, extra in pending_events:
                self._emit_order_event(managed, event_kind=kind, extra_meta=extra)

        return managed

    async def _cancel_paper_order(self, managed: ManagedOrder) -> ManagedOrder:
        async with self._lock:
            if managed.is_terminal:
                return managed
            ts = now(IST)
            managed.order.status = OrderStatus.CANCELLED
            managed.order.updated_at = ts
            managed.updated_at = ts
            pending_events = self._collect_state_transitions_locked(managed)

        for kind, extra in pending_events:
            self._emit_order_event(managed, event_kind=kind, extra_meta=extra)
        return managed

    # ------------------------------------------------------------------
    # Queries
    # ------------------------------------------------------------------

    def get_order(self, order_id: str) -> ManagedOrder | None:
        return self._orders.get(str(order_id).strip())

    def list_orders(
        self,
        *,
        strategy_id: str | None = None,
        group_id: str | None = None,
        active_only: bool = False,
    ) -> list[ManagedOrder]:
        orders = list(self._orders.values())
        if strategy_id is not None:
            orders = [o for o in orders if o.strategy_id == strategy_id]
        if group_id is not None:
            orders = [o for o in orders if o.group_id == group_id]
        if active_only:
            orders = [o for o in orders if not o.is_terminal]
        return orders

    def has_active_live_orders(self) -> bool:
        return any(not m.is_terminal and not m.is_paper for m in self._orders.values())