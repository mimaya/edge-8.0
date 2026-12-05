from __future__ import annotations

from abc import ABC
from collections.abc import Awaitable, Callable
from datetime import datetime
import logging
from typing import Any

from edge.core.models import (
    Candle,
    CreateOrderRequest,
    Instrument,
    ModifyOrderRequest,
    Order,
    OrderSide,
    OrderType,
    OrderVariety,
    Position,
    ProductType,
    Tick,
    TickMode,
)


class StrategyContext:
    """
    Scoped runtime facade passed to each strategy by StrategyManager.
    Automatically stamps `strategy_id`, enforces paper/live mode, supports
    order `group_id` tagging, and tracks subscriptions/jobs for leak-free teardown.
    """

    def __init__(
        self,
        *,
        strategy_id: str,
        paper: bool,
        broker_client: Any,
        order_manager: Any,
        position_manager: Any,
        tick_streamer: Any,
        candle_streamer: Any,
        scheduler: Any,
    ) -> None:
        self.strategy_id = strategy_id
        self.paper = paper
        self._broker = broker_client
        self._orders = order_manager
        self._positions = position_manager
        self._ticks = tick_streamer
        self._candles = candle_streamer
        self._scheduler = scheduler
        self.log = logging.getLogger(f"edge.strategy.{strategy_id}")

        self._active_tick_keys: set[tuple[str, str]] = set()
        self._scheduled_jobs: set[str] = set()

    # --- Market Data & Instruments ---

    def get_instrument(self, exchange: str, symbol: str) -> Instrument | None:
        return self._broker.get_instrument_by_symbol(
            exchange.strip().upper(),
            symbol.strip().upper(),
        )

    def find_instruments(self, predicate: Callable[[Instrument], bool]) -> list[Instrument]:
        return self._broker.find_instruments(predicate)

    async def get_ltp(self, exchange: str, symbol: str) -> float:
        return await self._broker.get_ltp(exchange.strip().upper(), symbol.strip().upper())

    async def get_candles(
        self,
        exchange: str,
        symbol: str,
        interval: int,
        start: datetime,
        end: datetime,
        include_incomplete: bool = False,
    ) -> list[Candle]:
        return await self._broker.get_candles(
            exchange=exchange.strip().upper(),
            symbol=symbol.strip().upper(),
            interval=interval,
            start=start,
            end=end,
            include_incomplete=include_incomplete,
        )

    async def subscribe_ticks(
        self,
        exchange: str,
        symbol: str,
        mode: TickMode = TickMode.QUOTE,
    ) -> None:
        ex = exchange.strip().upper()
        inst = self._broker.get_instrument_by_symbol(ex, symbol.strip().upper())
        canonical_sym = inst.symbol.upper() if inst is not None else symbol.strip().upper()
        key = (ex, canonical_sym)
        if key in self._active_tick_keys:
            return
        await self._ticks.subscribe(ex, canonical_sym, mode=mode)
        self._active_tick_keys.add(key)

    async def unsubscribe_ticks(self, exchange: str, symbol: str) -> None:
        ex = exchange.strip().upper()
        inst = self._broker.get_instrument_by_symbol(ex, symbol.strip().upper())
        canonical_sym = inst.symbol.upper() if inst is not None else symbol.strip().upper()
        key = (ex, canonical_sym)
        if key not in self._active_tick_keys:
            return
        self._active_tick_keys.discard(key)
        await self._ticks.unsubscribe(ex, canonical_sym)

    def schedule_every(
        self,
        name: str,
        callback: Callable[[], Awaitable[Any]],
        interval: float,
    ) -> str:
        scoped_name = f"strategy:{self.strategy_id}:{name}"
        self._scheduler.schedule_every(name=scoped_name, callback=callback, interval=interval)
        self._scheduled_jobs.add(scoped_name)
        return scoped_name

    async def cleanup_resources(self) -> None:
        """Releases any tick subscriptions or scheduler jobs still held by this strategy."""
        for scoped_name in list(self._scheduled_jobs):
            for method_name in ("cancel_job", "remove_job", "unschedule", "cancel"):
                cancel_fn = getattr(self._scheduler, method_name, None)
                if callable(cancel_fn):
                    try:
                        cancel_fn(scoped_name)
                    except Exception:
                        self.log.exception("Failed to cancel scheduled job '%s'", scoped_name)
                    break
        self._scheduled_jobs.clear()

        for ex, sym in list(self._active_tick_keys):
            try:
                await self._ticks.unsubscribe(ex, sym)
            except Exception:
                self.log.exception(
                    "Failed to release tick subscription %s:%s during cleanup",
                    ex,
                    sym,
                )
        self._active_tick_keys.clear()

    # --- Scoped Order Execution ---

    async def buy(
        self,
        exchange: str,
        symbol: str,
        quantity: int,
        *,
        order_type: OrderType = OrderType.MARKET,
        product_type: ProductType = ProductType.INTRADAY,
        variety: OrderVariety = OrderVariety.NORMAL,
        price: float | None = None,
        trigger_price: float | None = None,
        order_tag: str | None = None,
        group_id: str | None = None,
    ):
        req = CreateOrderRequest(
            exchange=exchange,
            symbol=symbol,
            side=OrderSide.BUY,
            quantity=quantity,
            order_type=order_type,
            product_type=product_type,
            variety=variety,
            price=price,
            trigger_price=trigger_price,
            order_tag=order_tag,
            paper=self.paper,
        )
        return await self._orders.place_order(
            req,
            strategy_id=self.strategy_id,
            group_id=group_id,
        )

    async def sell(
        self,
        exchange: str,
        symbol: str,
        quantity: int,
        *,
        order_type: OrderType = OrderType.MARKET,
        product_type: ProductType = ProductType.INTRADAY,
        variety: OrderVariety = OrderVariety.NORMAL,
        price: float | None = None,
        trigger_price: float | None = None,
        order_tag: str | None = None,
        group_id: str | None = None,
    ):
        req = CreateOrderRequest(
            exchange=exchange,
            symbol=symbol,
            side=OrderSide.SELL,
            quantity=quantity,
            order_type=order_type,
            product_type=product_type,
            variety=variety,
            price=price,
            trigger_price=trigger_price,
            order_tag=order_tag,
            paper=self.paper,
        )
        return await self._orders.place_order(
            req,
            strategy_id=self.strategy_id,
            group_id=group_id,
        )

    async def modify_order(self, request: ModifyOrderRequest):
        return await self._orders.modify_order(request, strategy_id=self.strategy_id)

    async def cancel_order(self, order_id: str, variety: OrderVariety = OrderVariety.NORMAL):
        return await self._orders.cancel_order(
            order_id,
            variety=variety,
            strategy_id=self.strategy_id,
        )

    # --- Scoped State Queries ---

    def list_orders(self, *, group_id: str | None = None, active_only: bool = False):
        return self._orders.list_orders(
            strategy_id=self.strategy_id,
            group_id=group_id,
            active_only=active_only,
        )

    def list_positions(self, *, include_flat: bool = False) -> list[Position]:
        return self._positions.list_positions(
            strategy_id=self.strategy_id,
            is_paper=self.paper,
            include_flat=include_flat,
        )

    def get_order_group(self, group_id: str):
        get_fn = getattr(self._positions, "get_order_group", None)
        if not callable(get_fn):
            return None
        return get_fn(
            strategy_id=self.strategy_id,
            group_id=group_id,
            is_paper=self.paper,
        )

    def list_order_groups(self, *, include_flat: bool = True):
        list_fn = getattr(self._positions, "list_order_groups", None)
        if not callable(list_fn):
            return []
        return list_fn(
            strategy_id=self.strategy_id,
            is_paper=self.paper,
            include_flat=include_flat,
        )


class BaseStrategy(ABC):
    """
    Base class for all Edge strategies.
    Override only the lifecycle and event hooks you need.
    """

    def __init__(
        self,
        strategy_id: str,
        config: dict[str, Any] | None = None,
        *,
        paper: bool = True,
    ) -> None:
        self.strategy_id = strategy_id
        self.config = config or {}
        self.paper = paper
        self.ctx: StrategyContext | None = None

    def bind(self, ctx: StrategyContext) -> None:
        self.ctx = ctx

    # --- Lifecycle Hooks ---

    async def on_start(self) -> None:
        """Called once when StrategyManager starts this strategy (subscribe feeds here)."""

    async def on_stop(self) -> None:
        """Called once when StrategyManager stops this strategy (cleanup/flatten here)."""

    # --- Market & Execution Event Hooks ---

    async def on_tick(self, tick: Tick) -> None:
        """Called on every incoming tick for subscribed instruments."""

    async def on_candle(self, candle: Candle) -> None:
        """Called when a subscribed timeframe bar closes."""

    async def on_order_update(self, order: Order, meta: dict[str, Any]) -> None:
        """Called when an order belonging to this strategy changes state or fills."""

    def status(self) -> dict[str, Any]:
        """Optional custom telemetry surfaced in /strategies status."""
        return {}
