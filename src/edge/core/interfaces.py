from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Any

from edge.core.models import (
    Candle,
    CreateOrderRequest,
    Instrument,
    ModifyOrderRequest,
    Order,
    OrderVariety,
    Tick,
    TickMode,
)


class EdgeException(Exception):
    """Base exception class for the Edge application."""
    pass


OrderUpdateCallback = Callable[[Order], Awaitable[None]]
ReconnectCallback = Callable[[], Awaitable[Any]]


class OrderUpdateProvider:
    """Broker-agnostic real-time order status feed contract."""

    @property
    def is_connected(self) -> bool:
        return False

    def set_handlers(
        self,
        *,
        on_order_update: OrderUpdateCallback | None = None,
        on_reconnect: ReconnectCallback | None = None,
    ) -> None:
        raise NotImplementedError("set_handlers() must be implemented by subclasses.")

    async def start(self) -> None:
        raise NotImplementedError("start() must be implemented by subclasses.")

    async def stop(self) -> None:
        raise NotImplementedError("stop() must be implemented by subclasses.")


TickCallback = Callable[[Tick], Awaitable[None]]


class TickProvider:
    """Broker-agnostic real-time market tick feed contract."""

    @property
    def is_connected(self) -> bool:
        return False

    def set_handlers(
        self,
        *,
        on_tick: TickCallback | None = None,
        on_reconnect: ReconnectCallback | None = None,
    ) -> None:
        raise NotImplementedError("set_handlers() must be implemented by subclasses.")

    async def start(self) -> None:
        raise NotImplementedError("start() must be implemented by subclasses.")

    async def stop(self) -> None:
        raise NotImplementedError("stop() must be implemented by subclasses.")

    async def subscribe(
        self,
        exchange: str,
        symbol: str,
        *,
        mode: TickMode = TickMode.QUOTE,
    ) -> None:
        raise NotImplementedError("subscribe() must be implemented by subclasses.")

    async def unsubscribe(
        self,
        exchange: str,
        symbol: str,
        *,
        mode: TickMode = TickMode.QUOTE,
    ) -> None:
        raise NotImplementedError("unsubscribe() must be implemented by subclasses.")

class BrokerClient:
    def __init__(self) -> None:
        ...

    async def initialize(self, force_refresh_instruments: bool = False) -> None:
        """Authenticates and loads master instruments."""
        raise NotImplementedError("initialize() must be implemented by subclasses.")

    async def close(self) -> None:
        """Closes the broker session."""
        raise NotImplementedError("close() must be implemented by subclasses.")

    @property
    def order_update_provider(self) -> OrderUpdateProvider:
        """Returns the broker's real-time order update provider."""
        raise NotImplementedError("order_update_provider must be implemented by subclasses.")

    @property
    def tick_provider(self) -> TickProvider:
        """Returns the broker's real-time market tick provider."""
        raise NotImplementedError("tick_provider must be implemented by subclasses.")


    async def place_order(self, request: CreateOrderRequest) -> str:
        """Submits a new order and returns the broker order_id."""
        raise NotImplementedError("place_order() must be implemented by subclasses.")

    async def modify_order(self, request: ModifyOrderRequest) -> str:
        """Modifies an active order and returns the broker order_id."""
        raise NotImplementedError("modify_order() must be implemented by subclasses.")

    async def cancel_order(self, order_id: str, variety: OrderVariety = OrderVariety.NORMAL) -> str:
        """Cancels an active order and returns the broker order_id."""
        raise NotImplementedError("cancel_order() must be implemented by subclasses.")

    async def get_order_book(self) -> list[Order]:
        """Fetches today's order book."""
        raise NotImplementedError("get_order_book() must be implemented by subclasses.")

    async def get_order(self, order_id: str) -> Order | None:
        """Fetches a single order by order_id."""
        raise NotImplementedError("get_order() must be implemented by subclasses.")

    async def get_ltp(self, exchange: str, symbol: str) -> float:
        """Fetches the last traded price for an instrument."""
        raise NotImplementedError("get_ltp() must be implemented by subclasses.")

    async def get_candles(
        self,
        exchange: str,
        symbol: str,
        interval: int,
        start: datetime,
        end: datetime,
        include_incomplete: bool = False,
        now_time: datetime | None = None,
    ) -> list[Candle]:
        """Fetches historical candles within the query window."""
        raise NotImplementedError("get_candles() must be implemented by subclasses.")

    def get_instrument_by_token(self, token: str) -> Instrument | None:
        """Returns the instrument matching the given token."""
        raise NotImplementedError("get_instrument_by_token() must be implemented by subclasses.")

    def get_instrument_by_symbol(self, exchange: str, symbol: str) -> Instrument | None:
        """Returns the instrument matching the given exchange and trading symbol."""
        raise NotImplementedError("get_instrument_by_symbol() must be implemented by subclasses.")

    def find_instruments(self, filter_func: Callable[[Instrument], bool]) -> list[Instrument]:
        """Filters all instruments matching the predicate."""
        raise NotImplementedError("find_instruments() must be implemented by subclasses.")
    
    async def get_positions(self) -> list[Position]:
        """Fetches live open/day positions from the broker."""
        return []    