from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
import os
from typing import Any

from edge.angel_broker.candle_provider import AngelCandleProvider
from edge.angel_broker.instrument_provider import InstrumentProvider
from edge.angel_broker.order_handler import AngelOrderHandler
from edge.angel_broker.order_stream import AngelOrderStream
from edge.angel_broker.session import AngelSession
from edge.core.interfaces import BrokerClient, OrderUpdateProvider
from edge.core.models import (
    Candle,
    CreateOrderRequest,
    Instrument,
    ModifyOrderRequest,
    Order,
    OrderVariety,
)


class AngelBrokerClient(BrokerClient):
    """Unified BrokerClient implementation for Angel One SmartAPI."""

    def __init__(
        self,
        api_key: str | None = None,
        client_code: str | None = None,
        password: str | None = None,
        totp_secret: str | None = None,
        cache_dir: str = ".edge_cache",
        completion_buffer_sec: int = 2,
    ) -> None:
        super().__init__()
        api_key = api_key or os.getenv("ANGEL_API_KEY", "")
        client_code = client_code or os.getenv("ANGEL_CLIENT_CODE", "")
        pwd = password or os.getenv("ANGEL_PASSWORD") or os.getenv("ANGEL_PIN", "")
        totp_secret = totp_secret or os.getenv("ANGEL_TOTP_SECRET", "")

        if not all([api_key, client_code, pwd, totp_secret]):
            raise ValueError(
                "Missing Angel credentials. Provide via constructor or "
                "ANGEL_API_KEY, ANGEL_CLIENT_CODE, ANGEL_PASSWORD, ANGEL_TOTP_SECRET env vars."
            )

        self._session = AngelSession(
            api_key=api_key,
            client_code=client_code,
            password=pwd,
            totp_secret=totp_secret,
        )
        self._instrument_provider = InstrumentProvider(cache_dir=cache_dir)
        self._candle_provider = AngelCandleProvider(
            session=self._session,
            instrument_provider=self._instrument_provider,
            completion_buffer_sec=completion_buffer_sec,
        )
        self._order_handler = AngelOrderHandler(
            session=self._session,
            instrument_provider=self._instrument_provider,
        )
        self._order_stream = AngelOrderStream(
            session=self._session,
            instrument_provider=self._instrument_provider,
        )

    async def initialize(self, force_refresh_instruments: bool = False) -> None:
        await self._instrument_provider.load(force_refresh=force_refresh_instruments)
        await self._session.get_handle()

    async def close(self) -> None:
        await self._order_stream.stop()
        await self._session.logout()

    @property
    def order_update_provider(self) -> OrderUpdateProvider:
        return self._order_stream

    # ------------------------------------------------------------------
    # Orders
    # ------------------------------------------------------------------

    async def place_order(self, request: CreateOrderRequest) -> str:
        return await self._order_handler.place_order(request)

    async def modify_order(self, request: ModifyOrderRequest) -> str:
        return await self._order_handler.modify_order(request)

    async def cancel_order(
        self,
        order_id: str,
        variety: OrderVariety = OrderVariety.NORMAL,
    ) -> str:
        return await self._order_handler.cancel_order(order_id, variety=variety)

    async def get_order_book(self) -> list[Order]:
        return await self._order_handler.get_order_book()

    async def get_order(self, order_id: str) -> Order | None:
        return await self._order_handler.get_order(order_id)

    async def get_trade_book(self) -> list[dict[str, Any]]:
        return await self._order_handler.get_trade_book()

    async def get_positions(self) -> list[dict[str, Any]]:
        return await self._order_handler.get_positions()

    async def get_holdings(self) -> list[dict[str, Any]]:
        return await self._order_handler.get_holdings()

    async def get_funds(self) -> dict[str, Any]:
        return await self._order_handler.get_funds()

    # ------------------------------------------------------------------
    # Market Data & Candles
    # ------------------------------------------------------------------

    async def get_ltp(self, exchange: str, symbol: str) -> float:
        return await self._candle_provider.get_ltp(exchange, symbol)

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
        return await self._candle_provider.get_candles(
            exchange=exchange,
            symbol=symbol,
            interval=interval,
            start=start,
            end=end,
            include_incomplete=include_incomplete,
            now_time=now_time,
        )

    # ------------------------------------------------------------------
    # Instruments
    # ------------------------------------------------------------------

    def get_instrument_by_token(self, token: str) -> Instrument | None:
        return self._instrument_provider.get_by_token(token)

    def get_instrument_by_symbol(self, exchange: str, symbol: str) -> Instrument | None:
        return self._instrument_provider.get_by_exchange_symbol(exchange, symbol)

    def find_instruments(self, filter_func: Callable[[Instrument], bool]) -> list[Instrument]:
        return self._instrument_provider.find(filter_func)