from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime
from typing import Any

from edge.angel_broker.candle_provider import AngelCandleProvider
from edge.angel_broker.instrument_provider import InstrumentProvider
from edge.angel_broker.session import AngelSession
from edge.core.interfaces import BrokerClient
from edge.core.models import Candle, Instrument

logger = logging.getLogger("angel.broker_client")


class AngelBrokerClient(BrokerClient):
    """
    Unified Angel One Broker Client.

    Acts as the sole public gateway for your trading system:
    - Encapsulates low-level AngelSession authentication and auto-recovery.
    - Encapsulates InstrumentProvider for fast, in-memory O(1) scrip lookup.
    - Encapsulates AngelCandleProvider for rate-paced historical candle fetching.
    """

    def __init__(
        self,
        api_key: str,
        client_code: str,
        pwd: str,
        totp_secret: str,
        max_rate_per_sec: float = 2.8,  # Kept just below Angel's 3 req/sec candle limit
        completion_buffer_sec: int = 5,
        cache_dir: str = "var/data",
        **kwargs: Any,
    ) -> None:
        # 1. Private session management (auto-authenticates and manages tokens)
        self._session = AngelSession(
            api_key=api_key,
            client_code=client_code,
            password=pwd,
            totp_secret=totp_secret,
        )

        # 2. Instrument indexing (self-contained, no network credentials required)
        self._instrument_provider = InstrumentProvider(cache_dir=cache_dir)

        # 3. Market data engine (passes matching parameter names)
        self._candle_provider = AngelCandleProvider(
            session=self._session,
            instrument_provider=self._instrument_provider,
            max_rate_per_sec=max_rate_per_sec,
            completion_buffer_sec=completion_buffer_sec,
        )

    # ------------------------------------------------------------------
    # Lifecycle Management
    # ------------------------------------------------------------------

    async def initialize(self, force_refresh_instruments: bool = False) -> None:
        """
        Authenticates with SmartAPI and loads master instruments asynchronously.
        Guarantees that subsequent calls have active tokens and indexed instruments ready.
        """
        logger.info("Initializing AngelBrokerClient...")

        # 1. Warm up session handle
        await self._session.get_handle()

        # 2. Load and index instruments in background thread without freezing event loop
        await self._instrument_provider.load_instruments_async(force_refresh=force_refresh_instruments)

        logger.info("AngelBrokerClient ready.")

    async def close(self) -> None:
        """Gracefully terminates upstream SmartAPI session and clears state."""
        logger.info("Closing AngelBrokerClient...")
        await self._session.logout()

    # ------------------------------------------------------------------
    # Historical Candles & Market Data
    # ------------------------------------------------------------------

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
        """
        Fetches historical candles within the query window.
        Throttled strictly to prevent 429/rate-limit errors with exponential backoff on retries.
        """
        return await self._candle_provider.get_candles(
            exchange=exchange,
            symbol=symbol,
            interval=int(interval),
            from_dt=start,
            to_dt=end,
            include_incomplete=include_incomplete,
            now_time=now_time,
        )

    async def get_completed_candles(
        self,
        exchange: str,
        symbol: str,
        interval: int,
        start: datetime,
        end: datetime,
        now_time: datetime | None = None,
    ) -> list[Candle]:
        """Fetches only finalized/completed candles based on current time and interval buffer."""
        return await self._candle_provider.get_completed_candles(
            exchange=exchange,
            symbol=symbol,
            interval=int(interval),
            from_dt=start,
            to_dt=end,
            now_time=now_time,
        )

    # ------------------------------------------------------------------
    # Instrument Lookups (Synchronous O(1))
    # ------------------------------------------------------------------

    def get_instrument_by_token(self, token: str) -> Instrument | None:
        return self._instrument_provider.get_by_token(token)

    def get_by_symbol(self, exchange: str, symbol: str) -> Instrument | None:
        return self._instrument_provider.get_by_exchange_symbol(exchange, symbol)

    def get_instrument_by_symbol(self, exchange: str, symbol: str) -> Instrument | None:
        return self._instrument_provider.get_by_exchange_symbol(exchange, symbol)

    def get_options_by_contract(
        self, exchange: str, name: str, option_type: str, strike: int
    ) -> list[Instrument]:
        return self._instrument_provider.get_options_by_contract(
            exchange=exchange,
            name=name,
            option_type=option_type,
            strike=strike,
        )

    def find_instruments(self, filter_func: Callable[[Instrument], bool]) -> list[Instrument]:
        return self._instrument_provider.find_instruments(filter_func)

    def find_instrument(self, filter_func: Callable[[Instrument], bool]) -> Instrument | None:
        return self._instrument_provider.find_instrument(filter_func)