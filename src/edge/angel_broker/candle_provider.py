from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timedelta
from typing import Any

from edge.angel_broker.instrument_provider import InstrumentProvider
from edge.angel_broker.session import AngelSession
from edge.core.models import Candle
from edge.core.utils import IST, ensure_tz, now, parse_iso_datetime

logger = logging.getLogger("angel.candle_provider")

INTERVAL_MAP = {
    1: "ONE_MINUTE",
    3: "THREE_MINUTE",
    5: "FIVE_MINUTE",
    10: "TEN_MINUTE",
    15: "FIFTEEN_MINUTE",
    30: "THIRTY_MINUTE",
    60: "ONE_HOUR",
    1440: "ONE_DAY",
}


class RequestPacer:
    """
    Enforces a strict minimum time interval between consecutive API dispatches.
    Supports dynamic global backoff to pause all dispatches when a gateway rate limit is hit.
    """

    def __init__(self, requests_per_second: float = 2.0) -> None:
        self.interval = 1.0 / max(0.1, float(requests_per_second))
        self._lock = asyncio.Lock()
        self._next_allowed_call = 0.0

    async def wait(self) -> float:
        async with self._lock:
            current = time.monotonic()
            if current < self._next_allowed_call:
                await asyncio.sleep(self._next_allowed_call - current)
                current = time.monotonic()

            self._next_allowed_call = current + self.interval
            return current

    def delay_next(self, delay_seconds: float) -> None:
        """Pushes the next allowed dispatch forward for all coroutines."""
        current = time.monotonic()
        target = max(self._next_allowed_call, current) + delay_seconds
        self._next_allowed_call = target


class AngelCandleProvider:
    """
    Historical candle data provider for Angel One SmartAPI.

    Features:
    - Global RequestPacer with dynamic backoff propagation.
    - Plain-text gateway 429 interception and recovery.
    - Automatic token-expiry detection (AG8001/AB1010) and transparent re-login.
    - Clean thread offloading via asyncio.to_thread.
    """

    def __init__(
        self,
        session: AngelSession,
        instrument_provider: InstrumentProvider,
        max_rate_per_sec: float = 2.0,  # 500ms safe interval
        completion_buffer_sec: int = 5,
        max_retries: int = 4,
    ) -> None:
        self.session = session
        self.instrument_provider = instrument_provider
        self.completion_buffer_sec = max(0, int(completion_buffer_sec))
        self.pacer = RequestPacer(requests_per_second=max_rate_per_sec)
        self.max_retries = max(1, int(max_retries))

    async def get_candles(
        self,
        exchange: str,
        symbol: str,
        interval: int,
        from_dt: datetime,
        to_dt: datetime,
        include_incomplete: bool = False,
        now_time: datetime | None = None,
    ) -> list[Candle]:
        instrument = self.instrument_provider.get_by_exchange_symbol(exchange, symbol)
        if instrument is None:
            raise ValueError(f"Instrument not found for {exchange}:{symbol}")

        if interval not in INTERVAL_MAP:
            raise ValueError(f"Unsupported interval '{interval}'. Supported: {list(INTERVAL_MAP.keys())}")

        if from_dt > to_dt:
            raise ValueError(f"from_dt ({from_dt}) cannot be greater than to_dt ({to_dt})")

        from_dt_ist = ensure_tz(from_dt) if from_dt.tzinfo else ensure_tz(from_dt.replace(tzinfo=IST))
        to_dt_ist = ensure_tz(to_dt) if to_dt.tzinfo else ensure_tz(to_dt.replace(tzinfo=IST))

        params = {
            "exchange": exchange.upper(),
            "symboltoken": str(instrument.token),
            "interval": INTERVAL_MAP[interval],
            "fromdate": from_dt_ist.strftime("%Y-%m-%d %H:%M"),
            "todate": to_dt_ist.strftime("%Y-%m-%d %H:%M"),
        }

        raw_rows = await self._fetch_history_with_retry(params)
        candles = self._parse_candles(exchange, symbol, interval, raw_rows)
        candles = self._filter_window(candles, from_dt, to_dt)

        if include_incomplete:
            return candles

        return self.filter_completed_candles(candles, interval, now_time)

    async def get_completed_candles(
        self,
        exchange: str,
        symbol: str,
        interval: int,
        from_dt: datetime,
        to_dt: datetime,
        now_time: datetime | None = None,
        completion_buffer_sec: int | None = None,
    ) -> list[Candle]:
        candles = await self.get_candles(
            exchange=exchange,
            symbol=symbol,
            interval=interval,
            from_dt=from_dt,
            to_dt=to_dt,
            include_incomplete=False,
            now_time=now_time,
        )
        return self.filter_completed_candles(
            candles=candles,
            interval=interval,
            now_time=now_time,
            completion_buffer_sec=completion_buffer_sec,
        )

    def filter_completed_candles(
        self,
        candles: list[Candle],
        interval: int,
        now_time: datetime | None = None,
        completion_buffer_sec: int | None = None,
    ) -> list[Candle]:
        current_time = ensure_tz(now_time) if now_time else now()
        buf_sec = self.completion_buffer_sec if completion_buffer_sec is None else max(0, int(completion_buffer_sec))
        threshold = timedelta(seconds=buf_sec)

        completed: list[Candle] = []
        for candle in candles:
            candle_start = ensure_tz(candle.timestamp)
            candle_end = candle_start + timedelta(minutes=int(interval))
            if current_time >= (candle_end + threshold):
                completed.append(candle)
        return completed

    async def _fetch_history_with_retry(self, params: dict[str, Any]) -> list[Any]:
        attempt = 0
        backoff = 1.5

        while attempt < self.max_retries:
            attempt += 1

            dispatched_at = await self.pacer.wait()
            params["_dispatched_at"] = dispatched_at

            try:
                handle = await self.session.get_handle()
                api_params = {k: v for k, v in params.items() if not k.startswith("_")}
                response = await asyncio.to_thread(handle.getCandleData, api_params)

                if isinstance(response, dict):
                    status = response.get("status")
                    error_code = str(response.get("errorcode", "")).upper()
                    message = str(response.get("message", "")).upper()

                    if (
                        error_code in ("AG8001", "AB1010")
                        or "INVALID TOKEN" in message
                        or "SESSION EXPIRED" in message
                    ):
                        logger.warning("SmartAPI token expired. Invalidating session and re-authenticating...")
                        self.session.invalidate("Token expired during candle fetch")
                        continue

                    if "NO DATA" in message or "NO RECORD" in message:
                        return []

                    if "RATE" in message or "LIMIT" in message or error_code in ("AB1004", "AG8003"):
                        logger.warning(
                            "SmartAPI Rate limit on token %s (attempt %d/%d). Freezing pacer for %.2fs...",
                            params.get("symboltoken"), attempt, self.max_retries, backoff,
                        )
                        self.pacer.delay_next(backoff)
                        await asyncio.sleep(backoff)
                        backoff *= 2.0
                        continue

                    if not status and "SUCCESS" not in message:
                        logger.error("SmartAPI candle request rejected: %s", response)
                        return []

                    return response.get("data") or []

                return []

            except Exception as exc:
                exc_str = str(exc).lower()
                is_rate_limit = (
                    "exceeding access rate" in exc_str
                    or "access denied" in exc_str
                    or "too many requests" in exc_str
                    or "429" in exc_str
                )

                if is_rate_limit:
                    logger.warning(
                        "Angel Gateway rate-limit hit (plain text response) on attempt %d/%d. Freezing pacer for %.2fs...",
                        attempt, self.max_retries, backoff,
                    )
                    # Pause all other coroutines
                    self.pacer.delay_next(backoff)
                    await asyncio.sleep(backoff)
                    backoff *= 2.0
                    continue

                if attempt >= self.max_retries:
                    logger.exception(
                        "Max retries reached for candle fetch: token=%s, interval=%s",
                        params.get("symboltoken"), params.get("interval"),
                    )
                    raise

                logger.warning(
                    "Network error during candle fetch (attempt %d/%d): %s. Retrying in %.2fs...",
                    attempt, self.max_retries, exc, backoff,
                )
                await asyncio.sleep(backoff)
                backoff *= 2.0

        return []

    @staticmethod
    def _filter_window(candles: list[Candle], from_dt: datetime, to_dt: datetime) -> list[Candle]:
        start = ensure_tz(from_dt)
        end = ensure_tz(to_dt)
        return [c for c in candles if start <= ensure_tz(c.timestamp) <= end]

    @classmethod
    def _parse_candles(
        cls,
        exchange: str,
        symbol: str,
        interval: int,
        rows: list[Any],
    ) -> list[Candle]:
        candles: list[Candle] = []
        for row in rows:
            if not isinstance(row, (list, tuple)) or len(row) < 5:
                continue
            try:
                candles.append(
                    Candle(
                        exchange=exchange,
                        symbol=symbol,
                        interval=interval,
                        timestamp=parse_iso_datetime(str(row[0]), default_tz=IST),
                        open=float(row[1]),
                        high=float(row[2]),
                        low=float(row[3]),
                        close=float(row[4]),
                        volume=float(row[5]) if len(row) > 5 and row[5] is not None else 0.0,
                    )
                )
            except (ValueError, TypeError):
                continue
        return candles