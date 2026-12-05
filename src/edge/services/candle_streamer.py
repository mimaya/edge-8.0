from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import logging
import uuid

from edge.core.interfaces import BrokerClient
from edge.core.models import Candle
from edge.core.msg_bus import EventHandler, MsgBus, QueuePolicy, Subscription, Topic
from edge.core.scheduler import Scheduler
from edge.core.utils import IST, ensure_tz, now

logger = logging.getLogger("edge.candle_streamer")


def next_candle_boundary(interval_minutes: int, delay_seconds: float = 2.0) -> datetime:
    """Computes the next wall-clock bar close boundary plus settlement delay in IST."""
    current = now(IST)
    bar_start = current.replace(
        minute=(current.minute // interval_minutes) * interval_minutes,
        second=0,
        microsecond=0,
    )
    next_close = bar_start + timedelta(minutes=interval_minutes, seconds=delay_seconds)
    if next_close <= current:
        next_close += timedelta(minutes=interval_minutes)
    return next_close


def is_candle_completed(
    candle: Candle,
    interval_minutes: int,
    *,
    as_of: datetime | None = None,
) -> bool:
    """Returns True when `candle.timestamp + interval_minutes <= as_of` in IST."""
    ref_time = ensure_tz(as_of or now(IST), IST)
    candle_start = ensure_tz(candle.timestamp, IST)
    bar_end = candle_start + timedelta(minutes=int(interval_minutes))
    return bar_end <= ref_time


def select_signal_candle(
    candles: list[Candle],
    interval_minutes: int,
    *,
    completed_flags: list[bool] | None = None,
    as_of: datetime | None = None,
) -> Candle | None:
    """
    Selects the most recent closed candle from a chronological buffer:
    - Returns `candles[-1]` if the latest bar is completed.
    - Otherwise falls back to `candles[-2]` (last-but-one) when at least 2 bars exist.
    """
    if not candles:
        return None
    if len(candles) == 1:
        return candles[0]

    if completed_flags and len(completed_flags) == len(candles):
        last_done = bool(completed_flags[-1])
    else:
        last_done = is_candle_completed(candles[-1], interval_minutes, as_of=as_of)

    return candles[-1] if last_done else candles[-2]


@dataclass(slots=True)
class _Registration:
    reg_id: str
    stream_key: str
    exchange: str
    symbol: str
    interval: int
    buffer_size: int
    subscription: Subscription | None = None


@dataclass(slots=True)
class _CandleStream:
    stream_key: str
    exchange: str
    symbol: str
    interval: int
    job_name: str
    buffer: deque[Candle]
    registrations: dict[str, _Registration] = field(default_factory=dict)
    last_published_ts: datetime | None = None
    poll_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    @property
    def target_buffer_size(self) -> int:
        return max(
            (reg.buffer_size for reg in self.registrations.values()),
            default=self.buffer.maxlen or 100,
        )

    def resize_buffer_if_needed(self) -> None:
        desired = self.target_buffer_size
        if self.buffer.maxlen != desired:
            self.buffer = deque(self.buffer, maxlen=desired)


class CandleStreamer:
    """
    Reference-counted historical/live candle streamer.

    - Shares one scheduled `BrokerClient.get_candles` poll per `(exchange, symbol, interval)`
      across any number of registered consumers.
    - Seeds a rolling `deque(maxlen=buffer_size)` on initial run and fetches only delta bars
      from `last_published_ts` forward on subsequent bar closes.
    - Publishes `list[Candle]` (chronological: oldest -> newest) onto `Topic.CANDLE`
      alongside per-bar `completed_flags` and `latest_completed` metadata.
    - Isolates subscriber lifecycle via unique string `reg_id` handles.
    """

    def __init__(
        self,
        broker_client: BrokerClient,
        msg_bus: MsgBus,
        scheduler: Scheduler,
        *,
        fetch_delay_seconds: float = 5.0,
        default_buffer_size: int = 100,
        lookback_days: int | None = None,
    ) -> None:
        self._broker = broker_client
        self._msg_bus = msg_bus
        self._scheduler = scheduler
        self._fetch_delay_seconds = max(0.0, float(fetch_delay_seconds))
        self._default_buffer_size = max(2, int(default_buffer_size))
        self._lookback_days = int(lookback_days) if lookback_days is not None else None

        self._streams: dict[str, _CandleStream] = {}
        self._reg_index: dict[str, str] = {}

    @staticmethod
    def stream_key_for(exchange: str, symbol: str, interval: int) -> str:
        return f"{exchange.strip().upper()}:{symbol.strip().upper()}:{int(interval)}"

    def register(
        self,
        exchange: str,
        symbol: str,
        interval: int,
        *,
        buffer_size: int | None = None,
        handler: EventHandler | None = None,
        name: str | None = None,
    ) -> str:
        """
        Registers a candle consumer and returns a unique `reg_id`.

        Pass `reg_id` to `await unregister(reg_id)` from any component to detach
        without affecting other consumers subscribed to the same instrument/interval.
        """
        if interval <= 0:
            raise ValueError("interval must be a positive integer (in minutes).")

        exch = exchange.strip().upper()
        sym = symbol.strip().upper()
        if self._broker.get_instrument_by_symbol(exch, sym) is None:
            raise ValueError(f"Instrument not found for {exch}:{sym}")

        size = max(2, int(buffer_size or self._default_buffer_size))
        stream_key = self.stream_key_for(exch, sym, interval)
        reg_id = f"creg_{uuid.uuid4().hex[:10]}"

        subscription: Subscription | None = None
        if handler is not None:
            subscription = self._msg_bus.subscribe(
                topic=Topic.CANDLE,
                handler=handler,
                key=stream_key,
                queue_policy=QueuePolicy.FIFO,
                name=name or f"candle:{stream_key}:{reg_id}",
            )

        reg = _Registration(
            reg_id=reg_id,
            stream_key=stream_key,
            exchange=exch,
            symbol=sym,
            interval=int(interval),
            buffer_size=size,
            subscription=subscription,
        )

        stream = self._streams.get(stream_key)
        if stream is None:
            stream = _CandleStream(
                stream_key=stream_key,
                exchange=exch,
                symbol=sym,
                interval=int(interval),
                job_name=f"candle_stream:{stream_key}",
                buffer=deque(maxlen=size),
            )
            stream.registrations[reg_id] = reg
            self._streams[stream_key] = stream
            self._reg_index[reg_id] = stream_key

            first_run = next_candle_boundary(int(interval), self._fetch_delay_seconds)
            self._scheduler.schedule_every(
                name=stream.job_name,
                callback=lambda sk=stream_key: self._on_bar_close(sk),
                interval=int(interval) * 60,
                first_run=first_run,
            )
            logger.info(
                "Started candle stream | stream=%s reg_id=%s buffer_size=%d first_run=%s",
                stream_key,
                reg_id,
                size,
                first_run.isoformat(),
            )
        else:
            stream.registrations[reg_id] = reg
            stream.resize_buffer_if_needed()
            self._reg_index[reg_id] = stream_key
            logger.info(
                "Attached candle registration | stream=%s reg_id=%s refs=%d buffer_size=%d",
                stream_key,
                reg_id,
                len(stream.registrations),
                stream.buffer.maxlen,
            )

        return reg_id

    async def unregister(self, reg_id: str) -> bool:
        """
        Detaches a single registration by `reg_id`.
        Cancels the scheduled broker poll only when zero registrations remain.
        """
        stream_key = self._reg_index.pop(reg_id, None)
        if stream_key is None:
            logger.debug("Unregister ignored for unknown reg_id=%s", reg_id)
            return False

        stream = self._streams.get(stream_key)
        if stream is None:
            return False

        reg = stream.registrations.pop(reg_id, None)
        if reg is not None and reg.subscription is not None:
            await self._msg_bus.unsubscribe(reg.subscription)

        if not stream.registrations:
            self._streams.pop(stream_key, None)
            self._cancel_scheduler_job(stream.job_name)
            logger.info("Stopped candle stream | stream=%s last_reg_id=%s", stream_key, reg_id)
        else:
            stream.resize_buffer_if_needed()
            logger.info(
                "Detached candle registration | stream=%s reg_id=%s remaining_refs=%d buffer_size=%d",
                stream_key,
                reg_id,
                len(stream.registrations),
                stream.buffer.maxlen,
            )
        return True

    async def stop_all(self) -> None:
        """Unregisters all active candle streams cleanly during application shutdown."""
        active_ids = list(self._reg_index)
        if active_ids:
            logger.info("Stopping all candle streams | active_registrations=%d", len(active_ids))
        for reg_id in active_ids:
            await self.unregister(reg_id)

    async def trigger_poll(self, stream_key: str) -> None:
        """Manually triggers a poll for an active stream (useful for smoke tests)."""
        await self._on_bar_close(stream_key)

    def get_buffer(
        self,
        exchange: str,
        symbol: str,
        interval: int,
    ) -> list[tuple[Candle, bool]]:
        """Returns `(candle, completed)` pairs currently held for an active stream."""
        stream = self._streams.get(self.stream_key_for(exchange, symbol, interval))
        if stream is None:
            return []
        eval_time = now(IST)
        return [
            (c, is_candle_completed(c, stream.interval, as_of=eval_time))
            for c in stream.buffer
        ]

    def list_registrations(self) -> list[dict]:
        """Returns a snapshot of all active registrations and buffer fill levels."""
        return [
            {
                "reg_id": reg.reg_id,
                "stream_key": reg.stream_key,
                "exchange": reg.exchange,
                "symbol": reg.symbol,
                "interval": reg.interval,
                "buffer_size": reg.buffer_size,
                "buffered_bars": len(stream.buffer),
                "active_subscribers": len(stream.registrations),
                "last_published_ts": (
                    stream.last_published_ts.isoformat() if stream.last_published_ts else None
                ),
            }
            for stream in self._streams.values()
            for reg in stream.registrations.values()
        ]

    def _cancel_scheduler_job(self, job_name: str) -> None:
        for method_name in ("cancel_job", "remove_job", "unschedule", "cancel"):
            cancel_fn = getattr(self._scheduler, method_name, None)
            if callable(cancel_fn):
                cancel_fn(job_name)
                return
        logger.warning("Scheduler has no cancellation method; job '%s' will no-op on next tick.", job_name)

    def _compute_seed_start_time(self, current_dt: datetime, interval: int, bars: int) -> datetime:
        if self._lookback_days is not None:
            return current_dt - timedelta(days=self._lookback_days)

        if interval >= 1440:
            calendar_days = max(7, int(bars * 1.5) + 7)
        else:
            trading_days = max(1, (bars * interval + 374) // 375)
            calendar_days = trading_days + (trading_days // 5) * 2 + 5

        return current_dt - timedelta(days=calendar_days)

    async def _on_bar_close(self, stream_key: str) -> None:
        stream = self._streams.get(stream_key)
        if stream is None or not stream.registrations:
            return

        if stream.poll_lock.locked():
            logger.warning("Skipping overlapping poll | stream=%s", stream_key)
            return

        async with stream.poll_lock:
            if stream_key not in self._streams or not stream.registrations:
                return

            desired_bars = stream.target_buffer_size
            is_warm = (
                stream.last_published_ts is not None
                and len(stream.buffer) >= desired_bars
            )

            candles = await self._fetch_candles(
                stream,
                bars=desired_bars,
                since_ts=stream.last_published_ts if is_warm else None,
            )
            if not candles:
                logger.debug("No completed candles returned | stream=%s", stream_key)
                return

            new_bars = 0
            for candle in candles:
                candle_ts = ensure_tz(candle.timestamp, IST)
                if stream.last_published_ts is None or candle_ts > stream.last_published_ts:
                    stream.buffer.append(candle)
                    stream.last_published_ts = candle_ts
                    new_bars += 1

            if new_bars == 0 or not stream.buffer:
                logger.debug(
                    "No new closed bar yet | stream=%s last_published_ts=%s",
                    stream_key,
                    stream.last_published_ts.isoformat() if stream.last_published_ts else None,
                )
                return

            eval_time = now(IST)
            payload = list(stream.buffer)
            completed_flags = [
                is_candle_completed(c, stream.interval, as_of=eval_time)
                for c in payload
            ]
            latest_completed = completed_flags[-1]

            self._msg_bus.publish(
                topic=Topic.CANDLE,
                payload=payload,
                key=stream.stream_key,
                source="candle_streamer",
                meta={
                    "exchange": stream.exchange,
                    "symbol": stream.symbol,
                    "interval": stream.interval,
                    "count": len(payload),
                    "new_bars": new_bars,
                    "latest_completed": latest_completed,
                    "completed_flags": completed_flags,
                },
            )
            logger.info(
                "Published candle buffer | stream=%s new_bars=%d total_bars=%d ts=%s close=%.2f completed=%s",
                stream.stream_key,
                new_bars,
                len(payload),
                payload[-1].timestamp.isoformat(),
                payload[-1].close,
                latest_completed,
            )

    async def _fetch_candles(
        self,
        stream: _CandleStream,
        bars: int,
        since_ts: datetime | None = None,
    ) -> list[Candle]:
        current_dt = now(IST)
        if since_ts is not None:
            start_dt = ensure_tz(since_ts, IST) - timedelta(minutes=stream.interval)
        else:
            start_dt = self._compute_seed_start_time(current_dt, stream.interval, bars)

        try:
            candles = await self._broker.get_candles(
                exchange=stream.exchange,
                symbol=stream.symbol,
                interval=stream.interval,
                start=start_dt,
                end=current_dt,
                include_incomplete=False,
                now_time=current_dt,
            )
        except Exception:
            logger.exception("Broker candle fetch failed | stream=%s", stream.stream_key)
            return []

        return sorted(candles, key=lambda c: c.timestamp)[-bars:]