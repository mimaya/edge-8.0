from __future__ import annotations

import asyncio
from dataclasses import asdict
from datetime import datetime
import logging
from typing import Any

from edge.core.interfaces import BrokerClient
from edge.core.models import Tick, TickMode
from edge.core.msg_bus import EventHandler, MsgBus, QueuePolicy, Subscription, Topic
from edge.core.utils import IST, now

logger = logging.getLogger("edge.tick_streamer")

TickKey = tuple[str, str]  # (EXCHANGE, SYMBOL)


class TickStreamer:
    """
    Reference-counted live tick stream manager.
    Deduplicates upstream broker subscriptions across strategies/CLI watchers,
    caches the latest Tick per instrument, and publishes updates onto Topic.TICK.
    """

    def __init__(
        self,
        broker_client: BrokerClient,
        msg_bus: MsgBus,
        *,
        default_mode: TickMode = TickMode.QUOTE,
    ) -> None:
        self._broker = broker_client
        self._msg_bus = msg_bus
        self._default_mode = default_mode

        self._lock = asyncio.Lock()
        self._ref_counts: dict[TickKey, int] = {}
        self._modes: dict[TickKey, TickMode] = {}
        self._latest_ticks: dict[TickKey, Tick] = {}
        self._tick_counts: dict[TickKey, int] = {}
        self._started = False

    @property
    def is_stream_connected(self) -> bool:
        return self._broker.tick_provider.is_connected

    async def start(self) -> None:
        if self._started:
            return
        self._broker.tick_provider.set_handlers(
            on_tick=self._on_tick,
            on_reconnect=self._on_reconnect,
        )
        await self._broker.tick_provider.start()
        self._started = True
        logger.info("TickStreamer started.")

    async def stop(self) -> None:
        if not self._started:
            return
        async with self._lock:
            keys = list(self._ref_counts.keys())
            self._ref_counts.clear()
            self._modes.clear()

        for ex, sym in keys:
            try:
                await self._broker.tick_provider.unsubscribe(ex, sym)
            except Exception:
                pass

        await self._broker.tick_provider.stop()
        self._started = False
        logger.info("TickStreamer stopped.")

    # ------------------------------------------------------------------
    # Subscription Management (Reference-Counted)
    # ------------------------------------------------------------------

    async def subscribe(
        self,
        exchange: str,
        symbol: str,
        *,
        mode: TickMode | None = None,
    ) -> int:
        ex = exchange.strip().upper()
        sym = symbol.strip().upper()
        inst = self._broker.get_instrument_by_symbol(ex, sym)
        if inst is None:
            raise ValueError(f"Instrument not found for {ex}:{sym}")

        key: TickKey = (ex, inst.symbol.upper())
        effective_mode = mode or self._default_mode

        async with self._lock:
            prev_count = self._ref_counts.get(key, 0)
            new_count = prev_count + 1
            self._ref_counts[key] = new_count
            self._modes[key] = effective_mode

        if prev_count == 0:
            await self._broker.tick_provider.subscribe(ex, inst.symbol, mode=effective_mode)
            logger.info("Tick stream subscribed: %s:%s (mode=%s)", ex, inst.symbol, effective_mode.value)

        return new_count

    async def unsubscribe(
        self,
        exchange: str,
        symbol: str,
        *,
        force: bool = False,
    ) -> int:
        ex = exchange.strip().upper()
        sym = symbol.strip().upper()
        inst = self._broker.get_instrument_by_symbol(ex, sym)
        canonical_sym = inst.symbol.upper() if inst is not None else sym
        key: TickKey = (ex, canonical_sym)

        should_unsubscribe = False
        async with self._lock:
            current = self._ref_counts.get(key, 0)
            if current <= 0:
                return 0
            if force or current == 1:
                self._ref_counts.pop(key, None)
                self._modes.pop(key, None)
                remaining = 0
                should_unsubscribe = True
            else:
                remaining = current - 1
                self._ref_counts[key] = remaining

        if should_unsubscribe:
            await self._broker.tick_provider.unsubscribe(ex, canonical_sym)
            logger.info("Tick stream unsubscribed: %s:%s", ex, canonical_sym)

        return remaining

    def register_listener(
        self,
        handler: EventHandler,
        *,
        exchange: str | None = None,
        symbol: str | None = None,
        policy: QueuePolicy = QueuePolicy.LATEST_BY_KEY,
        name: str | None = None,
    ) -> Subscription:
        key = f"{exchange.upper()}:{symbol.upper()}" if (exchange and symbol) else None
        return self._msg_bus.subscribe(
            topic=Topic.TICK,
            handler=handler,
            key=key,
            queue_policy=policy,
            name=name or f"tick_listener:{key or '*'}",
        )

    async def unregister_listener(self, subscription: Subscription) -> None:
        await self._msg_bus.unsubscribe(subscription)

    # ------------------------------------------------------------------
    # Inbound Provider Callbacks
    # ------------------------------------------------------------------

    async def _on_tick(self, tick: Tick) -> None:
        key: TickKey = (tick.exchange.upper(), tick.symbol.upper())
        self._latest_ticks[key] = tick
        self._tick_counts[key] = self._tick_counts.get(key, 0) + 1

        topic_key = f"{key[0]}:{key[1]}"
        self._msg_bus.publish(
            topic=Topic.TICK,
            payload=tick,
            key=topic_key,
            source="tick_streamer",
            meta={
                "exchange": key[0],
                "symbol": key[1],
                "token": tick.token,
                "mode": tick.mode,
            },
        )

    async def _on_reconnect(self) -> None:
        logger.info("TickStreamer notified of WebSocket reconnect.")

    # ------------------------------------------------------------------
    # Status & Snapshot Queries
    # ------------------------------------------------------------------

    def get_latest_tick(self, exchange: str, symbol: str) -> Tick | None:
        return self._latest_ticks.get((exchange.strip().upper(), symbol.strip().upper()))

    def status(self) -> dict[str, Any]:
        subscriptions: list[dict[str, Any]] = []
        for (ex, sym), count in sorted(self._ref_counts.items()):
            latest = self._latest_ticks.get((ex, sym))
            subscriptions.append(
                {
                    "exchange": ex,
                    "symbol": sym,
                    "ref_count": count,
                    "mode": self._modes.get((ex, sym), self._default_mode).value,
                    "ticks_received": self._tick_counts.get((ex, sym), 0),
                    "last_ltp": latest.ltp if latest else None,
                    "last_tick_at": latest.timestamp.isoformat() if (latest and latest.timestamp) else None,
                }
            )
        return {
            "stream_connected": self.is_stream_connected,
            "active_subscriptions": len(subscriptions),
            "checked_at": now(IST).isoformat(),
            "subscriptions": subscriptions,
        }

    @staticmethod
    def serialize_tick(tick: Tick) -> dict[str, Any]:
        data = asdict(tick)
        if isinstance(data.get("timestamp"), datetime):
            data["timestamp"] = data["timestamp"].isoformat()
        return data