from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass
import logging
from typing import Any

from edge.core.msg_bus import (
    Event,
    EventFilter,
    EventHandler,
    EventKeyFn,
    MsgBus,
    QueuePolicy,
    Subscription,
    Topic,
    maybe_await,
    new_subscription_id,
)


class _SubscriberQueue:
    def put(self, event: Event[Any]) -> tuple[bool, int]:
        raise NotImplementedError

    async def get(self) -> Event[Any] | list[Event[Any]] | None:
        raise NotImplementedError

    def stop(self) -> None:
        raise NotImplementedError


class _FifoQueue(_SubscriberQueue):
    def __init__(self, maxsize: int = 0) -> None:
        self._queue: asyncio.Queue[Event[Any] | None] = asyncio.Queue(maxsize=maxsize)

    def put(self, event: Event[Any]) -> tuple[bool, int]:
        try:
            self._queue.put_nowait(event)
            return True, 0
        except asyncio.QueueFull:
            try:
                _ = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                return False, 0
            try:
                self._queue.put_nowait(event)
                return True, 1
            except asyncio.QueueFull:
                return False, 1

    async def get(self) -> Event[Any] | None:
        return await self._queue.get()

    def stop(self) -> None:
        try:
            self._queue.put_nowait(None)
        except asyncio.QueueFull:
            pass


class _LatestByKeyQueue(_SubscriberQueue):
    def __init__(self, key_fn: EventKeyFn | None = None) -> None:
        self._key_fn = key_fn
        self._items: dict[str | None, Event[Any]] = {}
        self._ready = asyncio.Event()
        self._stopped = False

    def put(self, event: Event[Any]) -> tuple[bool, int]:
        if self._stopped:
            return False, 0
        key = self._key_fn(event) if self._key_fn is not None else event.key
        self._items[key] = event
        self._ready.set()
        return True, 0

    async def get(self) -> list[Event[Any]] | None:
        await self._ready.wait()
        if self._stopped:
            return None
        items = list(self._items.values())
        self._items.clear()
        self._ready.clear()
        return items

    def stop(self) -> None:
        self._stopped = True
        self._ready.set()


@dataclass(slots=True)
class _SubscriberState:
    subscription: Subscription
    handler: EventHandler
    filter_fn: EventFilter | None
    queue: _SubscriberQueue
    task: asyncio.Task[None] | None = None
    dropped_events: int = 0


class InMemoryMsgBus(MsgBus):
    def __init__(self, *, default_maxsize: int = 0) -> None:
        self._default_maxsize = max(0, int(default_maxsize))
        self._logger = logging.getLogger("edge.msg_bus")
        self._loop: asyncio.AbstractEventLoop | None = None
        self._running = False
        self._initialized_once = False
        self._subscriptions: dict[str, _SubscriberState] = {}
        self._topic_index: dict[Topic, set[str]] = {topic: set() for topic in Topic}
        self._pre_init_buffer: deque[Event[Any]] = deque()

    async def initialize(self) -> InMemoryMsgBus:
        if self._running:
            self._logger.debug("MsgBus already initialized")
            return self
        self._loop = asyncio.get_running_loop()
        self._running = True
        self._initialized_once = True
        self._logger.debug(
            "MsgBus initializing | subscriptions=%s buffered_events=%s",
            len(self._subscriptions),
            len(self._pre_init_buffer),
        )
        for state in self._subscriptions.values():
            self._start_worker(state)
        while self._pre_init_buffer:
            self._publish_event(self._pre_init_buffer.popleft())
        self._logger.debug("MsgBus ready | subscriptions=%s", len(self._subscriptions))
        return self

    def subscribe(
        self,
        topic: Topic,
        handler: EventHandler,
        *,
        key: str | None = None,
        queue_policy: QueuePolicy = QueuePolicy.FIFO,
        filter_fn: EventFilter | None = None,
        key_fn: EventKeyFn | None = None,
        maxsize: int = 0,
        name: str | None = None,
    ) -> Subscription:
        subscription = Subscription(
            id=new_subscription_id(),
            topic=topic,
            name=name or getattr(handler, "__name__", handler.__class__.__name__),
            key=key,
            queue_policy=queue_policy,
        )
        if queue_policy == QueuePolicy.LATEST_BY_KEY:
            queue: _SubscriberQueue = _LatestByKeyQueue(key_fn=key_fn)
        else:
            queue = _FifoQueue(maxsize=maxsize or self._default_maxsize)

        state = _SubscriberState(
            subscription=subscription,
            handler=handler,
            filter_fn=filter_fn,
            queue=queue,
        )
        self._subscriptions[subscription.id] = state
        self._topic_index[topic].add(subscription.id)
        self._logger.debug(
            "Subscriber registered | topic=%s name=%s key=%s policy=%s maxsize=%s",
            topic.value,
            subscription.name,
            subscription.key,
            queue_policy.value,
            maxsize or self._default_maxsize if queue_policy == QueuePolicy.FIFO else 0,
        )
        if self._running:
            self._start_worker(state)
        return subscription

    async def unsubscribe(self, subscription: Subscription) -> None:
        state = self._subscriptions.pop(subscription.id, None)
        if state is None:
            self._logger.debug(
                "Subscriber unsubscribe miss | topic=%s name=%s id=%s",
                subscription.topic.value,
                subscription.name,
                subscription.id,
            )
            return
        self._topic_index.get(subscription.topic, set()).discard(subscription.id)
        state.queue.stop()
        if state.task is not None:
            state.task.cancel()
            try:
                await state.task
            except asyncio.CancelledError:
                pass
        self._logger.debug(
            "Subscriber removed | topic=%s name=%s id=%s dropped=%s",
            subscription.topic.value,
            subscription.name,
            subscription.id,
            state.dropped_events,
        )

    def publish(
        self,
        topic: Topic,
        payload: Any,
        *,
        key: str | None = None,
        source: str | None = None,
        meta: dict[str, Any] | None = None,
    ) -> None:
        event = Event(topic=topic, payload=payload, key=key, source=source, meta=meta)
        loop = self._loop
        if not self._running or loop is None or loop.is_closed():
            if self._initialized_once:
                self._logger.warning(
                    "Dropping event publish after shutdown | topic=%s key=%s source=%s",
                    topic.value,
                    key,
                    source,
                )
                return
            self._pre_init_buffer.append(event)
            self._logger.debug("Buffered pre-init event | topic=%s key=%s source=%s", topic.value, key, source)
            return
        try:
            loop.call_soon_threadsafe(self._publish_event, event)
        except RuntimeError:
            self._logger.warning("Dropping event publish on closed loop | topic=%s key=%s", topic.value, key)

    async def cleanup(self) -> None:
        if not self._running and self._loop is None and not self._subscriptions:
            self._logger.debug("MsgBus cleanup skipped | already stopped")
            return
        self._logger.debug(
            "MsgBus stopping | subscriptions=%s buffered_events=%s",
            len(self._subscriptions),
            len(self._pre_init_buffer),
        )
        self._running = False
        subscriptions = list(self._subscriptions.values())
        self._subscriptions.clear()
        for ids in self._topic_index.values():
            ids.clear()
        for state in subscriptions:
            state.queue.stop()
            if state.task is not None:
                state.task.cancel()
        for state in subscriptions:
            if state.task is not None:
                try:
                    await state.task
                except asyncio.CancelledError:
                    pass
        self._loop = None
        self._pre_init_buffer.clear()
        self._logger.debug("MsgBus stopped")

    def _publish_event(self, event: Event[Any]) -> None:
        if not self._running:
            return
        for subscription_id in list(self._topic_index.get(event.topic, ())):
            state = self._subscriptions.get(subscription_id)
            if state is None:
                continue
            if state.subscription.key is not None and state.subscription.key != event.key:
                continue
            try:
                if state.filter_fn is not None and not state.filter_fn(event):
                    continue
            except Exception:
                self._logger.exception(
                    "Subscriber filter failed | topic=%s name=%s key=%s",
                    state.subscription.topic.value,
                    state.subscription.name,
                    event.key,
                )
                continue
            accepted, dropped = state.queue.put(event)
            if dropped:
                state.dropped_events += dropped
                if state.dropped_events == dropped or state.dropped_events % 100 == 0:
                    self._logger.warning(
                        "Subscriber queue overflow | topic=%s name=%s policy=%s dropped_total=%s",
                        state.subscription.topic.value,
                        state.subscription.name,
                        state.subscription.queue_policy.value,
                        state.dropped_events,
                    )
            if not accepted:
                self._logger.warning(
                    "Subscriber queue rejected event | topic=%s name=%s key=%s",
                    state.subscription.topic.value,
                    state.subscription.name,
                    event.key,
                )

    def _start_worker(self, state: _SubscriberState) -> None:
        if state.task is None or state.task.done():
            state.task = asyncio.create_task(self._worker_loop(state), name=f"msgbus:{state.subscription.name}")
            self._logger.debug(
                "Subscriber worker started | topic=%s name=%s",
                state.subscription.topic.value,
                state.subscription.name,
            )

    async def _worker_loop(self, state: _SubscriberState) -> None:
        while self._running:
            try:
                item = await state.queue.get()
                if item is None:
                    break
                events = item if isinstance(item, list) else [item]
                for event in events:
                    await maybe_await(state.handler(event))
            except asyncio.CancelledError:
                break
            except Exception:
                self._logger.exception(
                    "Subscriber handler failed | topic=%s name=%s",
                    state.subscription.topic.value,
                    state.subscription.name,
                )
        self._logger.debug(
            "Subscriber worker stopped | topic=%s name=%s dropped=%s",
            state.subscription.topic.value,
            state.subscription.name,
            state.dropped_events,
        )