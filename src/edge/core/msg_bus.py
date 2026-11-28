from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
import inspect
from typing import Any, Generic, TypeVar
import uuid

from edge.core.utils import now

T = TypeVar("T")


class Topic(str, Enum):
    TICK = "tick"
    CANDLE = "candle"
    ORDER_UPDATE = "order_update"
    POSITION_UPDATE = "position_update"
    SYSTEM = "system"


class QueuePolicy(str, Enum):
    FIFO = "fifo"
    LATEST_BY_KEY = "latest_by_key"


@dataclass(frozen=True, slots=True)
class Event(Generic[T]):
    topic: Topic
    payload: T
    key: str | None = None
    source: str | None = None
    meta: dict[str, Any] | None = None
    timestamp: datetime = field(default_factory=now)
    event_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])


@dataclass(frozen=True, slots=True)
class Subscription:
    id: str
    topic: Topic
    name: str
    key: str | None = None
    queue_policy: QueuePolicy = QueuePolicy.FIFO


EventHandler = Callable[[Event[Any]], Any | Awaitable[Any]]
EventFilter = Callable[[Event[Any]], bool]
EventKeyFn = Callable[[Event[Any]], str | None]


def new_subscription_id() -> str:
    return uuid.uuid4().hex[:12]


async def maybe_await(result: Any) -> Any:
    if inspect.isawaitable(result):
        return await result
    return result


class MsgBus:
    """Abstract in-process publish-subscribe message bus interface."""

    async def initialize(self) -> MsgBus:
        raise NotImplementedError("initialize() must be implemented by subclasses.")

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
        raise NotImplementedError("subscribe() must be implemented by subclasses.")

    async def unsubscribe(self, subscription: Subscription) -> None:
        raise NotImplementedError("unsubscribe() must be implemented by subclasses.")

    def publish(
        self,
        topic: Topic,
        payload: Any,
        *,
        key: str | None = None,
        source: str | None = None,
        meta: dict[str, Any] | None = None,
    ) -> None:
        raise NotImplementedError("publish() must be implemented by subclasses.")

    async def cleanup(self) -> None:
        raise NotImplementedError("cleanup() must be implemented by subclasses.")