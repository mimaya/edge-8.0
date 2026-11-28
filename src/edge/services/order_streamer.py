from __future__ import annotations

import logging

from edge.core.interfaces import BrokerClient, OrderUpdateProvider
from edge.core.models import Order
from edge.core.scheduler import Scheduler
from edge.services.order_manager import OrderManager

logger = logging.getLogger("edge.order_streamer")


class OrderStreamer:
    """
    Broker-agnostic service bridging `BrokerClient.order_update_provider`
    and scheduled order-book reconciliation into `OrderManager`.
    """

    RECONCILE_JOB_NAME = "order_streamer:reconcile"

    def __init__(
        self,
        broker_client: BrokerClient,
        order_manager: OrderManager,
        scheduler: Scheduler | None = None,
        *,
        fallback_poll_sec: float = 3.0,
    ) -> None:
        self._provider: OrderUpdateProvider = broker_client.order_update_provider
        self._order_manager = order_manager
        self._scheduler = scheduler
        self._fallback_poll_sec = max(1.0, float(fallback_poll_sec))
        self._job_scheduled = False
        self._running = False

    @property
    def is_stream_connected(self) -> bool:
        return self._provider.is_connected

    async def start(self) -> None:
        if self._running:
            return
        self._running = True

        self._provider.set_handlers(
            on_order_update=self._handle_stream_update,
            on_reconnect=self._handle_reconnect,
        )
        await self._provider.start()
        await self._order_manager.reconcile_now()

        if self._scheduler is not None:
            self._scheduler.schedule_every(
                name=self.RECONCILE_JOB_NAME,
                callback=self._fallback_poll,
                interval=self._fallback_poll_sec,
            )
            self._job_scheduled = True

        logger.info("OrderStreamer started.")

    async def stop(self) -> None:
        if not self._running:
            return
        self._running = False

        if self._job_scheduled and self._scheduler is not None:
            self._cancel_scheduler_job(self.RECONCILE_JOB_NAME)
            self._job_scheduled = False

        await self._provider.stop()
        logger.info("OrderStreamer stopped.")

    def _cancel_scheduler_job(self, job_name: str) -> None:
        if self._scheduler is None:
            return
        for method_name in ("cancel_job", "remove_job", "unschedule", "cancel"):
            cancel_fn = getattr(self._scheduler, method_name, None)
            if callable(cancel_fn):
                cancel_fn(job_name)
                return

    async def _handle_stream_update(self, order: Order) -> None:
        await self._order_manager.on_broker_order_update(order, source="stream")

    async def _handle_reconnect(self) -> None:
        logger.info("Order stream reconnected; reconciling order book.")
        await self._order_manager.reconcile_now()

    async def _fallback_poll(self) -> None:
        if not self._running or not self._order_manager.has_active_live_orders():
            return
        await self._order_manager.reconcile_now()