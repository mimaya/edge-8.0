from __future__ import annotations

import logging
import os

from dotenv import load_dotenv

from edge.angel_broker.angel_broker_client import AngelBrokerClient
from edge.core.interfaces import BrokerClient
from edge.core.scheduler import Scheduler
from edge.services.candle_streamer import CandleStreamer
from edge.services.config_service import ConfigService
from edge.services.in_memory_msg_bus import InMemoryMsgBus
from edge.services.logging_service import LoggingService
from edge.services.order_manager import OrderManager
from edge.services.order_streamer import OrderStreamer
from edge.services.position_manager import PositionManager
from edge.services.strategy_manager import StrategyManager
from edge.services.tick_streamer import TickStreamer

logger = logging.getLogger("edge.app")


class Application:
    """Top-level composition root wiring core services, broker client, streamers, and strategies."""

    def __init__(
        self,
        *,
        config_path: str = "var/config/edge.toml",
        env_path: str = "config/app.env",
        broker_client: BrokerClient | None = None,
    ) -> None:
        if os.path.exists(env_path):
            load_dotenv(env_path)

        self.config_service = ConfigService()
        self.config_service.load(config_path)

        log_settings = self.config_service.get("logging", {})
        self.logging_service = LoggingService(log_settings)
        self.logging_service.configure()

        self.msg_bus = InMemoryMsgBus()
        self.scheduler = Scheduler()

        if broker_client is not None:
            self.broker_client = broker_client
        else:
            self.broker_client = AngelBrokerClient(
                api_key=os.getenv("ANGEL_API_KEY"),
                client_code=os.getenv("ANGEL_CLIENT_CODE"),
                password=os.getenv("ANGEL_PASSWORD") or os.getenv("ANGEL_PIN"),
                totp_secret=os.getenv("ANGEL_TOTP_SECRET"),
                cache_dir=self.config_service.get("broker.cache_dir", "var/data"),
                completion_buffer_sec=int(
                    self.config_service.get("broker.completion_buffer_sec", 2)
                ),
            )

        self.order_manager = OrderManager(
            broker_client=self.broker_client,
            msg_bus=self.msg_bus,
        )
        self.position_manager = PositionManager(
            broker_client=self.broker_client,
            msg_bus=self.msg_bus,
        )
        self.order_streamer = OrderStreamer(
            broker_client=self.broker_client,
            order_manager=self.order_manager,
            scheduler=self.scheduler,
            fallback_poll_sec=float(
                self.config_service.get("orders.fallback_poll_sec", 3.0)
            ),
        )
        self.tick_streamer = TickStreamer(
            broker_client=self.broker_client,
            msg_bus=self.msg_bus,
        )
        self.candle_streamer = CandleStreamer(
            broker_client=self.broker_client,
            msg_bus=self.msg_bus,
            scheduler=self.scheduler,
        )
        self.strategy_manager = StrategyManager(
            broker_client=self.broker_client,
            msg_bus=self.msg_bus,
            order_manager=self.order_manager,
            position_manager=self.position_manager,
            tick_streamer=self.tick_streamer,
            candle_streamer=self.candle_streamer,
            scheduler=self.scheduler,
        )
        self._auto_start_strategies = self.strategy_manager.load_from_config(
            self.config_service.get("strategies", {})
        )

        self._started = False

    @property
    def is_started(self) -> bool:
        return self._started

    async def start(self, force_refresh_instruments: bool = False) -> None:
        if self._started:
            return

        logger.info("Starting Edge application...")
        await self.broker_client.initialize(force_refresh_instruments=force_refresh_instruments)
        await self.msg_bus.initialize()
        await self.position_manager.start()
        try:
            await self.position_manager.reconcile_with_broker()
        except Exception:
            logger.warning("Initial startup position reconciliation failed; will retry on sync/reconnect.")
        await self.scheduler.start()
        await self.order_streamer.start()
        await self.tick_streamer.start()
        await self.strategy_manager.start_enabled(self._auto_start_strategies)
        self._started = True
        logger.info("Edge application started successfully.")

    async def stop(self) -> None:
        if not self._started:
            return

        logger.info("Stopping Edge application...")
        await self.strategy_manager.stop_all()
        await self.candle_streamer.stop_all()
        await self.tick_streamer.stop()
        await self.order_streamer.stop()
        await self.scheduler.stop()
        await self.position_manager.stop()
        await self.msg_bus.cleanup()
        await self.broker_client.close()
        self._started = False
        logger.info("Edge application stopped cleanly.")