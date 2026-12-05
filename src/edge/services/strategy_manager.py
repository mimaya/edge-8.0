from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
import importlib
import logging
from typing import Any

from edge.core.interfaces import BrokerClient
from edge.core.msg_bus import Event, MsgBus, QueuePolicy, Subscription, Topic
from edge.core.scheduler import Scheduler
from edge.core.utils import IST, now
from edge.services.candle_streamer import CandleStreamer
from edge.services.order_manager import OrderManager
from edge.services.position_manager import PositionManager
from edge.services.tick_streamer import TickStreamer
from edge.strategies.base import BaseStrategy, StrategyContext

logger = logging.getLogger("edge.strategy_manager")


class StrategyState(str, Enum):
    REGISTERED = "REGISTERED"
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"
    STOPPED = "STOPPED"
    ERROR = "ERROR"


@dataclass
class StrategyRunner:
    strategy: BaseStrategy
    ctx: StrategyContext
    state: StrategyState = StrategyState.REGISTERED
    subscriptions: list[Subscription] = field(default_factory=list)
    started_at: datetime | None = None
    stopped_at: datetime | None = None
    ticks_processed: int = 0
    candles_processed: int = 0
    orders_processed: int = 0
    error_count: int = 0
    last_error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "strategy_id": self.strategy.strategy_id,
            "class": f"{self.strategy.__class__.__module__}.{self.strategy.__class__.__name__}",
            "paper": self.strategy.paper,
            "state": self.state.value,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "stopped_at": self.stopped_at.isoformat() if self.stopped_at else None,
            "metrics": {
                "ticks_processed": self.ticks_processed,
                "candles_processed": self.candles_processed,
                "orders_processed": self.orders_processed,
                "error_count": self.error_count,
                "last_error": self.last_error,
            },
            "config": self.strategy.config,
            "details": self.strategy.status(),
        }


class StrategyManager:
    """
    Hosts, isolates, and drives trading strategies on top of TickStreamer,
    CandleStreamer, OrderManager, and PositionManager.
    """

    def __init__(
        self,
        *,
        broker_client: BrokerClient,
        msg_bus: MsgBus,
        order_manager: OrderManager,
        position_manager: PositionManager,
        tick_streamer: TickStreamer,
        candle_streamer: CandleStreamer,
        scheduler: Scheduler,
    ) -> None:
        self._broker = broker_client
        self._msg_bus = msg_bus
        self._order_manager = order_manager
        self._position_manager = position_manager
        self._tick_streamer = tick_streamer
        self._candle_streamer = candle_streamer
        self._scheduler = scheduler

        self._lock = asyncio.Lock()
        self._runners: dict[str, StrategyRunner] = {}

    # ------------------------------------------------------------------
    # Registration & Dynamic Loading
    # ------------------------------------------------------------------

    def register(self, strategy: BaseStrategy, *, replace: bool = False) -> StrategyRunner:
        sid = strategy.strategy_id.strip()
        if not sid:
            raise ValueError("strategy_id must be non-empty")

        existing = self._runners.get(sid)
        if existing is not None:
            if not replace:
                raise ValueError(f"Strategy '{sid}' is already registered")
            if existing.state == StrategyState.RUNNING:
                raise ValueError(f"Cannot replace running strategy '{sid}'; stop it first")

        ctx = StrategyContext(
            strategy_id=sid,
            paper=strategy.paper,
            broker_client=self._broker,
            order_manager=self._order_manager,
            position_manager=self._position_manager,
            tick_streamer=self._tick_streamer,
            candle_streamer=self._candle_streamer,
            scheduler=self._scheduler,
        )
        strategy.bind(ctx)
        runner = StrategyRunner(strategy=strategy, ctx=ctx)
        self._runners[sid] = runner
        logger.info("Registered strategy '%s' (paper=%s)", sid, strategy.paper)
        return runner

    def register_from_spec(
        self,
        *,
        strategy_id: str,
        class_path: str,
        config: dict[str, Any] | None = None,
        paper: bool = True,
        replace: bool = False,
    ) -> StrategyRunner:
        """
        Instantiates a BaseStrategy subclass from 'module.path:ClassName'
        and registers it.
        """
        cls = self._load_strategy_class(class_path)
        instance = cls(strategy_id=strategy_id, config=config or {}, paper=paper)
        return self.register(instance, replace=replace)

    def load_from_config(self, strategies_cfg: dict[str, Any]) -> list[str]:
        """
        Loads strategy definitions from config table `[strategies.<id>]`:
          class = "edge.strategies.sample_orb:SampleTickBreakoutStrategy"
          paper = true
          enabled = true
          [strategies.<id>.params]
          ...
        Returns list of strategy_ids marked `enabled = true` for auto-start.
        """
        auto_start_ids: list[str] = []
        if not isinstance(strategies_cfg, dict):
            return auto_start_ids

        for sid, raw in strategies_cfg.items():
            if not isinstance(raw, dict):
                continue
            class_path = raw.get("class")
            if not class_path:
                logger.warning("Skipping strategy '%s': missing 'class' path in config", sid)
                continue
            paper = bool(raw.get("paper", True))
            enabled = bool(raw.get("enabled", False))
            params = raw.get("params") if isinstance(raw.get("params"), dict) else {}

            self.register_from_spec(
                strategy_id=str(sid),
                class_path=str(class_path),
                config=dict(params),
                paper=paper,
                replace=True,
            )
            if enabled:
                auto_start_ids.append(str(sid))

        return auto_start_ids

    @staticmethod
    def _load_strategy_class(class_path: str) -> type[BaseStrategy]:
        if ":" not in class_path:
            raise ValueError(
                f"Invalid class_path '{class_path}'. Expected format 'module.path:ClassName'."
            )
        module_name, cls_name = class_path.split(":", 1)
        module = importlib.import_module(module_name.strip())
        cls = getattr(module, cls_name.strip(), None)
        if cls is None or not isinstance(cls, type) or not issubclass(cls, BaseStrategy):
            raise ValueError(f"'{class_path}' is not a valid BaseStrategy subclass")
        return cls

    # ------------------------------------------------------------------
    # Lifecycle Control (Start / Pause / Resume / Stop)
    # ------------------------------------------------------------------

    async def start_strategy(self, strategy_id: str) -> dict[str, Any]:
        runner = self._get_runner(strategy_id)
        async with self._lock:
            if runner.state == StrategyState.RUNNING:
                return runner.to_dict()

            self._attach_bus_listeners(runner)
            try:
                await runner.strategy.on_start()
                runner.state = StrategyState.RUNNING
                runner.started_at = now(IST)
                runner.stopped_at = None
                runner.last_error = None
                logger.info("Strategy '%s' started.", strategy_id)
            except Exception as exc:
                runner.state = StrategyState.ERROR
                runner.error_count += 1
                runner.last_error = str(exc)
                await self._detach_bus_listeners(runner)
                await runner.ctx.cleanup_resources()
                logger.exception("Strategy '%s' failed during on_start()", strategy_id)
                raise

        return runner.to_dict()

    async def pause_strategy(self, strategy_id: str) -> dict[str, Any]:
        runner = self._get_runner(strategy_id)
        async with self._lock:
            if runner.state != StrategyState.RUNNING:
                raise ValueError(
                    f"Strategy '{strategy_id}' is not running (state={runner.state.value})"
                )
            runner.state = StrategyState.PAUSED
            logger.info("Strategy '%s' paused.", strategy_id)
        return runner.to_dict()

    async def resume_strategy(self, strategy_id: str) -> dict[str, Any]:
        runner = self._get_runner(strategy_id)
        async with self._lock:
            if runner.state != StrategyState.PAUSED:
                raise ValueError(
                    f"Strategy '{strategy_id}' is not paused (state={runner.state.value})"
                )
            runner.state = StrategyState.RUNNING
            logger.info("Strategy '%s' resumed.", strategy_id)
        return runner.to_dict()

    async def stop_strategy(self, strategy_id: str) -> dict[str, Any]:
        runner = self._get_runner(strategy_id)
        async with self._lock:
            if (
                runner.state in (StrategyState.STOPPED, StrategyState.REGISTERED)
                and not runner.subscriptions
            ):
                runner.state = StrategyState.STOPPED
                return runner.to_dict()

            await self._detach_bus_listeners(runner)
            try:
                await runner.strategy.on_stop()
            except Exception as exc:
                runner.error_count += 1
                runner.last_error = str(exc)
                logger.exception("Strategy '%s' raised during on_stop()", strategy_id)
            finally:
                await runner.ctx.cleanup_resources()
                runner.state = StrategyState.STOPPED
                runner.stopped_at = now(IST)

            logger.info("Strategy '%s' stopped.", strategy_id)
        return runner.to_dict()

    async def start_enabled(self, strategy_ids: list[str]) -> None:
        for sid in strategy_ids:
            try:
                await self.start_strategy(sid)
            except Exception:
                logger.error("Auto-start failed for strategy '%s'", sid)

    async def stop_all(self) -> None:
        for sid in list(self._runners.keys()):
            try:
                await self.stop_strategy(sid)
            except Exception:
                logger.exception("Error stopping strategy '%s' during shutdown", sid)

    # ------------------------------------------------------------------
    # Fault-Isolated Bus Dispatchers
    # ------------------------------------------------------------------

    def _attach_bus_listeners(self, runner: StrategyRunner) -> None:
        sid = runner.strategy.strategy_id

        async def _on_tick_event(event: Event) -> None:
            if runner.state != StrategyState.RUNNING:
                return
            try:
                await runner.strategy.on_tick(event.payload)
                runner.ticks_processed += 1
            except Exception as exc:
                runner.error_count += 1
                runner.last_error = str(exc)
                logger.exception("Unhandled error in %s.on_tick()", sid)

        async def _on_candle_event(event: Event) -> None:
            if runner.state != StrategyState.RUNNING:
                return
            try:
                await runner.strategy.on_candle(event.payload)
                runner.candles_processed += 1
            except Exception as exc:
                runner.error_count += 1
                runner.last_error = str(exc)
                logger.exception("Unhandled error in %s.on_candle()", sid)

        async def _on_order_event(event: Event) -> None:
            if runner.state not in (StrategyState.RUNNING, StrategyState.PAUSED):
                return
            try:
                await runner.strategy.on_order_update(event.payload, event.meta or {})
                runner.orders_processed += 1
            except Exception as exc:
                runner.error_count += 1
                runner.last_error = str(exc)
                logger.exception("Unhandled error in %s.on_order_update()", sid)

        runner.subscriptions = [
            self._msg_bus.subscribe(
                topic=Topic.TICK,
                handler=_on_tick_event,
                queue_policy=QueuePolicy.LATEST_BY_KEY,
                name=f"strategy:{sid}:ticks",
            ),
            self._msg_bus.subscribe(
                topic=Topic.CANDLE,
                handler=_on_candle_event,
                queue_policy=QueuePolicy.FIFO,
                name=f"strategy:{sid}:candles",
            ),
            self._msg_bus.subscribe(
                topic=Topic.ORDER_UPDATE,
                handler=_on_order_event,
                key=sid,
                queue_policy=QueuePolicy.FIFO,
                name=f"strategy:{sid}:orders",
            ),
        ]

    async def _detach_bus_listeners(self, runner: StrategyRunner) -> None:
        subs = list(runner.subscriptions)
        runner.subscriptions.clear()
        for sub in subs:
            try:
                await self._msg_bus.unsubscribe(sub)
            except Exception:
                logger.exception("Failed to unsubscribe listener '%s'", sub.name)

    # ------------------------------------------------------------------
    # Queries
    # ------------------------------------------------------------------

    def _get_runner(self, strategy_id: str) -> StrategyRunner:
        runner = self._runners.get(strategy_id.strip())
        if runner is None:
            raise KeyError(f"Strategy not found: {strategy_id}")
        return runner

    def get_strategy(self, strategy_id: str) -> dict[str, Any]:
        return self._get_runner(strategy_id).to_dict()

    def list_strategies(self) -> list[dict[str, Any]]:
        return [r.to_dict() for r in self._runners.values()]