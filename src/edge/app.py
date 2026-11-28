import asyncio
from datetime import datetime
from zoneinfo import ZoneInfo

from edge.angel_broker.angel_broker_client import AngelBrokerClient
from edge.api_server import ApiServer
from edge.core.scheduler import Scheduler
from edge.core.utils import get_next_aligned_time
from edge.services.config_service import ConfigService
from edge.services.logging_service import LoggingService
from edge.services.in_memory_msg_bus import InMemoryMsgBus
from edge.services.candle_streamer import CandleStreamer


class Application:
    def __init__(self) -> None:
        self.logging = LoggingService()
        self.config = ConfigService()
        self.logging.configure()
        self.config.load()

        # In Application.__init__:
        self.msg_bus = InMemoryMsgBus()
        self.scheduler = Scheduler()
        self.broker_client = AngelBrokerClient(**self.config.get("angel_broker", {}))
        self.candle_streamer = CandleStreamer(
            broker_client=self.broker_client,
            msg_bus=self.msg_bus,
            scheduler=self.scheduler,
        )
        self.api = ApiServer(self)

    async def start(self) -> None:
        # Initialize message bus
        await self.msg_bus.initialize()
        
        # Await broker initialization (login + instrument load)
        await self.broker_client.initialize()

        await self.scheduler.start()
        await self.api.start()

        # 2. Test instrument lookup
        nifty_inst = self.broker_client.get_instrument_by_token("99926000")
        print("Instrument by Token (99926000):", nifty_inst)

        # 3. Fetch candles (Note: NSE cash instruments use '-EQ' suffix in Angel)
        candles = await self.broker_client.get_candles(
            exchange="NSE",
            symbol="RELIANCE-EQ",
            interval=1,
            start=datetime(2026, 10, 1, 9, 15, 0, tzinfo=ZoneInfo("Asia/Kolkata")),
            end=datetime(2026, 10, 1, 15, 30, 0, tzinfo=ZoneInfo("Asia/Kolkata")),
        )
        print(f"Fetched {len(candles)} candles for RELIANCE-EQ on NSE")

        # 4. Schedule periodic tasks
        self.scheduler.schedule_every(
            name="hello_world",
            callback=self.hello_world,
            interval=60,
            first_run=get_next_aligned_time(0),
        )

    async def hello_world(self) -> None:
        print("Hello World")

    async def stop(self) -> None:
        await self.api.stop()
        await self.candle_streamer.stop_all()
        await self.scheduler.stop()
        # Cleanly terminate broker session on shutdown
        await self.broker_client.close()
        await self.msg_bus.cleanup()

    async def run(self) -> None:
        try:
            await self.start()
            await self.api.wait()
        finally:
            await self.stop()

    def main(self) -> None:
        asyncio.run(self.run())


if __name__ == "__main__":
    Application().main()