

from abc import ABC

from edge.core.msg_bus import MsgBus
from edge.services.candle_streamer import CandleStreamer


class BaseStrategy(ABC):
    """
    Base class for event-driven trading strategies.

    Automatically manages:
    - CandleStreamer registration (`reg_id`) & cleanup on stop
    - InMemoryMsgBus subscriptions & cleanup on stop
    - Order submission helpers tagged with `strategy_id`
    """
    
    def __init__(self, config, 
                 msg_bus: MsgBus, 
                 candle_streamer: CandleStreamer):
        self.config = config
        self.msg_bus = msg_bus
        self.candle_streamer = candle_streamer
        