
from logging import getLogger
from edge.core.interfaces import BrokerClient

logger = getLogger("edge.candle_service")


class CandleService:
    
    def __init__(self, broker_client: BrokerClient):
        self.broker_client = broker_client