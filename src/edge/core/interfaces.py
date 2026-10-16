



from edge.core.models import Instrument


class EdgeException(Exception):
    """Base exception class for the Edge application."""
    pass

class BrokerClient:
    def __init__(self):
        ...
    
    def start(self) -> None:
        """Starts the broker client and loads instruments."""
        raise NotImplementedError("start() must be implemented by subclasses.")
    def fetch_instruments(self) -> list[Instrument]:
        """Downloads, parses, and returns a flat list of structured Instrument data models."""
        raise NotImplementedError("fetch_instruments() must be implemented by subclasses.")