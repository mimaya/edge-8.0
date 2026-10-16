import asyncio
import time
from collections import deque
from dataclasses import dataclass


@dataclass(frozen=True)
class RateLimit:
    max_requests: int
    period: float


class RateLimiter:
    def __init__(self, limits: list[RateLimit]):
        if not limits:
            raise ValueError("At least one rate limit is required")
        self.limits = limits
        self._requests = deque()
        self._lock = asyncio.Lock()

    async def acquire(self):
        while True:
            async with self._lock:
                now = time.monotonic()
                self._remove_expired(now)

                wait_time = self._required_wait(now)

                if wait_time == 0:
                    self._requests.append(now)
                    return

            await asyncio.sleep(wait_time)

    def _remove_expired(self, now: float):
        max_period = max(limit.period for limit in self.limits)

        while self._requests and now - self._requests[0] >= max_period:
            self._requests.popleft()

    def _required_wait(self, now: float) -> float:
        wait_time = 0.0

        for limit in self.limits:
            if len(self._requests) >= limit.max_requests:
                index = len(self._requests) - limit.max_requests
                request_time = self._requests[index]
                wait_time = max(
                    wait_time,
                    request_time + limit.period - now,
                )

        return max(0.0, wait_time)