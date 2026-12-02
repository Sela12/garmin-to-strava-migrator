"""Rate limiter tracking Strava's 15-minute and daily request windows."""
import asyncio
import logging
import random
import time
from collections import deque
from collections.abc import Mapping

logger = logging.getLogger(__name__)

DAY_SECONDS = 24 * 3600


class AsyncRateLimiter:
    """Caps requests to the current window and daily limits from Strava headers."""

    def __init__(self, initial_daily_limit: int = 1000, initial_window_limit: int = 100):
        self.daily_limit = initial_daily_limit
        self.window_limit = initial_window_limit
        self.window_size = 15 * 60
        self.daily_count = 0
        self.daily_start_time = time.time()
        self.window_requests: deque[float] = deque()
        self._lock = asyncio.Lock()

    def _prune_window(self) -> None:
        now = time.time()
        while self.window_requests and self.window_requests[0] < now - self.window_size:
            self.window_requests.popleft()

    async def acquire(self) -> None:
        """Wait until this request fits in both windows, then claim it."""
        while True:
            async with self._lock:
                now = time.time()
                if now - self.daily_start_time > DAY_SECONDS:
                    self.daily_count = 0
                    self.daily_start_time = now

                if self.daily_count >= self.daily_limit:
                    logger.info("Daily limit of %d reached. Sleeping for 24 hours.", self.daily_limit)
                    await asyncio.sleep(DAY_SECONDS)
                    self.daily_count = 0
                    self.daily_start_time = time.time()
                    continue

                self._prune_window()
                if len(self.window_requests) < self.window_limit:
                    self.window_requests.append(time.time())
                    self.daily_count += 1
                    return

                wait_time = self.window_requests[0] + self.window_size - now

            # Sleep in short increments so the wait stays cancellable
            sleep_for = min(max(wait_time, 0.5), 5.0)
            logger.debug("RateLimiter waiting %.1fs before trying again", sleep_for)
            await asyncio.sleep(sleep_for)

    def update_limits(self, headers: Mapping[str, str] | None) -> None:
        """Sync limits and current usage from Strava's rate-limit headers."""
        if not headers:
            return

        try:
            short_term_usage, short_term_limit = map(int, headers.get("X-RateLimit-Usage", "0,0").split(','))
            long_term_usage, long_term_limit = map(int, headers.get("X-RateLimit-Limit", "0,0").split(','))
        except (ValueError, IndexError):
            logger.info("Could not parse Strava rate limit headers.")
            return

        if short_term_limit > 0:
            self.window_limit = short_term_limit
        if long_term_limit > 0:
            self.daily_limit = long_term_limit

        self._prune_window()
        while len(self.window_requests) < short_term_usage:
            self.window_requests.append(time.time())
        self.daily_count = long_term_usage

    async def force_backoff(self, retry_after: float | None = None) -> None:
        """Sleep after a 429, honoring Retry-After up to a cap, with jitter."""
        if retry_after is None:
            wait_time = max(1.0, min(self.window_size / max(self.window_limit, 1), 60.0))
        else:
            wait_time = float(retry_after)
        wait_time = min(max(wait_time, 1.0), 300.0)
        total = wait_time + random.uniform(0, min(5.0, wait_time * 0.1))
        logger.info("Forced backoff due to 429. Sleeping for %.1f seconds (retry_after=%s).", total, retry_after)
        await asyncio.sleep(total)
