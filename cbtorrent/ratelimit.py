"""Lightweight async token-bucket rate limiter for download/upload caps."""
import asyncio
import math
from time import perf_counter

MAX_BURST_BYTES = 256 * 1024


class RateLimiter:
    """Smooth byte-rate limiter; rate <= 0 disables throttling."""

    __slots__ = ("rate", "burst", "_tokens", "_clock", "_last", "_lock")

    def __init__(self, rate: float = 0.0, *, burst: float | None = None, clock=perf_counter):
        if not math.isfinite(rate) or rate < 0:
            raise ValueError("rate limit must be finite and >= 0")
        self.rate = float(rate)
        if burst is None:
            self.burst = min(self.rate, float(MAX_BURST_BYTES)) if self.rate > 0 else 0.0
        else:
            if not math.isfinite(burst) or burst < 0:
                raise ValueError("burst must be finite and >= 0")
            self.burst = float(burst)
        self._tokens = self.burst
        self._clock = clock
        self._last = None
        self._lock = None

    @property
    def enabled(self) -> bool:
        return self.rate > 0.0

    def _refill(self, now: float) -> None:
        last = self._last
        if last is None:
            self._last = now
            return
        elapsed = now - last
        if elapsed > 0.0:
            self._last = now
            self._tokens = min(self.burst, self._tokens + elapsed * self.rate)

    async def acquire(self, nbytes: int) -> None:
        """Consume `nbytes` tokens, sleeping smoothly when the bucket is empty."""
        if self.rate <= 0.0 or nbytes <= 0:
            return
        if self._lock is None:
            self._lock = asyncio.Lock()
        async with self._lock:
            self._refill(self._clock())
            remaining = float(nbytes)
            while remaining > 0.0:
                if self._tokens >= remaining:
                    self._tokens -= remaining
                    return
                if self._tokens > 0.0:
                    remaining -= self._tokens
                    self._tokens = 0.0
                wait = min(2.0, remaining / self.rate)
                await asyncio.sleep(wait)
                self._refill(self._clock())
