"""Bonus: Async-safe sliding-window rate limiter with X-RateLimit-* headers."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass


@dataclass
class RateLimitResult:
    allowed: bool
    limit: int
    remaining: int
    reset_at: int
    retry_after: int


class SlidingWindowRateLimiter:
    """Per-key sliding-window log rate limiter (with periodic eviction)."""

    def __init__(self, window_seconds: float = 60.0) -> None:
        self.window_seconds = window_seconds
        self._buckets: dict[str, deque[float]] = {}
        self._lock = asyncio.Lock()
        self._last_gc: float = time.time()
        self.total_blocked: int = 0

    async def check(self, key: str, limit: int) -> RateLimitResult:
        now = time.time()
        cutoff = now - self.window_seconds
        async with self._lock:
            q = self._buckets.get(key)
            if q is None:
                q = deque()
                self._buckets[key] = q
            while q and q[0] <= cutoff:
                q.popleft()

            if len(q) >= limit:
                oldest = q[0]
                retry_after = max(1, int(self.window_seconds - (now - oldest)) + 1)
                self.total_blocked += 1
                return RateLimitResult(
                    allowed=False,
                    limit=limit,
                    remaining=0,
                    reset_at=int(oldest + self.window_seconds),
                    retry_after=retry_after,
                )

            q.append(now)
            remaining = max(0, limit - len(q))
            reset_at = int((q[0] if q else now) + self.window_seconds)

            # Opportunistic cleanup so idle keys do not leak memory
            if now - self._last_gc > 120.0:
                self._last_gc = now
                stale_keys = [k for k, v in self._buckets.items() if not v or v[-1] <= cutoff]
                for k in stale_keys:
                    self._buckets.pop(k, None)

            return RateLimitResult(
                allowed=True,
                limit=limit,
                remaining=remaining,
                reset_at=reset_at,
                retry_after=0,
            )

