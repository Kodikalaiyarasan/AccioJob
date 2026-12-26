"""Async dispatch queue with deduplication and durable DB recovery support."""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass, field
from typing import Any


@dataclass(order=True)
class DispatchJob:
    priority: float
    created_at: float
    order_id: str = field(compare=False)
    reason: str = field(compare=False, default="order_ready")
    attempt: int = field(compare=False, default=1)


class DispatchQueue:
    """Priority-aware async dispatch queue (never executes dispatch inside HTTP request).

    High-surge orders receive lower priority values so they are dispatched first.
    Optional Redis list/stream mirror is supported when REDIS_URL is configured.
    """

    def __init__(self, *, maxsize: int = 20_000, redis_client: Any = None) -> None:
        self._queue: asyncio.PriorityQueue[DispatchJob] = asyncio.PriorityQueue(maxsize=maxsize)
        self._inflight: set[str] = set()
        self._redis = redis_client
        self.total_enqueued: int = 0
        self.total_dequeued: int = 0

    async def enqueue(
        self,
        order_id: str,
        *,
        reason: str = "order_ready",
        surge_multiplier: float = 1.0,
        attempt: int = 1,
        force: bool = False,
    ) -> bool:
        if not force and order_id in self._inflight:
            return False
        self._inflight.add(order_id)
        # Higher surge => lower numeric priority => dequeued sooner
        priority = -float(surge_multiplier)
        job = DispatchJob(
            priority=priority,
            created_at=time.time(),
            order_id=order_id,
            reason=reason,
            attempt=attempt,
        )
        await self._queue.put(job)
        self.total_enqueued += 1
        if self._redis is not None:
            try:
                await self._redis.rpush(
                    "tomato:dispatch:audit",
                    json.dumps({"order_id": order_id, "reason": reason, "attempt": attempt, "ts": job.created_at}),
                )
            except Exception:
                pass
        return True

    async def dequeue(self, timeout: float = 0.5) -> DispatchJob | None:
        try:
            job = await asyncio.wait_for(self._queue.get(), timeout=timeout)
            self._inflight.discard(job.order_id)
            self.total_dequeued += 1
            return job
        except asyncio.TimeoutError:
            return None

    def mark_done(self) -> None:
        self._queue.task_done()

    def size(self) -> int:
        return self._queue.qsize()

