"""Real-time pub/sub hub for SSE and WebSocket order tracking + ops live stream."""

from __future__ import annotations

import asyncio
import json
import time
from collections import deque
from typing import Any, Optional


class EventBus:
    """In-process fan-out broker with replay buffer per order and optional Redis Pub/Sub bridge."""

    def __init__(self, *, history_size: int = 50, redis_client: Any = None) -> None:
        self._order_subs: dict[str, set[asyncio.Queue[dict[str, Any]]]] = {}
        self._ops_subs: set[asyncio.Queue[dict[str, Any]]] = set()
        self._order_history: dict[str, deque[dict[str, Any]]] = {}
        self._history_size = history_size
        self._redis = redis_client
        self._seq: int = 0
        self.total_published: int = 0

    def subscribe_order(self, order_id: str) -> tuple[asyncio.Queue[dict[str, Any]], list[dict[str, Any]]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=200)
        self._order_subs.setdefault(order_id, set()).add(q)
        history = list(self._order_history.get(order_id, ()))
        return q, history

    def unsubscribe_order(self, order_id: str, q: asyncio.Queue[dict[str, Any]]) -> None:
        subs = self._order_subs.get(order_id)
        if subs:
            subs.discard(q)
            if not subs:
                self._order_subs.pop(order_id, None)

    def subscribe_ops(self) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=500)
        self._ops_subs.add(q)
        return q

    def unsubscribe_ops(self, q: asyncio.Queue[dict[str, Any]]) -> None:
        self._ops_subs.discard(q)

    def _offer_nonblocking(self, q: asyncio.Queue[dict[str, Any]], event: dict[str, Any]) -> None:
        try:
            q.put_nowait(event)
        except asyncio.QueueFull:
            # Drop oldest event so a slow client never stalls dispatch or other subscribers
            try:
                q.get_nowait()
            except asyncio.QueueEmpty:
                pass
            try:
                q.put_nowait(event)
            except asyncio.QueueFull:
                pass

    async def publish_order_event(
        self,
        order_id: str,
        event_type: str,
        data: dict[str, Any],
        *,
        broadcast_ops: bool = True,
    ) -> dict[str, Any]:
        self._seq += 1
        self.total_published += 1
        event = {
            "id": self._seq,
            "type": event_type,
            "order_id": order_id,
            "timestamp": time.time(),
            "data": data,
        }
        hist = self._order_history.get(order_id)
        if hist is None:
            hist = deque(maxlen=self._history_size)
            self._order_history[order_id] = hist
        hist.append(event)

        for q in list(self._order_subs.get(order_id, ())):
            self._offer_nonblocking(q, event)

        if broadcast_ops:
            for q in list(self._ops_subs):
                self._offer_nonblocking(q, event)

        if self._redis is not None:
            try:
                await self._redis.publish(f"tomato:order:{order_id}", json.dumps(event))
            except Exception:
                pass
        return event

    async def publish_ops_event(self, event_type: str, data: dict[str, Any]) -> dict[str, Any]:
        self._seq += 1
        self.total_published += 1
        event = {
            "id": self._seq,
            "type": event_type,
            "timestamp": time.time(),
            "data": data,
        }
        for q in list(self._ops_subs):
            self._offer_nonblocking(q, event)
        return event

    def active_subscriber_count(self) -> int:
        return sum(len(s) for s in self._order_subs.values()) + len(self._ops_subs)

