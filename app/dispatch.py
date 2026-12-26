"""Async dispatch worker: nearest-rider matching, 30s timeout cascade, route batching, surge scoring."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Optional

from app.config import Settings
from app.db import Database, new_id
from app.events import EventBus
from app.geo import SpatialLocationStore, direction_cosine, haversine_km
from app.queue import DispatchJob, DispatchQueue
from app.surge import SurgeEngine

logger = logging.getLogger("tomato.dispatch")


class DispatchWorker:
    """Background worker pool consuming from DispatchQueue + running timeout & offline reapers."""

    def __init__(
        self,
        *,
        db: Database,
        location_store: SpatialLocationStore,
        event_bus: EventBus,
        queue: DispatchQueue,
        surge: SurgeEngine,
        settings: Settings,
        num_workers: int = 4,
    ) -> None:
        self.db = db
        self.location_store = location_store
        self.event_bus = event_bus
        self.queue = queue
        self.surge = surge
        self.settings = settings
        self.num_workers = num_workers

        self._tasks: list[asyncio.Task[Any]] = []
        self._running = False
        self.stale_accept_rejections: int = 0
        self.double_assignment_prevented: int = 0
        self.capacity_rejections: int = 0
        self.offers_created: int = 0
        self.offers_expired: int = 0
        self.batched_offers_created: int = 0

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        # Re-enqueue any unassigned READY orders surviving a restart
        for order in self.db.list_unassigned_ready_orders():
            await self.queue.enqueue(
                order["id"],
                reason="startup_recovery",
                surge_multiplier=float(order.get("surge_multiplier", 1.0)),
            )
        for i in range(self.num_workers):
            self._tasks.append(asyncio.create_task(self._worker_loop(i), name=f"dispatch-worker-{i}"))
        self._tasks.append(asyncio.create_task(self._reaper_loop(), name="dispatch-reaper"))
        self._tasks.append(asyncio.create_task(self._location_flush_loop(), name="location-flusher"))

    async def stop(self) -> None:
        self._running = False
        for t in self._tasks:
            t.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        # Final flush of coalesced rider locations
        dirty = await self.location_store.pop_dirty_batch()
        if dirty:
            self.db.flush_rider_locations(dirty)

    async def _worker_loop(self, worker_idx: int) -> None:
        while self._running:
            try:
                job = await self.queue.dequeue(timeout=0.5)
                if job is None:
                    continue
                try:
                    await self.process_job(job)
                finally:
                    self.queue.mark_done()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.exception("Dispatch worker %d error: %s", worker_idx, exc)
                await asyncio.sleep(0.1)

    async def _reaper_loop(self) -> None:
        while self._running:
            try:
                await asyncio.sleep(self.settings.dispatch_sweep_interval_seconds)
                # 1) Expire timed-out offers & re-enqueue immediately
                expired = self.db.reap_expired_offers()
                for offer in expired:
                    self.offers_expired += 1
                    order = self.db.get_order(offer["order_id"])
                    if order and order["status"] == "READY" and order["assigned_rider_id"] is None:
                        await self.event_bus.publish_order_event(
                            order["id"],
                            "offer_expired",
                            {
                                "offer_id": offer["offer_id"],
                                "rider_id": offer["rider_id"],
                                "status": "READY",
                                "message": "Offer timed out; searching next nearest rider",
                            },
                        )
                        await self.queue.enqueue(
                            order["id"],
                            reason="offer_expired",
                            surge_multiplier=float(order.get("surge_multiplier", 1.0)),
                            attempt=int(order.get("dispatch_attempts", 0)) + 1,
                        )

                # 2) Recover any unassigned READY orders with no active offer
                for order in self.db.list_unassigned_ready_orders():
                    await self.queue.enqueue(
                        order["id"],
                        reason="retry_unassigned",
                        surge_multiplier=float(order.get("surge_multiplier", 1.0)),
                        attempt=int(order.get("dispatch_attempts", 0)) + 1,
                    )

                # 3) Mark silent riders offline (>60s)
                reaped_riders = await self.location_store.reap_offline()
                if reaped_riders:
                    await self.event_bus.publish_ops_event(
                        "riders_offline",
                        {"rider_ids": reaped_riders, "count": len(reaped_riders)},
                    )
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.exception("Dispatch reaper error: %s", exc)

    async def _location_flush_loop(self) -> None:
        while self._running:
            try:
                await asyncio.sleep(self.settings.location_flush_interval_seconds)
                dirty = await self.location_store.pop_dirty_batch()
                if dirty:
                    self.db.flush_rider_locations(dirty)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.exception("Location flush loop error: %s", exc)

    def _evaluate_batch_candidate(
        self,
        *,
        order: dict[str, Any],
        rider_id: str,
    ) -> tuple[bool, Optional[str], float]:
        """Return (can_batch, batch_id, detour_km) if rider carries 1 compatible order."""
        if not self.settings.batching_enabled:
            return False, None, 0.0
        active_orders = self.db.get_rider_active_orders(rider_id)
        if not active_orders:
            return False, None, 0.0
        if len(active_orders) != 1:
            return False, None, 0.0

        existing = active_orders[0]
        if existing["id"] == order["id"]:
            return False, None, 0.0

        pickup_detour = haversine_km(
            existing["pickup_lat"],
            existing["pickup_lng"],
            order["pickup_lat"],
            order["pickup_lng"],
        )
        dropoff_detour = haversine_km(
            existing["dropoff_lat"],
            existing["dropoff_lng"],
            order["dropoff_lat"],
            order["dropoff_lng"],
        )
        cos_sim = direction_cosine(
            (existing["pickup_lat"], existing["pickup_lng"]),
            (existing["dropoff_lat"], existing["dropoff_lng"]),
            (order["pickup_lat"], order["pickup_lng"]),
            (order["dropoff_lat"], order["dropoff_lng"]),
        )
        if (
            pickup_detour <= self.settings.batch_max_pickup_detour_km
            and dropoff_detour <= self.settings.batch_max_dropoff_detour_km
            and cos_sim >= self.settings.batch_min_direction_cosine
        ):
            batch_id = existing.get("batch_id") or new_id("bat", 8)
            return True, batch_id, round(pickup_detour + 0.5 * dropoff_detour, 3)
        return False, None, 0.0

    def _rank_candidates(
        self,
        *,
        order: dict[str, Any],
        radius_km: float,
        excluded_riders: set[str],
    ) -> list[dict[str, Any]]:
        nearby = self.location_store.find_nearby(
            order["pickup_lat"],
            order["pickup_lng"],
            radius_km,
            limit=200,
        )
        if not nearby:
            return []
        rider_ids = [rec.rider_id for rec, _ in nearby if rec.rider_id not in excluded_riders]
        if not rider_ids:
            return []
        rider_rows = self.db.get_riders_by_ids(rider_ids)
        pending_counts = self.db.get_pending_offer_counts(rider_ids)

        ranked: list[dict[str, Any]] = []
        surge_mult = float(order.get("surge_multiplier", 1.0))

        for rec, dist_km in nearby:
            if rec.rider_id in excluded_riders:
                continue
            row = rider_rows.get(rec.rider_id)
            if not row:
                continue
            active = int(row["active_order_count"])
            pending = int(pending_counts.get(rec.rider_id, 0))
            cap = int(row["capacity"])
            if (active + pending) >= cap:
                continue

            is_batched = False
            batch_id: Optional[str] = None
            detour_km = 0.0

            if active > 0:
                can_batch, b_id, d_km = self._evaluate_batch_candidate(
                    order=order,
                    rider_id=rec.rider_id,
                )
                if not can_batch:
                    continue
                is_batched = True
                batch_id = b_id
                detour_km = d_km

            # Lower score is better: distance + small load penalty - batch synergy bonus
            # Surge widens effective matching flexibility via caller radius expansion.
            batch_bonus = -0.75 if (is_batched and detour_km <= 1.0) else (0.35 * detour_km if is_batched else 0.0)
            load_penalty = 0.25 * active
            score = dist_km + load_penalty + batch_bonus
            # Slight urgency factor doesn't break nearest-rider ordering for idle riders
            if surge_mult > 1.0 and is_batched:
                score -= min(0.4, (surge_mult - 1.0) * 0.25)

            ranked.append(
                {
                    "rider_id": rec.rider_id,
                    "distance_km": dist_km,
                    "score": score,
                    "is_batched": is_batched,
                    "batch_id": batch_id,
                    "detour_km": detour_km,
                    "active_order_count": active,
                    "capacity": cap,
                }
            )

        ranked.sort(key=lambda c: (c["score"], c["distance_km"]))
        return ranked

    async def process_job(self, job: DispatchJob) -> Optional[dict[str, Any]]:
        order = self.db.get_order(job.order_id)
        if order is None:
            return None
        if order["status"] != "READY" or order["assigned_rider_id"] is not None:
            return None

        # Expand search radius slightly under surge or repeated attempts
        surge_mult = float(order.get("surge_multiplier", 1.0))
        attempt = int(order.get("dispatch_attempts", 0))
        radius_km = min(
            self.settings.dispatch_max_radius_km,
            self.settings.dispatch_initial_radius_km
            + (attempt // 3) * 2.5
            + max(0.0, (surge_mult - 1.0) * 2.0),
        )

        excluded = self.db.get_rejected_or_expired_riders(order["id"])
        candidates = self._rank_candidates(
            order=order,
            radius_km=radius_km,
            excluded_riders=excluded,
        )

        # If every nearby rider already expired/declined, allow retry on a later wave
        if not candidates and excluded:
            candidates = self._rank_candidates(
                order=order,
                radius_km=self.settings.dispatch_max_radius_km,
                excluded_riders=set(),
            )

        if not candidates:
            return None

        for cand in candidates:
            offer = self.db.create_offer_atomic(
                order_id=order["id"],
                rider_id=cand["rider_id"],
                distance_km=cand["distance_km"],
                score=cand["score"],
                timeout_seconds=self.settings.dispatch_offer_timeout_seconds,
                is_batched=cand["is_batched"],
                batch_id=cand["batch_id"],
                detour_km=cand["detour_km"],
                surge_multiplier=surge_mult,
            )
            if offer is not None:
                self.offers_created += 1
                if cand["is_batched"]:
                    self.batched_offers_created += 1
                await self.event_bus.publish_order_event(
                    order["id"],
                    "offer_sent",
                    {
                        "offer_id": offer["offer_id"],
                        "rider_id": offer["rider_id"],
                        "distance_km": offer["distance_km"],
                        "expires_at": offer["expires_at"],
                        "is_batched": bool(offer["is_batched"]),
                        "batch_id": offer["batch_id"],
                        "surge_multiplier": offer["surge_multiplier"],
                        "status": order["status"],
                    },
                )
                return offer
        return None

