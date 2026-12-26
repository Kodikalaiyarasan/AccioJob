"""Spatial index, distance/ETA math, 60s offline detection, and optional Redis GEO adapter."""

from __future__ import annotations

import asyncio
import math
import time
from dataclasses import dataclass
from typing import Any, Optional

EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    return 2.0 * EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(a)))


def direction_cosine(
    origin_a: tuple[float, float],
    dest_a: tuple[float, float],
    origin_b: tuple[float, float],
    dest_b: tuple[float, float],
) -> float:
    """Cosine similarity between two delivery vectors (used for route batching)."""
    ax, ay = dest_a[1] - origin_a[1], dest_a[0] - origin_a[0]
    bx, by = dest_b[1] - origin_b[1], dest_b[0] - origin_b[0]
    mag_a = math.hypot(ax, ay)
    mag_b = math.hypot(bx, by)
    if mag_a < 1e-6 or mag_b < 1e-6:
        return 1.0  # Co-located dropoffs are always compatible
    return (ax * bx + ay * by) / (mag_a * mag_b)


def zone_id_for(lat: float, lng: float, cell_deg: float = 0.01) -> str:
    """~1.1 km city grid cell used for surge pricing and ops analytics."""
    return f"z_{int(math.floor(lat / cell_deg))}_{int(math.floor(lng / cell_deg))}"


def estimate_travel_seconds(distance_km: float, speed_kmh: float = 24.0) -> int:
    """Realistic urban road factor (1.3x straight-line distance) converted to seconds."""
    road_km = max(0.0, distance_km) * 1.3
    speed_km_per_sec = max(speed_kmh, 5.0) / 3600.0
    return int(round(road_km / speed_km_per_sec))


def estimate_order_eta(
    *,
    status: str,
    pickup_lat: float,
    pickup_lng: float,
    dropoff_lat: float,
    dropoff_lng: float,
    rider_lat: Optional[float] = None,
    rider_lng: Optional[float] = None,
    speed_kmh: float = 24.0,
    pickup_handoff_seconds: int = 120,
    prep_time_estimate_seconds: int = 420,
) -> tuple[Optional[int], Optional[float], Optional[float]]:
    """Return (eta_seconds, rider_to_pickup_km, remaining_km)."""
    if status in {"DELIVERED", "CANCELLED"}:
        return 0, 0.0, 0.0

    trip_km = haversine_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)
    trip_sec = estimate_travel_seconds(trip_km, speed_kmh)

    if status == "PLACED":
        return prep_time_estimate_seconds + pickup_handoff_seconds + trip_sec, None, round(trip_km, 3)

    if status == "ACCEPTED":
        eta = prep_time_estimate_seconds + pickup_handoff_seconds + trip_sec
        return eta, None, round(trip_km, 3)

    if status == "READY":
        if rider_lat is not None and rider_lng is not None:
            to_pickup_km = haversine_km(rider_lat, rider_lng, pickup_lat, pickup_lng)
            to_pickup_sec = estimate_travel_seconds(to_pickup_km, speed_kmh)
            return (
                to_pickup_sec + pickup_handoff_seconds + trip_sec,
                round(to_pickup_km, 3),
                round(to_pickup_km + trip_km, 3),
            )
        # Waiting for rider assignment: assume ~5 min pickup wait + delivery
        return 300 + trip_sec, None, round(trip_km, 3)

    if status == "PICKED_UP":
        if rider_lat is not None and rider_lng is not None:
            to_drop_km = haversine_km(rider_lat, rider_lng, dropoff_lat, dropoff_lng)
            return estimate_travel_seconds(to_drop_km, speed_kmh), 0.0, round(to_drop_km, 3)
        return trip_sec, 0.0, round(trip_km, 3)

    return None, None, None


@dataclass
class RiderLocRecord:
    rider_id: str
    lat: float
    lng: float
    heading: float
    speed_kmh: float
    last_seen_at: float
    cell: tuple[int, int]
    online: bool = True


class SpatialLocationStore:
    """High-throughput rider location store backed by an O(1) grid index.

    - Writes update an in-memory cell map in O(1) with zero DB locks on the hot path.
    - Dirty records are coalesced and flushed to SQLite in batched transactions.
    - Optional Redis GEO mirror enables multi-node horizontal scale (`REDIS_URL`).
    - Riders silent beyond `offline_seconds` (default 60s) are filtered lazily AND reaped periodically.
    """

    def __init__(
        self,
        *,
        offline_seconds: float = 60.0,
        cell_deg: float = 0.005,  # ~550m cells at equator
        redis_client: Any = None,
    ) -> None:
        self.offline_seconds = offline_seconds
        self.cell_deg = cell_deg
        self.redis = redis_client
        self._riders: dict[str, RiderLocRecord] = {}
        self._cells: dict[tuple[int, int], set[str]] = {}
        self._dirty: dict[str, RiderLocRecord] = {}
        self._lock = asyncio.Lock()
        self.total_writes: int = 0
        self.total_flushes: int = 0
        self.total_reaped: int = 0

    def _cell(self, lat: float, lng: float) -> tuple[int, int]:
        return (int(math.floor(lat / self.cell_deg)), int(math.floor(lng / self.cell_deg)))

    async def update_location(
        self,
        rider_id: str,
        lat: float,
        lng: float,
        *,
        heading: float = 0.0,
        speed_kmh: float = 24.0,
        timestamp: Optional[float] = None,
    ) -> RiderLocRecord:
        ts = timestamp if timestamp is not None else time.time()
        new_cell = self._cell(lat, lng)
        async with self._lock:
            existing = self._riders.get(rider_id)
            if existing is not None and existing.cell != new_cell:
                bucket = self._cells.get(existing.cell)
                if bucket:
                    bucket.discard(rider_id)
                    if not bucket:
                        self._cells.pop(existing.cell, None)
            rec = RiderLocRecord(
                rider_id=rider_id,
                lat=lat,
                lng=lng,
                heading=heading,
                speed_kmh=speed_kmh,
                last_seen_at=ts,
                cell=new_cell,
                online=(time.time() - ts) <= self.offline_seconds,
            )
            self._riders[rider_id] = rec
            self._cells.setdefault(new_cell, set()).add(rider_id)
            self._dirty[rider_id] = rec
            self.total_writes += 1

        if self.redis is not None:
            try:
                pipe = self.redis.pipeline(transaction=False)
                pipe.geoadd("tomato:riders:geo", (lng, lat, rider_id))
                pipe.zadd("tomato:riders:heartbeat", {rider_id: ts})
                await pipe.execute()
            except Exception:
                # Hot in-memory index keeps operating if Redis momentarily blips
                pass
        return rec

    def get(self, rider_id: str, now: Optional[float] = None) -> Optional[RiderLocRecord]:
        rec = self._riders.get(rider_id)
        if rec is None:
            return None
        current = now if now is not None else time.time()
        rec.online = (current - rec.last_seen_at) <= self.offline_seconds
        return rec

    def is_online(self, rider_id: str, now: Optional[float] = None) -> bool:
        rec = self._riders.get(rider_id)
        if rec is None:
            return False
        current = now if now is not None else time.time()
        return (current - rec.last_seen_at) <= self.offline_seconds

    def find_nearby(
        self,
        lat: float,
        lng: float,
        radius_km: float,
        *,
        now: Optional[float] = None,
        limit: int = 100,
    ) -> list[tuple[RiderLocRecord, float]]:
        """Grid ring search returning online riders within radius_km sorted by distance."""
        current = now if now is not None else time.time()
        lat_deg_km = 111.32
        lng_deg_km = max(111.32 * math.cos(math.radians(lat)), 10.0)
        lat_steps = max(1, int(math.ceil((radius_km / lat_deg_km) / self.cell_deg)) + 1)
        lng_steps = max(1, int(math.ceil((radius_km / lng_deg_km) / self.cell_deg)) + 1)

        c_lat, c_lng = self._cell(lat, lng)
        results: list[tuple[RiderLocRecord, float]] = []

        # Fast path when cell count is smaller than search window
        total_cells = (2 * lat_steps + 1) * (2 * lng_steps + 1)
        if total_cells > len(self._cells) * 2:
            candidates = self._riders.values()
            for rec in candidates:
                if (current - rec.last_seen_at) > self.offline_seconds:
                    rec.online = False
                    continue
                rec.online = True
                dist = haversine_km(lat, lng, rec.lat, rec.lng)
                if dist <= radius_km:
                    results.append((rec, dist))
        else:
            for di in range(-lat_steps, lat_steps + 1):
                for dj in range(-lng_steps, lng_steps + 1):
                    bucket = self._cells.get((c_lat + di, c_lng + dj))
                    if not bucket:
                        continue
                    for rid in list(bucket):
                        rec = self._riders.get(rid)
                        if rec is None:
                            continue
                        if (current - rec.last_seen_at) > self.offline_seconds:
                            rec.online = False
                            continue
                        rec.online = True
                        dist = haversine_km(lat, lng, rec.lat, rec.lng)
                        if dist <= radius_km:
                            results.append((rec, dist))

        results.sort(key=lambda item: item[1])
        return results[:limit]

    async def reap_offline(self, now: Optional[float] = None) -> list[str]:
        """Mark riders silent beyond offline_seconds as offline and remove from active spatial cells."""
        current = now if now is not None else time.time()
        reaped: list[str] = []
        async with self._lock:
            for rid, rec in list(self._riders.items()):
                is_stale = (current - rec.last_seen_at) > self.offline_seconds
                bucket = self._cells.get(rec.cell)
                in_cell = bool(bucket and rid in bucket)
                if is_stale and (rec.online or in_cell):
                    rec.online = False
                    if bucket:
                        bucket.discard(rid)
                        if not bucket:
                            self._cells.pop(rec.cell, None)
                    self._dirty[rid] = rec
                    reaped.append(rid)
            self.total_reaped += len(reaped)
        if reaped and self.redis is not None:
            try:
                pipe = self.redis.pipeline(transaction=False)
                pipe.zrem("tomato:riders:geo", *reaped)
                pipe.zrem("tomato:riders:heartbeat", *reaped)
                await pipe.execute()
            except Exception:
                pass
        return reaped

    async def pop_dirty_batch(self) -> list[RiderLocRecord]:
        async with self._lock:
            if not self._dirty:
                return []
            batch = list(self._dirty.values())
            self._dirty.clear()
            self.total_flushes += 1
            return batch

    def snapshot_all(self, now: Optional[float] = None) -> list[dict[str, Any]]:
        current = now if now is not None else time.time()
        out = []
        for rec in self._riders.values():
            online = (current - rec.last_seen_at) <= self.offline_seconds
            rec.online = online
            out.append(
                {
                    "rider_id": rec.rider_id,
                    "lat": rec.lat,
                    "lng": rec.lng,
                    "heading": rec.heading,
                    "speed_kmh": rec.speed_kmh,
                    "last_seen_at": rec.last_seen_at,
                    "age_seconds": round(max(0.0, current - rec.last_seen_at), 2),
                    "online": online,
                }
            )
        return out

    def count_online_in_zone(self, lat: float, lng: float, radius_km: float = 2.0) -> int:
        return len(self.find_nearby(lat, lng, radius_km, limit=1000))

