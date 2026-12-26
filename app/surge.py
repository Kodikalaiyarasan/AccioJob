"""Bonus: Dynamic surge pricing & supply/demand zone awareness for dispatch scoring."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from app.geo import zone_id_for


@dataclass
class ZoneSurgeInfo:
    zone_id: str
    multiplier: float
    open_orders: int
    available_riders: int
    ratio: float
    level: str  # NORMAL | ELEVATED | HIGH | CRITICAL


class SurgeEngine:
    """Computes city-cell surge multipliers from real-time demand/supply balance."""

    def __init__(self, enabled: bool = True) -> None:
        self.enabled = enabled

    def compute_multiplier(self, open_orders: int, available_riders: int) -> tuple[float, float, str]:
        if not self.enabled:
            return 1.0, 0.0, "NORMAL"
        supply = max(float(available_riders), 0.5)
        ratio = round(float(open_orders) / supply, 2)
        if ratio <= 1.0:
            return 1.0, ratio, "NORMAL"
        if ratio <= 2.0:
            return round(1.0 + 0.25 * (ratio - 1.0), 2), ratio, "ELEVATED"
        if ratio <= 3.5:
            return round(1.25 + 0.35 * (ratio - 2.0), 2), ratio, "HIGH"
        mult = min(2.5, round(1.78 + 0.25 * (ratio - 3.5), 2))
        return mult, ratio, "CRITICAL"

    def evaluate_zone(self, lat: float, lng: float, db: Any, location_store: Any) -> ZoneSurgeInfo:
        zid = zone_id_for(lat, lng)
        open_orders = db.count_unassigned_orders_in_zone(zid)
        available_riders = location_store.count_online_in_zone(lat, lng, radius_km=2.5)
        mult, ratio, level = self.compute_multiplier(open_orders, available_riders)
        return ZoneSurgeInfo(
            zone_id=zid,
            multiplier=mult,
            open_orders=open_orders,
            available_riders=available_riders,
            ratio=ratio,
            level=level,
        )

    def snapshot_zones(self, db: Any, location_store: Any) -> list[dict[str, Any]]:
        zone_counts = db.unassigned_orders_by_zone()
        results: list[dict[str, Any]] = []
        for row in zone_counts:
            zid = row["zone_id"]
            lat = row["avg_lat"]
            lng = row["avg_lng"]
            open_orders = row["cnt"]
            avail = location_store.count_online_in_zone(lat, lng, radius_km=2.5)
            mult, ratio, level = self.compute_multiplier(open_orders, avail)
            results.append(
                {
                    "zone_id": zid,
                    "center": {"lat": round(lat, 5), "lng": round(lng, 5)},
                    "open_orders": open_orders,
                    "available_riders": avail,
                    "demand_supply_ratio": ratio,
                    "surge_multiplier": mult,
                    "level": level,
                }
            )
        results.sort(key=lambda z: (-z["surge_multiplier"], -z["open_orders"]))
        return results

