"""High-frequency rider location store with Redis GEO + in-memory spatial fallback."""

from __future__ import annotations

import math
import threading
import time
from dataclasses import dataclass
from typing import Any

EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance in kilometers between two WGS84 coordinates."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)
    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    )
    return 2.0 * EARTH_RADIUS_KM * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))


def geo_zone_key(lat: float, lng: float, cell_deg: float = 0.02) -> str:
    """Bucket coordinates into ~2.2km grid cells for spatial indexing and surge."""
    return f"{int(math.floor(lat / cell_deg))}:{int(math.floor(lng / cell_deg))}"


def estimate_eta_seconds(
    distance_km: float,
    speed_kmh: float | None,
    default_speed_kmh: float = 24.0,
    handling_buffer_seconds: int = 60,
) -> int:
    effective_speed = speed_kmh if (speed_kmh and speed_kmh >= 5.0) else default_speed_kmh
    travel_seconds = (max(0.0, distance_km) / effective_speed) * 3600.0
    return max(30, int(round(travel_seconds + handling_buffer_seconds)))


@dataclass
class RiderLocation:
    rider_id: str
    lat: float
    lng: float
    speed_kmh: float | None
    heading: float | None
    updated_at: float


class LocationStore:
    """Stores high-frequency rider pings in Redis GEO when configured, else in-memory grid.

    Riders silent for longer than `offline_seconds` (default 60s) are automatically
    treated as offline and excluded from nearest-rider dispatch queries.
    """

    GEO_KEY = "tomato:riders:geo"
    SEEN_KEY = "tomato:riders:last_seen"

    def __init__(
        self,
        offline_seconds: float = 60.0,
        redis_url: str | None = None,
    ) -> None:
        self.offline_seconds = offline_seconds
        self._lock = threading.RLock()
        self._locations: dict[str, RiderLocation] = {}
        self._grid: dict[str, set[str]] = {}
        self._rider_cell: dict[str, str] = {}
        self._redis = None

        if redis_url:
            try:
                import redis  # type: ignore

                client = redis.from_url(redis_url, decode_responses=True)
                client.ping()
                self._redis = client
            except Exception:
                # Graceful fallback to in-memory spatial index if Redis is unreachable.
                self._redis = None

    @property
    def backend_name(self) -> str:
        return "redis_geo" if self._redis is not None else "in_memory_spatial_grid"

    def update_location(
        self,
        rider_id: str,
        lat: float,
        lng: float,
        speed_kmh: float | None = None,
        heading: float | None = None,
        now: float | None = None,
    ) -> RiderLocation:
        ts = now if now is not None else time.time()
        loc = RiderLocation(
            rider_id=rider_id,
            lat=lat,
            lng=lng,
            speed_kmh=speed_kmh,
            heading=heading,
            updated_at=ts,
        )
        cell = geo_zone_key(lat, lng)

        with self._lock:
            old_cell = self._rider_cell.get(rider_id)
            if old_cell and old_cell != cell:
                bucket = self._grid.get(old_cell)
                if bucket:
                    bucket.discard(rider_id)
                    if not bucket:
                        del self._grid[old_cell]
            self._grid.setdefault(cell, set()).add(rider_id)
            self._rider_cell[rider_id] = cell
            self._locations[rider_id] = loc

        if self._redis is not None:
            try:
                pipe = self._redis.pipeline(transaction=False)
                pipe.geoadd(self.GEO_KEY, (lng, lat, rider_id))
                pipe.zadd(self.SEEN_KEY, {rider_id: ts})
                pipe.execute()
            except Exception:
                pass

        return loc

    def get_location(
        self,
        rider_id: str,
        include_offline: bool = False,
        now: float | None = None,
    ) -> RiderLocation | None:
        ts = now if now is not None else time.time()
        with self._lock:
            loc = self._locations.get(rider_id)
            if loc is None:
                return None
            if not include_offline and (ts - loc.updated_at) > self.offline_seconds:
                return None
            return loc

    def is_online(self, rider_id: str, now: float | None = None) -> bool:
        return self.get_location(rider_id, include_offline=False, now=now) is not None

    def prune_offline(self, now: float | None = None) -> list[str]:
        """Evict riders who have been silent longer than offline_seconds."""
        ts = now if now is not None else time.time()
        cutoff = ts - self.offline_seconds
        evicted: list[str] = []

        with self._lock:
            stale_ids = [
                rid for rid, loc in self._locations.items() if loc.updated_at < cutoff
            ]
            for rid in stale_ids:
                del self._locations[rid]
                old_cell = self._rider_cell.pop(rid, None)
                if old_cell and old_cell in self._grid:
                    self._grid[old_cell].discard(rid)
                    if not self._grid[old_cell]:
                        del self._grid[old_cell]
                evicted.append(rid)

        if self._redis is not None and evicted:
            try:
                pipe = self._redis.pipeline(transaction=False)
                pipe.zrem(self.GEO_KEY, *evicted)
                pipe.zrem(self.SEEN_KEY, *evicted)
                pipe.execute()
            except Exception:
                pass

        return evicted

    def find_nearby_riders(
        self,
        lat: float,
        lng: float,
        radius_km: float,
        now: float | None = None,
    ) -> list[tuple[RiderLocation, float]]:
        """Return online riders within `radius_km`, sorted ascending by distance."""
        ts = now if now is not None else time.time()
        cutoff = ts - self.offline_seconds

        if self._redis is not None:
            try:
                raw = self._redis.geosearch(
                    self.GEO_KEY,
                    longitude=lng,
                    latitude=lat,
                    radius=radius_km,
                    unit="km",
                    withdist=True,
                    sort="ASC",
                )
                results: list[tuple[RiderLocation, float]] = []
                with self._lock:
                    for rider_id, dist_km in raw:
                        loc = self._locations.get(rider_id)
                        if loc is not None and loc.updated_at >= cutoff:
                            results.append((loc, float(dist_km)))
                if results:
                    return results
            except Exception:
                pass

        # In-memory spatial grid lookup: inspect only cells intersecting the bounding box.
        cell_deg = 0.02
        lat_delta = radius_km / 111.0
        cos_lat = max(0.1, math.cos(math.radians(lat)))
        lng_delta = radius_km / (111.32 * cos_lat)

        min_cx = int(math.floor((lat - lat_delta) / cell_deg))
        max_cx = int(math.floor((lat + lat_delta) / cell_deg))
        min_cy = int(math.floor((lng - lng_delta) / cell_deg))
        max_cy = int(math.floor((lng + lng_delta) / cell_deg))

        candidates: list[tuple[RiderLocation, float]] = []
        with self._lock:
            for cx in range(min_cx, max_cx + 1):
                for cy in range(min_cy, max_cy + 1):
                    rider_ids = self._grid.get(f"{cx}:{cy}")
                    if not rider_ids:
                        continue
                    for rid in rider_ids:
                        loc = self._locations.get(rid)
                        if loc is None or loc.updated_at < cutoff:
                            continue
                        dist = haversine_km(lat, lng, loc.lat, loc.lng)
                        if dist <= radius_km:
                            candidates.append((loc, dist))

        candidates.sort(key=lambda item: item[1])
        return candidates

    def count_online_riders(self, now: float | None = None) -> int:
        ts = now if now is not None else time.time()
        cutoff = ts - self.offline_seconds
        with self._lock:
            return sum(1 for loc in self._locations.values() if loc.updated_at >= cutoff)

    def zone_rider_counts(self, now: float | None = None) -> dict[str, int]:
        ts = now if now is not None else time.time()
        cutoff = ts - self.offline_seconds
        counts: dict[str, int] = {}
        with self._lock:
            for cell, rids in self._grid.items():
                online = sum(
                    1
                    for rid in rids
                    if rid in self._locations and self._locations[rid].updated_at >= cutoff
                )
                if online > 0:
                    counts[cell] = online
        return counts
