"""Real-time pub/sub broker for SSE and WebSocket live order tracking."""

from __future__ import annotations

import asyncio
import json
import time
from collections import defaultdict
from typing import Any

from app.geo import LocationStore, estimate_eta_seconds, haversine_km


class RealtimeBroker:
    """In-process fan-out broker delivering live order events to SSE & WebSocket clients."""

    def __init__(self) -> None:
        self._subscribers: dict[str, set[asyncio.Queue[dict[str, Any]]]] = defaultdict(set)

    def subscribe(self, order_id: str) -> asyncio.Queue[dict[str, Any]]:
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=100)
        self._subscribers[order_id].add(queue)
        return queue

    def unsubscribe(self, order_id: str, queue: asyncio.Queue[dict[str, Any]]) -> None:
        subs = self._subscribers.get(order_id)
        if not subs:
            return
        subs.discard(queue)
        if not subs:
            self._subscribers.pop(order_id, None)

    async def publish(self, order_id: str, event_type: str, data: dict[str, Any]) -> None:
        subs = list(self._subscribers.get(order_id, ()))
        if not subs:
            return
        message = {
            "event": event_type,
            "order_id": order_id,
            "timestamp": time.time(),
            "data": data,
        }
        for queue in subs:
            if queue.full():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                queue.put_nowait(message)
            except asyncio.QueueFull:
                pass

    @staticmethod
    def format_sse(message: dict[str, Any]) -> str:
        event_name = message.get("event", "message")
        payload = json.dumps(message)
        return f"event: {event_name}\ndata: {payload}\n\n"


def compute_order_eta_and_location(
    order: dict[str, Any],
    location_store: LocationStore,
    default_speed_kmh: float = 24.0,
) -> tuple[int | None, dict[str, float] | None]:
    """Compute live ETA (in seconds) and latest rider coordinates for an order."""
    status = order["status"]
    if status in {"DELIVERED", "CANCELLED"}:
        return 0 if status == "DELIVERED" else None, None

    pickup_lat, pickup_lng = order["pickup_lat"], order["pickup_lng"]
    dropoff_lat, dropoff_lng = order["dropoff_lat"], order["dropoff_lng"]
    rider_id = order.get("assigned_rider_id")

    if rider_id:
        loc = location_store.get_location(rider_id, include_offline=True)
        if loc is not None:
            rider_coords = {"lat": loc.lat, "lng": loc.lng}
            if status == "PICKED_UP":
                dist = haversine_km(loc.lat, loc.lng, dropoff_lat, dropoff_lng)
                eta = estimate_eta_seconds(
                    dist, loc.speed_kmh, default_speed_kmh, handling_buffer_seconds=30
                )
            else:
                # Rider heading to restaurant + restaurant to customer
                to_pickup = haversine_km(loc.lat, loc.lng, pickup_lat, pickup_lng)
                to_dropoff = haversine_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)
                eta = estimate_eta_seconds(
                    to_pickup + to_dropoff,
                    loc.speed_kmh,
                    default_speed_kmh,
                    handling_buffer_seconds=120,
                )
            return eta, rider_coords

    # No rider assigned yet: estimate from restaurant -> customer + prep/dispatch buffer.
    leg_km = haversine_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)
    prep_buffer = 600 if status == "PLACED" else (420 if status == "ACCEPTED" else 240)
    eta = estimate_eta_seconds(
        leg_km, None, default_speed_kmh, handling_buffer_seconds=prep_buffer
    )
    return eta, None
