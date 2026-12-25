"""Rider location ingestion and dispatch offer endpoints."""

from __future__ import annotations

import time
from typing import Any

from fastapi import APIRouter, Depends, Request

from app.auth import Actor, require_roles
from app.errors import APIError
from app.models import LocationPingRequest
from app.realtime import compute_order_eta_and_location

router = APIRouter(prefix="/api/riders", tags=["Riders & Dispatch"])


def _ensure_rider_self_or_admin(rider_id: str, actor: Actor) -> None:
    if actor.role != "admin" and actor.id != rider_id:
        raise APIError(
            403, "FORBIDDEN", "Riders may only access or update their own resource"
        )


@router.post("/{rider_id}/location")
async def update_rider_location(
    rider_id: str,
    body: LocationPingRequest,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
) -> dict[str, Any]:
    """Ingest high-frequency rider GPS pings (every ~5s) and fan out live ETAs."""
    _ensure_rider_self_or_admin(rider_id, actor)
    db = request.app.state.db
    location_store = request.app.state.location_store
    broker = request.app.state.broker
    settings = request.app.state.settings

    rider = db.fetchone(
        "SELECT id FROM actors WHERE id = ? AND role = 'rider'", (rider_id,)
    )
    if rider is None:
        raise APIError(404, "RIDER_NOT_FOUND", f"Rider '{rider_id}' not found")

    now = time.time()
    loc = location_store.update_location(
        rider_id=rider_id,
        lat=body.lat,
        lng=body.lng,
        speed_kmh=body.speed_kmh,
        heading=body.heading,
        now=now,
    )

    # Fan out updated coordinates & recalculated ETA to all active orders for this rider.
    active_orders = db.fetchall(
        """
        SELECT * FROM orders
        WHERE assigned_rider_id = ? AND status IN ('READY', 'PICKED_UP')
        """,
        (rider_id,),
    )
    for order in active_orders:
        eta_seconds, rider_coords = compute_order_eta_and_location(
            order,
            location_store,
            default_speed_kmh=settings.default_rider_speed_kmh,
        )
        await broker.publish(
            order["id"],
            "location_update",
            {
                "status": order["status"],
                "assigned_rider_id": rider_id,
                "rider_location": rider_coords,
                "eta_seconds": eta_seconds,
            },
        )

    return {
        "rider_id": rider_id,
        "lat": loc.lat,
        "lng": loc.lng,
        "online": True,
        "updated_at": loc.updated_at,
        "active_orders_notified": len(active_orders),
    }


@router.get("/{rider_id}/offers")
async def list_rider_offers(
    rider_id: str,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
) -> dict[str, Any]:
    """Return currently pending, unexpired dispatch offers for a rider."""
    _ensure_rider_self_or_admin(rider_id, actor)
    db = request.app.state.db
    now = time.time()

    rows = db.fetchall(
        """
        SELECT offer_id, order_id, distance_km, batched, created_at, expires_at
        FROM dispatch_offers
        WHERE rider_id = ? AND status = 'PENDING' AND expires_at > ?
        ORDER BY created_at ASC
        """,
        (rider_id, now),
    )
    return {
        "offers": [
            {
                "offer_id": r["offer_id"],
                "order_id": r["order_id"],
                "distance_km": r["distance_km"],
                "batched": bool(r["batched"]),
                "expires_at": r["expires_at"],
            }
            for r in rows
        ]
    }


@router.post("/{rider_id}/offers/{offer_id}/accept")
async def accept_rider_offer(
    rider_id: str,
    offer_id: str,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
) -> dict[str, Any]:
    """Atomically accept a dispatch offer within its 30-second window."""
    _ensure_rider_self_or_admin(rider_id, actor)
    dispatch = request.app.state.dispatch
    return await dispatch.accept_offer(rider_id=rider_id, offer_id=offer_id)


@router.post("/{rider_id}/offers/{offer_id}/reject")
async def reject_rider_offer(
    rider_id: str,
    offer_id: str,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
) -> dict[str, Any]:
    """Explicitly decline a dispatch offer so the order immediately re-enters the queue."""
    _ensure_rider_self_or_admin(rider_id, actor)
    dispatch = request.app.state.dispatch
    return await dispatch.reject_offer(rider_id=rider_id, offer_id=offer_id)
