"""Evaluation test hook: POST /api/eval/actors (enabled via ENABLE_EVAL_HOOKS env flag)."""

from __future__ import annotations

import random
import time
import uuid

from fastapi import APIRouter, Request

from app.auth import create_access_token
from app.errors import APIError
from app.models import EvalActorsRequest

router = APIRouter(prefix="/api/eval", tags=["Evaluation Hooks"])


def _jitter_coords(lat: float, lng: float, max_deg: float = 0.008) -> tuple[float, float]:
    return (
        round(lat + random.uniform(-max_deg, max_deg), 6),
        round(lng + random.uniform(-max_deg, max_deg), 6),
    )


@router.post("/actors")
async def create_eval_actors(body: EvalActorsRequest, request: Request) -> dict:
    """Provision riders, restaurants, and customers with valid JWT tokens near a coordinate."""
    settings = request.app.state.settings
    if not settings.enable_eval_hooks:
        raise APIError(
            403,
            "EVAL_HOOKS_DISABLED",
            "Eval hooks are disabled. Set ENABLE_EVAL_HOOKS=true to enable.",
        )

    db = request.app.state.db
    location_store = request.app.state.location_store
    now = time.time()

    riders_out = []
    restaurants_out = []
    customers_out = []

    with db.transaction() as conn:
        for idx in range(body.riders):
            rid = f"rider_{uuid.uuid4().hex[:10]}"
            rlat, rlng = _jitter_coords(body.near.lat, body.near.lng, max_deg=0.006)
            conn.execute(
                """
                INSERT INTO actors (id, role, name, lat, lng, capacity, active_orders, created_at)
                VALUES (?, 'rider', ?, ?, ?, ?, 0, ?)
                """,
                (rid, f"Eval Rider {idx + 1}", rlat, rlng, body.rider_capacity, now),
            )
            location_store.update_location(rid, rlat, rlng, speed_kmh=24.0, now=now)
            token = create_access_token(
                rid, "rider", settings.jwt_secret, settings.jwt_ttl_seconds
            )
            riders_out.append(
                {"id": rid, "token": token, "capacity": body.rider_capacity}
            )

        for idx in range(body.restaurants):
            rest_id = f"rest_{uuid.uuid4().hex[:10]}"
            rlat, rlng = _jitter_coords(body.near.lat, body.near.lng, max_deg=0.004)
            conn.execute(
                """
                INSERT INTO actors (id, role, name, lat, lng, capacity, active_orders, created_at)
                VALUES (?, 'restaurant', ?, ?, ?, 0, 0, ?)
                """,
                (rest_id, f"Eval Restaurant {idx + 1}", rlat, rlng, now),
            )
            token = create_access_token(
                rest_id, "restaurant", settings.jwt_secret, settings.jwt_ttl_seconds
            )
            restaurants_out.append({"id": rest_id, "token": token})

        for idx in range(body.customers):
            cid = f"cust_{uuid.uuid4().hex[:10]}"
            clat, clng = _jitter_coords(body.near.lat, body.near.lng, max_deg=0.01)
            conn.execute(
                """
                INSERT INTO actors (id, role, name, lat, lng, capacity, active_orders, created_at)
                VALUES (?, 'customer', ?, ?, ?, 0, 0, ?)
                """,
                (cid, f"Eval Customer {idx + 1}", clat, clng, now),
            )
            token = create_access_token(
                cid, "customer", settings.jwt_secret, settings.jwt_ttl_seconds
            )
            customers_out.append({"id": cid, "token": token})

    return {
        "riders": riders_out,
        "restaurants": restaurants_out,
        "customers": customers_out,
    }
