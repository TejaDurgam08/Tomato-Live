"""Grounded AI support and ops diagnostics routes."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Request

from app.auth import Actor, get_current_actor, require_roles
from app.errors import APIError
from app.models import SupportAskRequest

router = APIRouter(tags=["AI Support & Ops"])


@router.post("/api/support/ask")
async def ask_support(
    body: SupportAskRequest,
    request: Request,
    actor: Actor = Depends(get_current_actor),
) -> dict[str, Any]:
    """Answer customer questions strictly from live order data via tool calls + classify delays for ops."""
    db = request.app.state.db
    support = request.app.state.support

    order = db.fetchone(
        "SELECT id, customer_id, restaurant_id, assigned_rider_id FROM orders WHERE id = ?",
        (body.order_id,),
    )
    if order is not None and actor.role != "admin":
        if actor.role == "customer" and order["customer_id"] != actor.id:
            raise APIError(403, "FORBIDDEN", "You can only ask support about your own orders")
        if actor.role == "restaurant" and order["restaurant_id"] != actor.id:
            raise APIError(403, "FORBIDDEN", "Order does not belong to this restaurant")
        if actor.role == "rider" and order["assigned_rider_id"] != actor.id:
            raise APIError(403, "FORBIDDEN", "Order is not assigned to this rider")

    return await support.answer_question(order_id=body.order_id, question=body.question)


@router.get("/api/ops/delays")
async def list_ops_delays(
    request: Request,
    _: Actor = Depends(require_roles("admin")),
) -> dict[str, Any]:
    """Classify all active orders by operational delay reason."""
    db = request.app.state.db
    support = request.app.state.support
    active = db.fetchall(
        "SELECT id FROM orders WHERE status NOT IN ('DELIVERED', 'CANCELLED') ORDER BY placed_at ASC"
    )
    results = []
    for row in active:
        oid = row["id"]
        details = support.tool_get_order_details(oid)
        rider_info = support.tool_get_rider_location_and_eta(oid)
        offers_info = support.tool_get_dispatch_offers(oid)
        classification = support.classify_delay(details, rider_info, offers_info)
        results.append(
            {
                "order_id": oid,
                "status": details["status"],
                "delay_classification": classification,
                "eta_seconds": rider_info.get("eta_seconds"),
            }
        )
    return {"active_orders": len(results), "classifications": results}


@router.get("/api/ops/surge")
async def get_ops_surge(
    request: Request,
    _: Actor = Depends(get_current_actor),
) -> dict[str, Any]:
    """Bonus: Live demand/supply surge multiplier snapshot per geo-zone."""
    return request.app.state.dispatch.get_surge_snapshot()
