"""Order creation, state machine transitions, retrieval, and realtime tracking (SSE & WebSocket)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
import uuid
from typing import Any

from fastapi import APIRouter, Depends, Header, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, StreamingResponse

from app.auth import Actor, decode_access_token, get_current_actor, require_roles
from app.errors import APIError
from app.models import CreateOrderRequest, UpdateOrderStatusRequest
from app.realtime import RealtimeBroker, compute_order_eta_and_location

router = APIRouter(tags=["Orders & Tracking"])

LEGAL_TRANSITIONS: dict[str, set[str]] = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}


def serialize_order(
    row: dict[str, Any],
    location_store,
    default_speed_kmh: float = 24.0,
) -> dict[str, Any]:
    eta_seconds, rider_loc = compute_order_eta_and_location(
        row, location_store, default_speed_kmh=default_speed_kmh
    )
    return {
        "id": row["id"],
        "status": row["status"],
        "total": row["total"],
        "customer_id": row["customer_id"],
        "restaurant_id": row["restaurant_id"],
        "assigned_rider_id": row["assigned_rider_id"],
        "payment_status": row["payment_status"],
        "items": json.loads(row["items_json"]),
        "pickup": {"lat": row["pickup_lat"], "lng": row["pickup_lng"]},
        "dropoff": {"lat": row["dropoff_lat"], "lng": row["dropoff_lng"]},
        "surge_multiplier": row["surge_multiplier"],
        "batch_id": row["batch_id"],
        "eta_seconds": eta_seconds,
        "rider_location": rider_loc,
        "cancellation_reason": row["cancellation_reason"],
        "created_at": row["placed_at"],
        "updated_at": row["updated_at"],
    }


def _check_order_access(order: dict[str, Any], actor: Actor) -> None:
    if actor.role == "admin":
        return
    if actor.role == "customer" and order["customer_id"] == actor.id:
        return
    if actor.role == "restaurant" and order["restaurant_id"] == actor.id:
        return
    if actor.role == "rider" and order["assigned_rider_id"] == actor.id:
        return
    raise APIError(403, "FORBIDDEN", "You do not have access to this order")


@router.post("/api/orders", status_code=201)
async def create_order(
    body: CreateOrderRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    actor: Actor = Depends(require_roles("customer", "admin")),
) -> JSONResponse:
    """Create a new order idempotently using the Idempotency-Key header."""
    db = request.app.state.db
    location_store = request.app.state.location_store
    dispatch = request.app.state.dispatch
    settings = request.app.state.settings

    canonical_payload = json.dumps(body.model_dump(mode="json"), sort_keys=True)
    request_hash = hashlib.sha256(canonical_payload.encode("utf-8")).hexdigest()

    if idempotency_key:
        existing = db.fetchone(
            """
            SELECT request_hash, response_json, status_code
            FROM idempotency_keys
            WHERE idempotency_key = ? AND actor_id = ?
            """,
            (idempotency_key, actor.id),
        )
        if existing is not None:
            if existing["request_hash"] != request_hash:
                raise APIError(
                    409,
                    "IDEMPOTENCY_CONFLICT",
                    "Idempotency-Key was already used with a different request payload",
                )
            return JSONResponse(
                status_code=existing["status_code"],
                content=json.loads(existing["response_json"]),
            )

    restaurant = db.fetchone(
        "SELECT id, lat, lng FROM actors WHERE id = ? AND role = 'restaurant'",
        (body.restaurant_id,),
    )
    if restaurant is None:
        raise APIError(
            404, "RESTAURANT_NOT_FOUND", f"Restaurant '{body.restaurant_id}' not found"
        )

    pickup_lat = body.pickup.lat if body.pickup else (restaurant["lat"] or 12.9716)
    pickup_lng = body.pickup.lng if body.pickup else (restaurant["lng"] or 77.5946)

    customer_row = db.fetchone("SELECT lat, lng FROM actors WHERE id = ?", (actor.id,))
    dropoff = body.dropoff or body.delivery_location
    if dropoff is not None:
        dropoff_lat, dropoff_lng = dropoff.lat, dropoff.lng
    elif customer_row and customer_row["lat"] is not None and customer_row["lng"] is not None:
        dropoff_lat, dropoff_lng = customer_row["lat"], customer_row["lng"]
    else:
        dropoff_lat, dropoff_lng = pickup_lat + 0.01, pickup_lng + 0.01

    items_list = [item.model_dump() for item in body.items]
    computed_total = round(sum(i["price"] * i["quantity"] for i in items_list), 2)
    total = round(body.total, 2) if body.total is not None else computed_total

    surge = dispatch.compute_zone_surge(pickup_lat, pickup_lng)
    now = time.time()
    order_id = f"ord_{uuid.uuid4().hex[:12]}"

    with db.transaction() as conn:
        if idempotency_key:
            # Re-check inside write transaction to defeat concurrent duplicate POSTs.
            existing = conn.execute(
                """
                SELECT request_hash, response_json, status_code
                FROM idempotency_keys
                WHERE idempotency_key = ? AND actor_id = ?
                """,
                (idempotency_key, actor.id),
            ).fetchone()
            if existing is not None:
                if existing["request_hash"] != request_hash:
                    raise APIError(
                        409,
                        "IDEMPOTENCY_CONFLICT",
                        "Idempotency-Key was already used with a different request payload",
                    )
                return JSONResponse(
                    status_code=existing["status_code"],
                    content=json.loads(existing["response_json"]),
                )

        conn.execute(
            """
            INSERT INTO orders (
                id, customer_id, restaurant_id, assigned_rider_id, status, payment_status,
                items_json, total, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng,
                surge_multiplier, placed_at, updated_at
            )
            VALUES (?, ?, ?, NULL, 'PLACED', 'PENDING', ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                order_id,
                actor.id,
                body.restaurant_id,
                json.dumps(items_list),
                total,
                pickup_lat,
                pickup_lng,
                dropoff_lat,
                dropoff_lng,
                surge,
                now,
                now,
            ),
        )
        db.record_order_event(
            conn,
            order_id,
            "ORDER_PLACED",
            {"total": total, "surge_multiplier": surge},
            now=now,
        )
        row = dict(conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone())
        serialized = serialize_order(row, location_store, settings.default_rider_speed_kmh)

        if idempotency_key:
            conn.execute(
                """
                INSERT INTO idempotency_keys
                    (idempotency_key, actor_id, request_hash, order_id, response_json, status_code, created_at)
                VALUES (?, ?, ?, ?, ?, 201, ?)
                """,
                (
                    idempotency_key,
                    actor.id,
                    request_hash,
                    order_id,
                    json.dumps(serialized),
                    now,
                ),
            )

    return JSONResponse(status_code=201, content=serialized)


@router.get("/api/orders/{order_id}")
async def get_order(
    order_id: str,
    request: Request,
    actor: Actor = Depends(get_current_actor),
) -> dict[str, Any]:
    db = request.app.state.db
    location_store = request.app.state.location_store
    settings = request.app.state.settings

    order = db.fetchone("SELECT * FROM orders WHERE id = ?", (order_id,))
    if order is None:
        raise APIError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")
    _check_order_access(order, actor)
    return serialize_order(order, location_store, settings.default_rider_speed_kmh)


@router.post("/api/orders/{order_id}/status")
async def update_order_status(
    order_id: str,
    body: UpdateOrderStatusRequest,
    request: Request,
    actor: Actor = Depends(get_current_actor),
) -> dict[str, Any]:
    """Transition an order along its state machine: PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED."""
    db = request.app.state.db
    location_store = request.app.state.location_store
    broker = request.app.state.broker
    dispatch = request.app.state.dispatch
    settings = request.app.state.settings

    target = body.status
    now = time.time()
    enqueue_for_dispatch = False
    surge_for_dispatch = 1.0

    with db.transaction() as conn:
        order = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
        if order is None:
            raise APIError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")
        order_dict = dict(order)
        current = order_dict["status"]

        # Validate state transition legality.
        if target not in LEGAL_TRANSITIONS[current]:
            raise APIError(
                409,
                "INVALID_STATE_TRANSITION",
                f"Illegal transition from '{current}' to '{target}'",
                details={"current_status": current, "requested_status": target},
            )

        # Role & business rule enforcement per transition.
        if target == "ACCEPTED":
            if actor.role not in {"restaurant", "admin"} or (
                actor.role == "restaurant" and order_dict["restaurant_id"] != actor.id
            ):
                raise APIError(
                    403, "FORBIDDEN", "Only the owning restaurant or admin can accept orders"
                )
            if order_dict["payment_status"] != "PAID":
                raise APIError(
                    409,
                    "PAYMENT_REQUIRED",
                    "Order cannot be accepted until payment succeeds",
                    details={"payment_status": order_dict["payment_status"]},
                )
            conn.execute(
                "UPDATE orders SET status = 'ACCEPTED', accepted_at = ?, updated_at = ? WHERE id = ?",
                (now, now, order_id),
            )

        elif target == "READY":
            if actor.role not in {"restaurant", "admin"} or (
                actor.role == "restaurant" and order_dict["restaurant_id"] != actor.id
            ):
                raise APIError(
                    403, "FORBIDDEN", "Only the owning restaurant or admin can mark orders READY"
                )
            conn.execute(
                "UPDATE orders SET status = 'READY', ready_at = ?, updated_at = ? WHERE id = ?",
                (now, now, order_id),
            )
            enqueue_for_dispatch = True
            surge_for_dispatch = float(order_dict["surge_multiplier"] or 1.0)

        elif target == "PICKED_UP":
            if actor.role not in {"rider", "admin"}:
                raise APIError(
                    403, "FORBIDDEN", "Only the assigned rider or admin can mark PICKED_UP"
                )
            if not order_dict["assigned_rider_id"]:
                raise APIError(
                    409,
                    "NO_RIDER_ASSIGNED",
                    "Order must have an assigned rider before PICKED_UP",
                )
            if actor.role == "rider" and order_dict["assigned_rider_id"] != actor.id:
                raise APIError(
                    403, "FORBIDDEN", "Only the assigned rider can pick up this order"
                )
            conn.execute(
                "UPDATE orders SET status = 'PICKED_UP', picked_up_at = ?, updated_at = ? WHERE id = ?",
                (now, now, order_id),
            )

        elif target == "DELIVERED":
            if actor.role not in {"rider", "admin"}:
                raise APIError(
                    403, "FORBIDDEN", "Only the assigned rider or admin can mark DELIVERED"
                )
            if actor.role == "rider" and order_dict["assigned_rider_id"] != actor.id:
                raise APIError(
                    403, "FORBIDDEN", "Only the assigned rider can deliver this order"
                )
            conn.execute(
                "UPDATE orders SET status = 'DELIVERED', delivered_at = ?, updated_at = ? WHERE id = ?",
                (now, now, order_id),
            )
            if order_dict["assigned_rider_id"]:
                conn.execute(
                    """
                    UPDATE actors
                    SET active_orders = MAX(0, active_orders - 1)
                    WHERE id = ?
                    """,
                    (order_dict["assigned_rider_id"],),
                )

        elif target == "CANCELLED":
            if actor.role == "customer":
                if order_dict["customer_id"] != actor.id:
                    raise APIError(403, "FORBIDDEN", "Cannot cancel another customer's order")
                if current not in {"PLACED", "ACCEPTED"}:
                    raise APIError(
                        409,
                        "CANCELLATION_NOT_ALLOWED",
                        f"Customers cannot cancel an order once it is '{current}'",
                    )
            elif actor.role == "restaurant":
                if order_dict["restaurant_id"] != actor.id:
                    raise APIError(403, "FORBIDDEN", "Cannot cancel another restaurant's order")
            elif actor.role != "admin":
                raise APIError(403, "FORBIDDEN", "Riders cannot cancel orders directly")

            conn.execute(
                """
                UPDATE orders
                SET status = 'CANCELLED', cancelled_at = ?, cancellation_reason = ?, updated_at = ?
                WHERE id = ?
                """,
                (now, body.reason, now, order_id),
            )
            conn.execute(
                """
                UPDATE dispatch_offers
                SET status = 'SUPERSEDED', resolved_at = ?
                WHERE order_id = ? AND status = 'PENDING'
                """,
                (now, order_id),
            )
            if order_dict["assigned_rider_id"]:
                conn.execute(
                    """
                    UPDATE actors
                    SET active_orders = MAX(0, active_orders - 1)
                    WHERE id = ?
                    """,
                    (order_dict["assigned_rider_id"],),
                )

        db.record_order_event(
            conn,
            order_id,
            f"STATUS_{target}",
            {"from": current, "to": target, "by": actor.id, "reason": body.reason},
            now=now,
        )
        updated_row = dict(
            conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
        )

    serialized = serialize_order(
        updated_row, location_store, settings.default_rider_speed_kmh
    )
    await broker.publish(
        order_id,
        "status_update",
        {
            "status": serialized["status"],
            "assigned_rider_id": serialized["assigned_rider_id"],
            "rider_location": serialized["rider_location"],
            "eta_seconds": serialized["eta_seconds"],
        },
    )

    # Async dispatch: NEVER run matching inside the HTTP handler; push to queue only.
    if enqueue_for_dispatch:
        await dispatch.enqueue_order(order_id, surge_multiplier=surge_for_dispatch)

    return serialized


@router.get("/api/orders/{order_id}/track")
async def track_order_sse(
    order_id: str,
    request: Request,
    actor: Actor = Depends(get_current_actor),
) -> StreamingResponse:
    """Server-Sent Events (SSE) stream for live order status, rider coordinates, and ETA."""
    db = request.app.state.db
    location_store = request.app.state.location_store
    broker: RealtimeBroker = request.app.state.broker
    settings = request.app.state.settings

    order = db.fetchone("SELECT * FROM orders WHERE id = ?", (order_id,))
    if order is None:
        raise APIError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")
    _check_order_access(order, actor)

    queue = broker.subscribe(order_id)
    initial = serialize_order(order, location_store, settings.default_rider_speed_kmh)

    async def event_stream():
        try:
            yield broker.format_sse(
                {
                    "event": "snapshot",
                    "order_id": order_id,
                    "timestamp": time.time(),
                    "data": {
                        "status": initial["status"],
                        "assigned_rider_id": initial["assigned_rider_id"],
                        "rider_location": initial["rider_location"],
                        "eta_seconds": initial["eta_seconds"],
                    },
                }
            )
            while True:
                if await request.is_disconnected():
                    break
                try:
                    msg = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield broker.format_sse(msg)
                except asyncio.TimeoutError:
                    yield broker.format_sse(
                        {
                            "event": "heartbeat",
                            "order_id": order_id,
                            "timestamp": time.time(),
                            "data": {},
                        }
                    )
        finally:
            broker.unsubscribe(order_id, queue)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.websocket("/ws/orders/{order_id}/track")
async def track_order_ws(
    websocket: WebSocket,
    order_id: str,
    token: str | None = Query(default=None),
) -> None:
    """WebSocket channel for live order status, rider coordinates, and ETA."""
    settings = websocket.app.state.settings
    db = websocket.app.state.db
    location_store = websocket.app.state.location_store
    broker: RealtimeBroker = websocket.app.state.broker

    auth_header = websocket.headers.get("authorization")
    raw_token = None
    if auth_header and auth_header.lower().startswith("bearer "):
        raw_token = auth_header.split(" ", 1)[1].strip()
    elif token:
        raw_token = token.strip()

    if not raw_token:
        await websocket.close(code=4401)
        return

    try:
        claims = decode_access_token(raw_token, settings.jwt_secret)
        actor = Actor(id=str(claims["sub"]), role=str(claims["role"]))
        order = db.fetchone("SELECT * FROM orders WHERE id = ?", (order_id,))
        if order is None:
            await websocket.close(code=4404)
            return
        _check_order_access(order, actor)
    except APIError:
        await websocket.close(code=4403)
        return

    await websocket.accept()
    queue = broker.subscribe(order_id)
    initial = serialize_order(order, location_store, settings.default_rider_speed_kmh)

    try:
        await websocket.send_json(
            {
                "event": "snapshot",
                "order_id": order_id,
                "timestamp": time.time(),
                "data": {
                    "status": initial["status"],
                    "assigned_rider_id": initial["assigned_rider_id"],
                    "rider_location": initial["rider_location"],
                    "eta_seconds": initial["eta_seconds"],
                },
            }
        )
        while True:
            try:
                msg = await asyncio.wait_for(queue.get(), timeout=15.0)
                await websocket.send_json(msg)
            except asyncio.TimeoutError:
                await websocket.send_json(
                    {
                        "event": "heartbeat",
                        "order_id": order_id,
                        "timestamp": time.time(),
                        "data": {},
                    }
                )
    except WebSocketDisconnect:
        pass
    finally:
        broker.unsubscribe(order_id, queue)
