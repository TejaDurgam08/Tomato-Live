"""Signed, idempotent payment webhook handler."""

from __future__ import annotations

import hashlib
import hmac
import json
import time
from typing import Any

from fastapi import APIRouter, Header, Request

from app.errors import APIError
from app.models import PaymentWebhookRequest

router = APIRouter(prefix="/api/payments", tags=["Payments"])


def _parse_signature_header(sig_header: str) -> tuple[int, str]:
    parts = {}
    for segment in sig_header.split(","):
        if "=" not in segment:
            continue
        k, v = segment.split("=", 1)
        parts[k.strip()] = v.strip()
    if "t" not in parts or "v1" not in parts:
        raise APIError(
            401,
            "INVALID_SIGNATURE",
            "X-Signature header must have format t=<unix seconds>,v1=<hex>",
        )
    try:
        timestamp = int(parts["t"])
    except ValueError as exc:
        raise APIError(
            401, "INVALID_SIGNATURE", "Invalid timestamp in X-Signature header"
        ) from exc
    return timestamp, parts["v1"]


@router.post("/webhook")
async def handle_payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
) -> dict[str, Any]:
    """Verify HMAC-SHA256 signature, reject replays/forgeries, and mark order PAID idempotently."""
    settings = request.app.state.settings
    db = request.app.state.db
    broker = request.app.state.broker

    if not x_signature:
        raise APIError(401, "MISSING_SIGNATURE", "Missing X-Signature header")

    raw_body_bytes = await request.body()
    raw_body = raw_body_bytes.decode("utf-8")

    timestamp, provided_sig = _parse_signature_header(x_signature)
    now = time.time()
    if abs(now - timestamp) > settings.webhook_tolerance_seconds:
        raise APIError(
            401,
            "WEBHOOK_TIMESTAMP_EXPIRED",
            "Webhook timestamp is outside the allowed replay tolerance window",
        )

    signed_payload = f"{timestamp}.{raw_body}".encode("utf-8")
    expected_sig = hmac.new(
        settings.payment_webhook_secret.encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(provided_sig.lower(), expected_sig.lower()):
        raise APIError(401, "INVALID_SIGNATURE", "Webhook HMAC signature mismatch")

    try:
        payload_dict = json.loads(raw_body)
        event = PaymentWebhookRequest.model_validate(payload_dict)
    except Exception as exc:
        raise APIError(422, "INVALID_WEBHOOK_PAYLOAD", str(exc)) from exc

    order_id = event.data.order_id
    duplicate = False

    with db.transaction() as conn:
        existing_event = conn.execute(
            "SELECT event_id, order_id FROM payment_events WHERE event_id = ?",
            (event.id,),
        ).fetchone()
        if existing_event is not None:
            duplicate = True
        else:
            order = conn.execute(
                "SELECT id, status, payment_status FROM orders WHERE id = ?",
                (order_id,),
            ).fetchone()
            if order is None:
                raise APIError(
                    404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found for webhook"
                )

            conn.execute(
                """
                INSERT INTO payment_events (event_id, order_id, event_type, amount, processed_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (event.id, order_id, event.type, event.data.amount, now),
            )
            if event.type == "payment.succeeded":
                conn.execute(
                    """
                    UPDATE orders SET payment_status = 'PAID', updated_at = ?
                    WHERE id = ?
                    """,
                    (now, order_id),
                )
                db.record_order_event(
                    conn,
                    order_id,
                    "PAYMENT_SUCCEEDED",
                    {"event_id": event.id, "amount": event.data.amount},
                    now=now,
                )
            elif event.type == "payment.failed":
                conn.execute(
                    """
                    UPDATE orders SET payment_status = 'FAILED', updated_at = ?
                    WHERE id = ? AND payment_status != 'PAID'
                    """,
                    (now, order_id),
                )
                db.record_order_event(
                    conn,
                    order_id,
                    "PAYMENT_FAILED",
                    {"event_id": event.id, "amount": event.data.amount},
                    now=now,
                )

    if duplicate:
        raise APIError(
            409,
            "DUPLICATE_WEBHOOK_EVENT",
            f"Webhook event '{event.id}' has already been processed",
            details={"event_id": event.id, "order_id": order_id},
        )

    if event.type == "payment.succeeded":
        await broker.publish(
            order_id,
            "payment_succeeded",
            {"payment_status": "PAID", "amount": event.data.amount},
        )

    return {
        "received": True,
        "event_id": event.id,
        "order_id": order_id,
        "type": event.type,
        "payment_status": "PAID" if event.type == "payment.succeeded" else "FAILED",
    }
