"""Grounded AI support agent using real tool calls + ops delay classification."""

from __future__ import annotations

import json
import time
from typing import Any

import httpx

from app.config import Settings
from app.db import Database
from app.geo import LocationStore
from app.realtime import compute_order_eta_and_location


class SupportAgent:
    """Answers customer questions strictly from live order tool outputs (zero hallucination)."""

    def __init__(
        self,
        db: Database,
        location_store: LocationStore,
        settings: Settings,
    ) -> None:
        self.db = db
        self.location_store = location_store
        self.settings = settings

    # --- Real grounded tools ---
    def tool_get_order_details(self, order_id: str) -> dict[str, Any]:
        row = self.db.fetchone("SELECT * FROM orders WHERE id = ?", (order_id,))
        if not row:
            return {"found": False, "order_id": order_id}
        return {
            "found": True,
            "order_id": row["id"],
            "status": row["status"],
            "payment_status": row["payment_status"],
            "total": row["total"],
            "restaurant_id": row["restaurant_id"],
            "assigned_rider_id": row["assigned_rider_id"],
            "surge_multiplier": row["surge_multiplier"],
            "batch_id": row["batch_id"],
            "placed_at": row["placed_at"],
            "accepted_at": row["accepted_at"],
            "ready_at": row["ready_at"],
            "assigned_at": row["assigned_at"],
            "picked_up_at": row["picked_up_at"],
            "delivered_at": row["delivered_at"],
            "cancelled_at": row["cancelled_at"],
            "cancellation_reason": row["cancellation_reason"],
        }

    def tool_get_order_timeline(self, order_id: str) -> dict[str, Any]:
        events = self.db.fetchall(
            """
            SELECT event_type, payload_json, created_at
            FROM order_events
            WHERE order_id = ?
            ORDER BY id ASC
            """,
            (order_id,),
        )
        return {
            "order_id": order_id,
            "event_count": len(events),
            "events": [
                {
                    "event_type": e["event_type"],
                    "payload": json.loads(e["payload_json"]),
                    "created_at": e["created_at"],
                }
                for e in events
            ],
        }

    def tool_get_rider_location_and_eta(self, order_id: str) -> dict[str, Any]:
        order = self.db.fetchone("SELECT * FROM orders WHERE id = ?", (order_id,))
        if not order:
            return {"found": False}
        eta_seconds, rider_loc = compute_order_eta_and_location(
            order,
            self.location_store,
            default_speed_kmh=self.settings.default_rider_speed_kmh,
        )
        rider_id = order["assigned_rider_id"]
        rider_online = (
            self.location_store.is_online(rider_id) if rider_id is not None else False
        )
        last_seen_age: float | None = None
        if rider_id:
            loc = self.location_store.get_location(rider_id, include_offline=True)
            if loc:
                last_seen_age = round(time.time() - loc.updated_at, 1)
        return {
            "found": True,
            "assigned_rider_id": rider_id,
            "rider_online": rider_online,
            "rider_last_ping_seconds_ago": last_seen_age,
            "rider_location": rider_loc,
            "eta_seconds": eta_seconds,
        }

    def tool_get_dispatch_offers(self, order_id: str) -> dict[str, Any]:
        offers = self.db.fetchall(
            """
            SELECT offer_id, rider_id, status, distance_km, batched, created_at, expires_at, resolved_at
            FROM dispatch_offers
            WHERE order_id = ?
            ORDER BY created_at ASC
            """,
            (order_id,),
        )
        return {
            "order_id": order_id,
            "total_offers": len(offers),
            "expired_offers": sum(1 for o in offers if o["status"] == "EXPIRED"),
            "rejected_offers": sum(1 for o in offers if o["status"] == "REJECTED"),
            "pending_offers": sum(1 for o in offers if o["status"] == "PENDING"),
            "offers": offers,
        }

    def classify_delay(
        self,
        order: dict[str, Any],
        rider_info: dict[str, Any],
        offers_info: dict[str, Any],
        now: float | None = None,
    ) -> dict[str, Any]:
        """Classify root cause of delay for operations dashboards."""
        ts = now if now is not None else time.time()
        status = order["status"]

        if status == "DELIVERED":
            return {
                "code": "DELIVERED",
                "severity": "NONE",
                "ops_summary": "Order has already been delivered.",
            }
        if status == "CANCELLED":
            return {
                "code": "CANCELLED",
                "severity": "NONE",
                "ops_summary": f"Order was cancelled ({order.get('cancellation_reason') or 'no reason specified'}).",
            }
        if status == "PLACED":
            if order["payment_status"] != "PAID":
                return {
                    "code": "PAYMENT_PENDING",
                    "severity": "MEDIUM",
                    "ops_summary": "Order is awaiting successful payment webhook before restaurant acceptance.",
                }
            wait_s = ts - order["placed_at"]
            if wait_s > 300:
                return {
                    "code": "RESTAURANT_ACCEPTANCE_DELAY",
                    "severity": "MEDIUM",
                    "ops_summary": f"Payment succeeded, but restaurant has not accepted after {int(wait_s)}s.",
                }
            return {
                "code": "ON_TIME",
                "severity": "NONE",
                "ops_summary": "Order was recently placed and paid; awaiting restaurant acceptance.",
            }

        if status == "ACCEPTED":
            prep_s = ts - (order["accepted_at"] or order["placed_at"])
            if prep_s > 900:
                return {
                    "code": "RESTAURANT_PREP_DELAY",
                    "severity": "HIGH",
                    "ops_summary": f"Restaurant preparation has exceeded 15 minutes ({int(prep_s // 60)}m).",
                }
            return {
                "code": "ON_TIME",
                "severity": "NONE",
                "ops_summary": "Restaurant is preparing the order within normal prep time.",
            }

        if status == "READY":
            if not order["assigned_rider_id"]:
                if offers_info["expired_offers"] > 0 or offers_info["rejected_offers"] > 0:
                    return {
                        "code": "DISPATCH_OFFER_TIMEOUT",
                        "severity": "HIGH",
                        "ops_summary": (
                            f"Order is READY; {offers_info['expired_offers']} offer(s) timed out and "
                            f"{offers_info['rejected_offers']} were rejected. Re-dispatching."
                        ),
                    }
                if offers_info["total_offers"] == 0:
                    return {
                        "code": "NO_RIDERS_AVAILABLE",
                        "severity": "HIGH",
                        "ops_summary": "Order is READY, but no online riders with spare capacity were found in radius.",
                    }
                return {
                    "code": "DISPATCH_IN_PROGRESS",
                    "severity": "LOW",
                    "ops_summary": "Order is READY and currently offered to a nearby rider awaiting acceptance.",
                }
            if not rider_info["rider_online"]:
                return {
                    "code": "RIDER_OFFLINE",
                    "severity": "HIGH",
                    "ops_summary": "Assigned rider has stopped sending location pings (>60s silent).",
                }
            assign_wait = ts - (order["assigned_at"] or order["ready_at"] or order["placed_at"])
            if assign_wait > 600:
                return {
                    "code": "RIDER_PICKUP_DELAY",
                    "severity": "MEDIUM",
                    "ops_summary": f"Rider assigned {int(assign_wait // 60)}m ago and has not picked up yet.",
                }
            return {
                "code": "ON_TIME",
                "severity": "NONE",
                "ops_summary": "Rider is assigned and heading to the restaurant for pickup.",
            }

        # PICKED_UP
        if not rider_info["rider_online"]:
            return {
                "code": "RIDER_OFFLINE",
                "severity": "HIGH",
                "ops_summary": "Rider picked up the order but has gone offline (>60s without GPS ping).",
            }
        transit_s = ts - (order["picked_up_at"] or order["placed_at"])
        if transit_s > 1800:
            return {
                "code": "RIDER_EN_ROUTE_DELAY",
                "severity": "HIGH",
                "ops_summary": f"Order has been in transit for {int(transit_s // 60)}m.",
            }
        return {
            "code": "ON_TIME",
            "severity": "NONE",
            "ops_summary": "Rider is en route to customer with live GPS updates.",
        }

    async def answer_question(self, order_id: str, question: str) -> dict[str, Any]:
        # Always execute real tool calls against the database & GEO store first.
        order_details = self.tool_get_order_details(order_id)
        tool_calls = [{"tool": "get_order_details", "result": order_details}]

        if not order_details["found"]:
            return {
                "order_id": order_id,
                "answer": f"Order '{order_id}' was not found in our system. Please double-check the order ID.",
                "order_status": None,
                "delay_classification": {
                    "code": "ORDER_NOT_FOUND",
                    "severity": "NONE",
                    "ops_summary": "Order ID does not exist.",
                },
                "tool_calls": tool_calls,
                "eta_seconds": None,
            }

        timeline = self.tool_get_order_timeline(order_id)
        rider_info = self.tool_get_rider_location_and_eta(order_id)
        offers_info = self.tool_get_dispatch_offers(order_id)
        tool_calls.extend(
            [
                {"tool": "get_order_timeline", "result": timeline},
                {"tool": "get_rider_location_and_eta", "result": rider_info},
                {"tool": "get_dispatch_offers", "result": offers_info},
            ]
        )

        delay = self.classify_delay(order_details, rider_info, offers_info)
        eta_seconds = rider_info.get("eta_seconds")

        # Optional: polish the response with Gemini using strictly grounded tool results.
        answer_text: str | None = None
        if self.settings.gemini_api_key:
            answer_text = await self._generate_with_gemini(
                question=question,
                order_details=order_details,
                rider_info=rider_info,
                offers_info=offers_info,
                delay=delay,
            )

        if not answer_text:
            answer_text = self._synthesize_grounded_answer(
                question=question,
                order=order_details,
                rider_info=rider_info,
                offers_info=offers_info,
                delay=delay,
            )

        return {
            "order_id": order_id,
            "answer": answer_text,
            "order_status": order_details["status"],
            "delay_classification": delay,
            "tool_calls": tool_calls,
            "eta_seconds": eta_seconds,
        }

    async def _generate_with_gemini(
        self,
        question: str,
        order_details: dict[str, Any],
        rider_info: dict[str, Any],
        offers_info: dict[str, Any],
        delay: dict[str, Any],
    ) -> str | None:
        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{self.settings.gemini_model}:generateContent?key={self.settings.gemini_api_key}"
        )
        prompt = (
            "You are Tomato food delivery support. Answer the customer's question concisely "
            "using ONLY the verified tool data below. Never invent a status, rider, or ETA.\n\n"
            f"Question: {question}\n"
            f"Order Details: {json.dumps(order_details)}\n"
            f"Rider & ETA: {json.dumps(rider_info)}\n"
            f"Dispatch Offers: {json.dumps(offers_info)}\n"
            f"Delay Classification: {json.dumps(delay)}\n"
        )
        try:
            async with httpx.AsyncClient(timeout=6.0) as client:
                resp = await client.post(
                    url,
                    json={"contents": [{"parts": [{"text": prompt}]}]},
                )
                if resp.status_code == 200:
                    data = resp.json()
                    return data["candidates"][0]["content"]["parts"][0]["text"].strip()
        except Exception:
            return None
        return None

    def _synthesize_grounded_answer(
        self,
        question: str,
        order: dict[str, Any],
        rider_info: dict[str, Any],
        offers_info: dict[str, Any],
        delay: dict[str, Any],
    ) -> str:
        status = order["status"]
        eta_seconds = rider_info.get("eta_seconds")
        eta_phrase = (
            f" Estimated arrival is about {max(1, round(eta_seconds / 60))} minute(s) ({eta_seconds}s)."
            if isinstance(eta_seconds, int) and eta_seconds > 0
            else ""
        )

        if status == "PLACED":
            if order["payment_status"] != "PAID":
                return (
                    f"Your order ({order['order_id']}) is currently PLACED and waiting for payment "
                    f"confirmation (payment status: {order['payment_status']}). Once payment succeeds, "
                    "the restaurant can accept it."
                )
            return (
                f"Your order ({order['order_id']}) is PLACED and paid, waiting for the restaurant "
                f"({order['restaurant_id']}) to accept it.{eta_phrase}"
            )

        if status == "ACCEPTED":
            return (
                f"Your order ({order['order_id']}) has been ACCEPTED and is being prepared by the "
                f"restaurant ({order['restaurant_id']}). {delay['ops_summary']}{eta_phrase}"
            )

        if status == "READY":
            rider_id = order.get("assigned_rider_id")
            if rider_id:
                loc = rider_info.get("rider_location")
                loc_text = (
                    f" Last known rider location: ({loc['lat']:.4f}, {loc['lng']:.4f})."
                    if loc
                    else ""
                )
                return (
                    f"Your order ({order['order_id']}) is READY and assigned to rider {rider_id}, "
                    f"who is heading to the restaurant for pickup.{loc_text}{eta_phrase}"
                )
            return (
                f"Your order ({order['order_id']}) is READY for pickup and we are assigning a rider "
                f"({offers_info['total_offers']} offer(s) sent, {offers_info['expired_offers']} timed out). "
                f"{delay['ops_summary']}{eta_phrase}"
            )

        if status == "PICKED_UP":
            rider_id = order.get("assigned_rider_id")
            loc = rider_info.get("rider_location")
            loc_text = (
                f" Current rider location: ({loc['lat']:.4f}, {loc['lng']:.4f})."
                if loc
                else ""
            )
            return (
                f"Your order ({order['order_id']}) has been PICKED_UP by rider {rider_id} and is on "
                f"its way to you.{loc_text}{eta_phrase} ({delay['ops_summary']})"
            )

        if status == "DELIVERED":
            return f"Your order ({order['order_id']}) has been DELIVERED."

        return (
            f"Your order ({order['order_id']}) is CANCELLED. "
            f"Reason: {order.get('cancellation_reason') or 'not specified'}."
        )
