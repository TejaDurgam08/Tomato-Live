"""Async priority dispatch worker with 30s offer timeouts, route batching, and surge awareness."""

from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from app.config import Settings
from app.db import Database
from app.errors import APIError
from app.geo import LocationStore, geo_zone_key, haversine_km
from app.realtime import RealtimeBroker, compute_order_eta_and_location


@dataclass(order=True)
class DispatchTask:
    priority: float
    enqueued_at: float
    order_id: str = field(compare=False)


class DispatchEngine:
    """Queue-driven asynchronous dispatch engine.

    Never executes matching inside HTTP request handlers: orders transition to READY,
    push a task onto `_queue`, and the background worker assigns offers asynchronously.
    """

    def __init__(
        self,
        db: Database,
        location_store: LocationStore,
        broker: RealtimeBroker,
        settings: Settings,
    ) -> None:
        self.db = db
        self.location_store = location_store
        self.broker = broker
        self.settings = settings
        self._queue: asyncio.PriorityQueue[DispatchTask] = asyncio.PriorityQueue()
        self._queued_orders: set[str] = set()
        self._stop_event = asyncio.Event()
        self._worker_task: asyncio.Task[None] | None = None
        self._sweeper_task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        self._stop_event.clear()
        self._worker_task = asyncio.create_task(self._worker_loop(), name="dispatch-worker")
        self._sweeper_task = asyncio.create_task(
            self._sweeper_loop(), name="dispatch-sweeper"
        )
        # Re-enqueue any unassigned READY orders after a restart.
        pending = self.db.fetchall(
            "SELECT id, surge_multiplier FROM orders WHERE status = 'READY' AND assigned_rider_id IS NULL"
        )
        for row in pending:
            await self.enqueue_order(row["id"], surge_multiplier=row["surge_multiplier"])

    async def stop(self) -> None:
        self._stop_event.set()
        for task in (self._worker_task, self._sweeper_task):
            if task is not None:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._worker_task = None
        self._sweeper_task = None

    def compute_zone_surge(self, lat: float, lng: float) -> float:
        """Bonus: Compute dynamic surge multiplier (1.0x - 2.5x) from demand/supply ratio."""
        zone = geo_zone_key(lat, lng)
        ready_orders = self.db.fetchall(
            """
            SELECT pickup_lat, pickup_lng
            FROM orders
            WHERE status IN ('ACCEPTED', 'READY') AND assigned_rider_id IS NULL
            """
        )
        demand = sum(
            1 for r in ready_orders if geo_zone_key(r["pickup_lat"], r["pickup_lng"]) == zone
        )
        supply = self.location_store.zone_rider_counts().get(zone, 0)
        if demand == 0:
            return 1.0
        ratio = demand / max(1, supply)
        if ratio <= 1.0:
            return 1.0
        return round(min(2.5, 1.0 + 0.35 * (ratio - 1.0)), 2)

    def get_surge_snapshot(self) -> dict[str, Any]:
        """Ops summary of demand, online supply, and surge multipliers per geo-zone."""
        ready_orders = self.db.fetchall(
            """
            SELECT pickup_lat, pickup_lng
            FROM orders
            WHERE status IN ('ACCEPTED', 'READY') AND assigned_rider_id IS NULL
            """
        )
        demand_by_zone: dict[str, int] = {}
        for row in ready_orders:
            z = geo_zone_key(row["pickup_lat"], row["pickup_lng"])
            demand_by_zone[z] = demand_by_zone.get(z, 0) + 1
        supply_by_zone = self.location_store.zone_rider_counts()
        zones = sorted(set(demand_by_zone) | set(supply_by_zone))
        result = []
        for z in zones:
            d = demand_by_zone.get(z, 0)
            s = supply_by_zone.get(z, 0)
            mult = 1.0 if d == 0 else round(min(2.5, 1.0 + 0.35 * max(0.0, d / max(1, s) - 1.0)), 2)
            result.append(
                {"zone": z, "unassigned_orders": d, "online_riders": s, "surge_multiplier": mult}
            )
        return {
            "location_backend": self.location_store.backend_name,
            "online_riders": self.location_store.count_online_riders(),
            "zones": result,
        }

    async def enqueue_order(self, order_id: str, surge_multiplier: float = 1.0) -> None:
        if order_id in self._queued_orders:
            return
        self._queued_orders.add(order_id)
        # Higher surge gets lower priority number (dispatched first).
        priority = -float(surge_multiplier)
        await self._queue.put(
            DispatchTask(priority=priority, enqueued_at=time.time(), order_id=order_id)
        )

    async def _worker_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                task = await asyncio.wait_for(
                    self._queue.get(), timeout=self.settings.dispatch_poll_interval_seconds
                )
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                break

            try:
                self._queued_orders.discard(task.order_id)
                await self.dispatch_single_order(task.order_id)
            except Exception:
                # Never crash the background dispatch loop on an individual order failure.
                pass
            finally:
                self._queue.task_done()

    async def _sweeper_loop(self) -> None:
        """Periodically expire timed-out offers, prune offline riders, and retry unassigned orders."""
        while not self._stop_event.is_set():
            try:
                await asyncio.sleep(self.settings.dispatch_poll_interval_seconds)
            except asyncio.CancelledError:
                break

            now = time.time()
            self.location_store.prune_offline(now=now)
            requeue_ids = self.expire_timed_out_offers(now=now)

            # Also pick up READY unassigned orders that currently have no pending offer.
            orphans = self.db.fetchall(
                """
                SELECT o.id, o.surge_multiplier
                FROM orders o
                WHERE o.status = 'READY'
                  AND o.assigned_rider_id IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM dispatch_offers d
                      WHERE d.order_id = o.id AND d.status = 'PENDING' AND d.expires_at > ?
                  )
                """,
                (now,),
            )
            seen = set(requeue_ids)
            for oid in requeue_ids:
                await self.enqueue_order(oid, surge_multiplier=1.5)
            for row in orphans:
                if row["id"] not in seen:
                    await self.enqueue_order(
                        row["id"], surge_multiplier=row["surge_multiplier"]
                    )

    def expire_timed_out_offers(self, now: float | None = None) -> list[str]:
        ts = now if now is not None else time.time()
        requeue_order_ids: list[str] = []
        with self.db.transaction() as conn:
            expired = conn.execute(
                """
                SELECT offer_id, order_id, rider_id
                FROM dispatch_offers
                WHERE status = 'PENDING' AND expires_at <= ?
                """,
                (ts,),
            ).fetchall()
            for row in expired:
                conn.execute(
                    """
                    UPDATE dispatch_offers
                    SET status = 'EXPIRED', resolved_at = ?
                    WHERE offer_id = ? AND status = 'PENDING'
                    """,
                    (ts, row["offer_id"]),
                )
                self.db.record_order_event(
                    conn,
                    row["order_id"],
                    "OFFER_EXPIRED",
                    {"offer_id": row["offer_id"], "rider_id": row["rider_id"]},
                    now=ts,
                )
                requeue_order_ids.append(row["order_id"])
        return requeue_order_ids

    async def dispatch_single_order(self, order_id: str) -> dict[str, Any] | None:
        """Select the best available nearby rider and issue a 30-second offer."""
        now = time.time()
        order = self.db.fetchone("SELECT * FROM orders WHERE id = ?", (order_id,))
        if not order or order["status"] != "READY" or order["assigned_rider_id"] is not None:
            return None

        # Skip if an unexpired pending offer already exists for this order.
        active_offer = self.db.fetchone(
            """
            SELECT offer_id FROM dispatch_offers
            WHERE order_id = ? AND status = 'PENDING' AND expires_at > ?
            """,
            (order_id, now),
        )
        if active_offer is not None:
            return None

        nearby = self.location_store.find_nearby_riders(
            lat=order["pickup_lat"],
            lng=order["pickup_lng"],
            radius_km=self.settings.dispatch_radius_km,
            now=now,
        )
        if not nearby:
            return None

        # Exclude riders who already received and missed/rejected this order.
        prior_rows = self.db.fetchall(
            "SELECT rider_id FROM dispatch_offers WHERE order_id = ?",
            (order_id,),
        )
        already_tried = {r["rider_id"] for r in prior_rows}

        surge = self.compute_zone_surge(order["pickup_lat"], order["pickup_lng"])

        # Evaluate candidates with capacity check + optional route batching bonus.
        best_candidate: tuple[float, str, float, bool, str | None] | None = None
        for loc, dist_km in nearby:
            rider_id = loc.rider_id
            if rider_id in already_tried:
                continue

            rider = self.db.fetchone(
                "SELECT id, capacity, active_orders FROM actors WHERE id = ? AND role = 'rider'",
                (rider_id,),
            )
            if not rider:
                continue
            if rider["active_orders"] >= rider["capacity"]:
                continue

            # Ensure rider doesn't exceed capacity even if all their currently pending offers accept.
            pending_count_row = self.db.fetchone(
                """
                SELECT COUNT(*) AS cnt FROM dispatch_offers
                WHERE rider_id = ? AND status = 'PENDING' AND expires_at > ?
                """,
                (rider_id, now),
            )
            pending_cnt = pending_count_row["cnt"] if pending_count_row else 0
            if rider["active_orders"] + pending_cnt >= rider["capacity"]:
                continue

            batched = False
            batch_id: str | None = None
            score = dist_km

            # Bonus: Route batching for riders carrying 1 active order on a compatible route.
            if (
                self.settings.enable_route_batching
                and rider["active_orders"] == 1
                and rider["capacity"] >= 2
            ):
                active_order = self.db.fetchone(
                    """
                    SELECT id, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, batch_id
                    FROM orders
                    WHERE assigned_rider_id = ? AND status IN ('READY', 'PICKED_UP')
                    LIMIT 1
                    """,
                    (rider_id,),
                )
                if active_order:
                    pickup_gap = haversine_km(
                        active_order["pickup_lat"],
                        active_order["pickup_lng"],
                        order["pickup_lat"],
                        order["pickup_lng"],
                    )
                    dropoff_gap = haversine_km(
                        active_order["dropoff_lat"],
                        active_order["dropoff_lng"],
                        order["dropoff_lat"],
                        order["dropoff_lng"],
                    )
                    if (
                        pickup_gap <= self.settings.batch_pickup_radius_km
                        and dropoff_gap <= self.settings.batch_dropoff_detour_km
                    ):
                        batched = True
                        batch_id = active_order["batch_id"] or f"batch_{active_order['id'][:8]}"
                        # Prefer batching compatible routes by applying a distance discount.
                        score = max(0.0, dist_km - 0.5)
                    else:
                        # Penalize incompatible active load so free riders are preferred.
                        score = dist_km + 2.5

            if best_candidate is None or score < best_candidate[0]:
                best_candidate = (score, rider_id, dist_km, batched, batch_id)

        if best_candidate is None:
            return None

        score, chosen_rider_id, dist_km, batched, batch_id = best_candidate
        offer_id = f"offer_{uuid.uuid4().hex[:12]}"
        expires_at = now + self.settings.offer_timeout_seconds

        with self.db.transaction() as conn:
            # Double-check inside atomic transaction that order is still unassigned & no pending offer exists.
            fresh = conn.execute(
                "SELECT status, assigned_rider_id FROM orders WHERE id = ?",
                (order_id,),
            ).fetchone()
            if not fresh or fresh["status"] != "READY" or fresh["assigned_rider_id"] is not None:
                return None

            existing_pending = conn.execute(
                """
                SELECT offer_id FROM dispatch_offers
                WHERE order_id = ? AND status = 'PENDING' AND expires_at > ?
                """,
                (order_id, now),
            ).fetchone()
            if existing_pending is not None:
                return None

            conn.execute(
                """
                UPDATE orders SET surge_multiplier = ?, updated_at = ?
                WHERE id = ?
                """,
                (surge, now, order_id),
            )
            conn.execute(
                """
                INSERT INTO dispatch_offers
                    (offer_id, order_id, rider_id, status, distance_km, score, batched, created_at, expires_at)
                VALUES (?, ?, ?, 'PENDING', ?, ?, ?, ?, ?)
                """,
                (
                    offer_id,
                    order_id,
                    chosen_rider_id,
                    round(dist_km, 3),
                    round(score, 3),
                    1 if batched else 0,
                    now,
                    expires_at,
                ),
            )
            self.db.record_order_event(
                conn,
                order_id,
                "OFFER_SENT",
                {
                    "offer_id": offer_id,
                    "rider_id": chosen_rider_id,
                    "distance_km": round(dist_km, 3),
                    "expires_at": expires_at,
                    "batched": batched,
                    "batch_id": batch_id,
                    "surge_multiplier": surge,
                },
                now=now,
            )

        return {
            "offer_id": offer_id,
            "order_id": order_id,
            "rider_id": chosen_rider_id,
            "distance_km": round(dist_km, 3),
            "expires_at": expires_at,
            "batched": batched,
        }

    async def accept_offer(self, rider_id: str, offer_id: str) -> dict[str, Any]:
        """Atomically accept a dispatch offer.

        Guarantees:
        1. Zero double assignment (checked & updated under BEGIN IMMEDIATE).
        2. Never exceeds rider capacity (active_orders < capacity enforced atomically).
        3. Rejects late acceptance after the 30-second timeout with 409 OFFER_EXPIRED.
        """
        now = time.time()
        requeue_order_id: str | None = None
        assigned_order: dict[str, Any] | None = None

        with self.db.transaction() as conn:
            offer = conn.execute(
                "SELECT * FROM dispatch_offers WHERE offer_id = ?",
                (offer_id,),
            ).fetchone()
            if offer is None:
                raise APIError(404, "OFFER_NOT_FOUND", f"Offer '{offer_id}' does not exist")
            if offer["rider_id"] != rider_id:
                raise APIError(
                    403, "FORBIDDEN", "Offer does not belong to this rider"
                )
            if offer["status"] != "PENDING":
                if offer["status"] == "EXPIRED":
                    raise APIError(409, "OFFER_EXPIRED", "Dispatch offer has expired")
                raise APIError(
                    409,
                    "OFFER_NOT_PENDING",
                    f"Offer is already in state '{offer['status']}'",
                )

            if now > offer["expires_at"]:
                conn.execute(
                    """
                    UPDATE dispatch_offers
                    SET status = 'EXPIRED', resolved_at = ?
                    WHERE offer_id = ?
                    """,
                    (now, offer_id),
                )
                self.db.record_order_event(
                    conn,
                    offer["order_id"],
                    "OFFER_EXPIRED_ON_LATE_ACCEPT",
                    {"offer_id": offer_id, "rider_id": rider_id},
                    now=now,
                )
                requeue_order_id = offer["order_id"]
            else:
                order = conn.execute(
                    "SELECT * FROM orders WHERE id = ?",
                    (offer["order_id"],),
                ).fetchone()
                if order is None:
                    raise APIError(404, "ORDER_NOT_FOUND", "Associated order not found")
                if order["status"] != "READY":
                    raise APIError(
                        409,
                        "ORDER_NOT_DISPATCHABLE",
                        f"Order is in status '{order['status']}' and cannot be assigned",
                    )
                if order["assigned_rider_id"] is not None:
                    conn.execute(
                        """
                        UPDATE dispatch_offers
                        SET status = 'SUPERSEDED', resolved_at = ?
                        WHERE offer_id = ?
                        """,
                        (now, offer_id),
                    )
                    raise APIError(
                        409,
                        "ORDER_ALREADY_ASSIGNED",
                        "Order has already been assigned to another rider",
                    )

                rider = conn.execute(
                    "SELECT id, capacity, active_orders FROM actors WHERE id = ? AND role = 'rider'",
                    (rider_id,),
                ).fetchone()
                if rider is None:
                    raise APIError(404, "RIDER_NOT_FOUND", "Rider not found")
                if rider["active_orders"] >= rider["capacity"]:
                    raise APIError(
                        409,
                        "RIDER_AT_CAPACITY",
                        f"Rider has reached maximum capacity ({rider['capacity']})",
                    )

                # Determine batch_id if this is a compatible 2nd order on the rider's route.
                batch_id: str | None = None
                if self.settings.enable_route_batching and rider["active_orders"] >= 1:
                    other = conn.execute(
                        """
                        SELECT id, batch_id, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng
                        FROM orders
                        WHERE assigned_rider_id = ? AND status IN ('READY', 'PICKED_UP')
                        LIMIT 1
                        """,
                        (rider_id,),
                    ).fetchone()
                    if other:
                        pickup_gap = haversine_km(
                            other["pickup_lat"],
                            other["pickup_lng"],
                            order["pickup_lat"],
                            order["pickup_lng"],
                        )
                        dropoff_gap = haversine_km(
                            other["dropoff_lat"],
                            other["dropoff_lng"],
                            order["dropoff_lat"],
                            order["dropoff_lng"],
                        )
                        if offer["batched"] or (
                            pickup_gap <= self.settings.batch_pickup_radius_km
                            and dropoff_gap <= self.settings.batch_dropoff_detour_km
                        ):
                            batch_id = other["batch_id"] or f"batch_{other['id'][:8]}"
                            if not other["batch_id"]:
                                conn.execute(
                                    "UPDATE orders SET batch_id = ?, updated_at = ? WHERE id = ?",
                                    (batch_id, now, other["id"]),
                                )

                # Atomic assignment: conditional UPDATE ensures single writer wins.
                updated = conn.execute(
                    """
                    UPDATE orders
                    SET assigned_rider_id = ?, assigned_at = ?, batch_id = COALESCE(?, batch_id), updated_at = ?
                    WHERE id = ? AND assigned_rider_id IS NULL AND status = 'READY'
                    """,
                    (rider_id, now, batch_id, now, order["id"]),
                )
                if updated.rowcount != 1:
                    raise APIError(
                        409,
                        "ORDER_ALREADY_ASSIGNED",
                        "Order was concurrently assigned to another rider",
                    )

                cap_updated = conn.execute(
                    """
                    UPDATE actors
                    SET active_orders = active_orders + 1
                    WHERE id = ? AND active_orders < capacity
                    """,
                    (rider_id,),
                )
                if cap_updated.rowcount != 1:
                    raise APIError(
                        409, "RIDER_AT_CAPACITY", "Rider capacity exceeded under concurrency"
                    )

                conn.execute(
                    """
                    UPDATE dispatch_offers
                    SET status = 'ACCEPTED', resolved_at = ?
                    WHERE offer_id = ?
                    """,
                    (now, offer_id),
                )
                conn.execute(
                    """
                    UPDATE dispatch_offers
                    SET status = 'SUPERSEDED', resolved_at = ?
                    WHERE order_id = ? AND offer_id != ? AND status = 'PENDING'
                    """,
                    (now, order["id"], offer_id),
                )
                self.db.record_order_event(
                    conn,
                    order["id"],
                    "RIDER_ASSIGNED",
                    {
                        "rider_id": rider_id,
                        "offer_id": offer_id,
                        "batch_id": batch_id,
                    },
                    now=now,
                )
                assigned_order = dict(
                    conn.execute("SELECT * FROM orders WHERE id = ?", (order["id"],)).fetchone()
                )

        if requeue_order_id is not None:
            await self.enqueue_order(requeue_order_id, surge_multiplier=1.5)
            raise APIError(
                409,
                "OFFER_EXPIRED",
                "Offer timed out after 30 seconds and has been reassigned to the dispatch queue",
            )

        assert assigned_order is not None
        eta_seconds, rider_loc = compute_order_eta_and_location(
            assigned_order,
            self.location_store,
            default_speed_kmh=self.settings.default_rider_speed_kmh,
        )
        await self.broker.publish(
            assigned_order["id"],
            "rider_assigned",
            {
                "status": assigned_order["status"],
                "assigned_rider_id": rider_id,
                "rider_location": rider_loc,
                "eta_seconds": eta_seconds,
                "batch_id": assigned_order["batch_id"],
            },
        )
        return {
            "offer_id": offer_id,
            "order_id": assigned_order["id"],
            "rider_id": rider_id,
            "status": "ACCEPTED",
            "batch_id": assigned_order["batch_id"],
            "eta_seconds": eta_seconds,
        }

    async def reject_offer(self, rider_id: str, offer_id: str) -> dict[str, Any]:
        now = time.time()
        with self.db.transaction() as conn:
            offer = conn.execute(
                "SELECT * FROM dispatch_offers WHERE offer_id = ?",
                (offer_id,),
            ).fetchone()
            if offer is None:
                raise APIError(404, "OFFER_NOT_FOUND", f"Offer '{offer_id}' not found")
            if offer["rider_id"] != rider_id:
                raise APIError(403, "FORBIDDEN", "Offer does not belong to this rider")
            if offer["status"] != "PENDING":
                raise APIError(
                    409, "OFFER_NOT_PENDING", f"Offer is already '{offer['status']}'"
                )
            conn.execute(
                "UPDATE dispatch_offers SET status = 'REJECTED', resolved_at = ? WHERE offer_id = ?",
                (now, offer_id),
            )
            self.db.record_order_event(
                conn,
                offer["order_id"],
                "OFFER_REJECTED",
                {"offer_id": offer_id, "rider_id": rider_id},
                now=now,
            )
            order_id = offer["order_id"]

        await self.enqueue_order(order_id, surge_multiplier=1.2)
        return {"offer_id": offer_id, "order_id": order_id, "status": "REJECTED"}
