"""Comprehensive integration and concurrency test suite for Tomato Delivery Backend."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import tempfile
import time
import unittest

import httpx

from app.config import Settings
from app.main import create_app


def sign_webhook(body_str: str, secret: str = "whsec_aiopen_r2_test", ts: int | None = None) -> str:
    t = int(ts if ts is not None else time.time())
    sig = hmac.new(
        secret.encode("utf-8"), f"{t}.{body_str}".encode("utf-8"), hashlib.sha256
    ).hexdigest()
    return f"t={t},v1={sig}"


class TomatoBackendTestSuite(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self._tmpdir.name, "test_tomato.db")
        self.settings = Settings(
            database_path=self.db_path,
            redis_url=None,
            enable_eval_hooks=True,
            payment_webhook_secret="whsec_aiopen_r2_test",
            rider_offline_seconds=60.0,
            offer_timeout_seconds=1.5,  # Shortened for fast timeout tests
            dispatch_poll_interval_seconds=0.05,
            enable_rate_limit=False,
        )
        self.app = create_app(self.settings)
        self._lifespan = self.app.router.lifespan_context(self.app)
        await self._lifespan.__aenter__()
        transport = httpx.ASGITransport(app=self.app)
        self.client = httpx.AsyncClient(transport=transport, base_url="http://test")

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        await self._lifespan.__aexit__(None, None, None)
        self._tmpdir.cleanup()

    async def _provision(
        self,
        riders: int = 2,
        restaurants: int = 1,
        customers: int = 1,
        lat: float = 12.9716,
        lng: float = 77.5946,
        capacity: int = 2,
    ) -> dict:
        resp = await self.client.post(
            "/api/eval/actors",
            json={
                "riders": riders,
                "restaurants": restaurants,
                "customers": customers,
                "near": {"lat": lat, "lng": lng},
                "rider_capacity": capacity,
            },
        )
        self.assertEqual(resp.status_code, 200, resp.text)
        return resp.json()

    async def _pay_order(self, order_id: str, amount: float = 250.0, event_id: str | None = None) -> httpx.Response:
        payload = {
            "id": event_id or f"evt_{order_id}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": amount},
        }
        raw = json.dumps(payload, separators=(",", ":"))
        sig = sign_webhook(raw)
        return await self.client.post(
            "/api/payments/webhook",
            content=raw,
            headers={"Content-Type": "application/json", "X-Signature": sig},
        )

    async def test_m1_auth_roles_validation_and_docs(self) -> None:
        home = await self.client.get("/")
        self.assertEqual(home.status_code, 200)
        self.assertIn("Tomato Delivery", home.text)

        docs = await self.client.get("/docs")
        self.assertEqual(docs.status_code, 200)

        # Missing auth -> consistent error format
        unauth = await self.client.post("/api/orders", json={"restaurant_id": "r1"})
        self.assertEqual(unauth.status_code, 401)
        self.assertEqual(unauth.json()["error"]["code"], "UNAUTHORIZED")

        actors = await self._provision(riders=1, restaurants=1, customers=1)
        rider = actors["riders"][0]
        rest = actors["restaurants"][0]

        # Wrong role: rider cannot place an order
        forbidden = await self.client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "total": 100.0},
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        self.assertEqual(forbidden.status_code, 403)
        self.assertEqual(forbidden.json()["error"]["code"], "FORBIDDEN")

        # Validation error: out-of-range latitude
        bad_loc = await self.client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": 123.45, "lng": 77.5},
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        self.assertEqual(bad_loc.status_code, 422)
        self.assertEqual(bad_loc.json()["error"]["code"], "VALIDATION_ERROR")

    async def test_m2_state_machine_idempotency_and_m6_payment_webhook(self) -> None:
        actors = await self._provision(riders=1, restaurants=1, customers=1)
        cust = actors["customers"][0]
        rest = actors["restaurants"][0]

        order_body = {
            "restaurant_id": rest["id"],
            "items": [{"name": "Masala Dosa", "quantity": 2, "price": 120.0}],
            "dropoff": {"lat": 12.978, "lng": 77.601},
        }
        headers = {
            "Authorization": f"Bearer {cust['token']}",
            "Idempotency-Key": "idem-order-001",
        }
        r1 = await self.client.post("/api/orders", json=order_body, headers=headers)
        self.assertEqual(r1.status_code, 201, r1.text)
        o1 = r1.json()
        self.assertEqual(o1["status"], "PLACED")
        self.assertEqual(o1["total"], 240.0)

        # Replay with identical Idempotency-Key returns same order ID
        r2 = await self.client.post("/api/orders", json=order_body, headers=headers)
        self.assertEqual(r2.status_code, 201)
        self.assertEqual(r2.json()["id"], o1["id"])

        # Reusing same Idempotency-Key with different payload -> 409 conflict
        diff_body = dict(order_body, total=999.0)
        r3 = await self.client.post("/api/orders", json=diff_body, headers=headers)
        self.assertEqual(r3.status_code, 409)
        self.assertEqual(r3.json()["error"]["code"], "IDEMPOTENCY_CONFLICT")

        # Cannot accept order before payment succeeds
        acc_early = await self.client.post(
            f"/api/orders/{o1['id']}/status",
            json={"status": "ACCEPTED"},
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
        self.assertEqual(acc_early.status_code, 409)
        self.assertEqual(acc_early.json()["error"]["code"], "PAYMENT_REQUIRED")

        # Forged webhook signature rejected
        raw = json.dumps(
            {"id": "evt_bad", "type": "payment.succeeded", "data": {"order_id": o1["id"], "amount": 240.0}}
        )
        forged = await self.client.post(
            "/api/payments/webhook",
            content=raw,
            headers={"Content-Type": "application/json", "X-Signature": f"t={int(time.time())},v1=deadbeef"},
        )
        self.assertEqual(forged.status_code, 401)

        # Stale timestamp replay rejected
        stale_sig = sign_webhook(raw, ts=int(time.time()) - 1000)
        stale = await self.client.post(
            "/api/payments/webhook",
            content=raw,
            headers={"Content-Type": "application/json", "X-Signature": stale_sig},
        )
        self.assertEqual(stale.status_code, 401)

        # Valid signed webhook succeeds
        paid = await self._pay_order(o1["id"], 240.0, event_id="evt_valid_1")
        self.assertEqual(paid.status_code, 200, paid.text)

        # Replaying same webhook event ID is rejected
        replay = await self._pay_order(o1["id"], 240.0, event_id="evt_valid_1")
        self.assertEqual(replay.status_code, 409)
        self.assertEqual(replay.json()["error"]["code"], "DUPLICATE_WEBHOOK_EVENT")

        # Illegal jump PLACED -> READY rejected
        illegal = await self.client.post(
            f"/api/orders/{o1['id']}/status",
            json={"status": "READY"},
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
        self.assertEqual(illegal.status_code, 409)
        self.assertEqual(illegal.json()["error"]["code"], "INVALID_STATE_TRANSITION")

        # Legal transition PLACED -> ACCEPTED succeeds now that payment is PAID
        acc = await self.client.post(
            f"/api/orders/{o1['id']}/status",
            json={"status": "ACCEPTED"},
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
        self.assertEqual(acc.status_code, 200)
        self.assertEqual(acc.json()["status"], "ACCEPTED")

    async def test_m3_locations_and_offline_detection(self) -> None:
        actors = await self._provision(riders=2, restaurants=1, customers=1)
        r_near, r_far = actors["riders"][0], actors["riders"][1]

        # Position r_near closer than r_far
        await self.client.post(
            f"/api/riders/{r_near['id']}/location",
            json={"lat": 12.9716, "lng": 77.5946, "speed_kmh": 25.0},
            headers={"Authorization": f"Bearer {r_near['token']}"},
        )
        await self.client.post(
            f"/api/riders/{r_far['id']}/location",
            json={"lat": 12.9900, "lng": 77.6100, "speed_kmh": 25.0},
            headers={"Authorization": f"Bearer {r_far['token']}"},
        )

        store = self.app.state.location_store
        nearby = store.find_nearby_riders(12.9716, 77.5946, radius_km=10.0)
        self.assertEqual(nearby[0][0].rider_id, r_near["id"])

        # Simulate r_near being silent for > 60 seconds -> treated as offline
        store._locations[r_near["id"]].updated_at -= 65.0
        self.assertFalse(store.is_online(r_near["id"]))
        nearby_after = store.find_nearby_riders(12.9716, 77.5946, radius_km=10.0)
        self.assertEqual([loc.rider_id for loc, _ in nearby_after], [r_far["id"]])

    async def test_m4_offer_timeout_late_accept_and_reassignment(self) -> None:
        actors = await self._provision(riders=2, restaurants=1, customers=1)
        r1, r2 = actors["riders"][0], actors["riders"][1]
        rest = actors["restaurants"][0]
        cust = actors["customers"][0]

        # Place r1 right next to restaurant, r2 slightly further
        rest_row = self.app.state.db.fetchone("SELECT lat, lng FROM actors WHERE id = ?", (rest["id"],))
        await self.client.post(
            f"/api/riders/{r1['id']}/location",
            json={"lat": rest_row["lat"], "lng": rest_row["lng"]},
            headers={"Authorization": f"Bearer {r1['token']}"},
        )
        await self.client.post(
            f"/api/riders/{r2['id']}/location",
            json={"lat": rest_row["lat"] + 0.005, "lng": rest_row["lng"] + 0.005},
            headers={"Authorization": f"Bearer {r2['token']}"},
        )

        o = (
            await self.client.post(
                "/api/orders",
                json={"restaurant_id": rest["id"], "total": 180.0},
                headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "timeout-1"},
            )
        ).json()
        await self._pay_order(o["id"], 180.0)
        await self.client.post(
            f"/api/orders/{o['id']}/status",
            json={"status": "ACCEPTED"},
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
        await self.client.post(
            f"/api/orders/{o['id']}/status",
            json={"status": "READY"},
            headers={"Authorization": f"Bearer {rest['token']}"},
        )

        # Wait for async worker to offer to nearest rider (r1)
        offer_r1 = None
        for _ in range(40):
            res = await self.client.get(
                f"/api/riders/{r1['id']}/offers",
                headers={"Authorization": f"Bearer {r1['token']}"},
            )
            offers = res.json()["offers"]
            if offers:
                offer_r1 = offers[0]
                break
            await asyncio.sleep(0.05)
        self.assertIsNotNone(offer_r1, "Nearest rider did not receive offer")

        # Let offer expire (settings.offer_timeout_seconds = 1.5s)
        await asyncio.sleep(1.75)

        # Late accept by r1 MUST be rejected
        late = await self.client.post(
            f"/api/riders/{r1['id']}/offers/{offer_r1['offer_id']}/accept",
            headers={"Authorization": f"Bearer {r1['token']}"},
        )
        self.assertEqual(late.status_code, 409)
        self.assertEqual(late.json()["error"]["code"], "OFFER_EXPIRED")

        # Next nearest rider (r2) automatically receives the offer and accepts
        offer_r2 = None
        for _ in range(40):
            res = await self.client.get(
                f"/api/riders/{r2['id']}/offers",
                headers={"Authorization": f"Bearer {r2['token']}"},
            )
            offers = res.json()["offers"]
            if offers:
                offer_r2 = offers[0]
                break
            await asyncio.sleep(0.05)
        self.assertIsNotNone(offer_r2, "Second rider did not receive reassigned offer")

        acc = await self.client.post(
            f"/api/riders/{r2['id']}/offers/{offer_r2['offer_id']}/accept",
            headers={"Authorization": f"Bearer {r2['token']}"},
        )
        self.assertEqual(acc.status_code, 200, acc.text)
        fetched = (
            await self.client.get(
                f"/api/orders/{o['id']}",
                headers={"Authorization": f"Bearer {cust['token']}"},
            )
        ).json()
        self.assertEqual(fetched["assigned_rider_id"], r2["id"])

    async def test_g1_concurrent_dispatch_and_capacity_stress(self) -> None:
        """G1: 100 riders x 120 concurrent orders (and race accepts) -> zero double assignment, zero over-capacity."""
        num_riders = 100
        num_orders = 120
        capacity = 2
        actors = await self._provision(
            riders=num_riders, restaurants=10, customers=20, capacity=capacity
        )
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        # Place, pay, accept, and mark READY all orders concurrently.
        async def create_and_ready(i: int) -> str:
            cust = customers[i % len(customers)]
            rest = restaurants[i % len(restaurants)]
            r = await self.client.post(
                "/api/orders",
                json={"restaurant_id": rest["id"], "total": 150.0},
                headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": f"stress-{i}"},
            )
            oid = r.json()["id"]
            await self._pay_order(oid, 150.0, event_id=f"evt_stress_{i}")
            await self.client.post(
                f"/api/orders/{oid}/status",
                json={"status": "ACCEPTED"},
                headers={"Authorization": f"Bearer {rest['token']}"},
            )
            await self.client.post(
                f"/api/orders/{oid}/status",
                json={"status": "READY"},
                headers={"Authorization": f"Bearer {rest['token']}"},
            )
            return oid

        order_ids = await asyncio.gather(*(create_and_ready(i) for i in range(num_orders)))

        # Riders poll & accept concurrently (even double-firing accepts to test race safety!).
        assigned_orders: set[str] = set()
        for _ in range(60):
            async def poll_and_accept(rider: dict) -> None:
                res = await self.client.get(
                    f"/api/riders/{rider['id']}/offers",
                    headers={"Authorization": f"Bearer {rider['token']}"},
                )
                for offer in res.json()["offers"]:
                    # Fire two concurrent accepts for the exact same offer to verify race safety.
                    r_a, r_b = await asyncio.gather(
                        self.client.post(
                            f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
                            headers={"Authorization": f"Bearer {rider['token']}"},
                        ),
                        self.client.post(
                            f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
                            headers={"Authorization": f"Bearer {rider['token']}"},
                        ),
                    )
                    ok_count = sum(1 for r in (r_a, r_b) if r.status_code == 200)
                    self.assertLessEqual(ok_count, 1, "Same offer accepted twice!")
                    if ok_count == 1:
                        assigned_orders.add(offer["order_id"])

            await asyncio.gather(*(poll_and_accept(r) for r in riders))
            if len(assigned_orders) == num_orders:
                break
            await asyncio.sleep(0.05)

        self.assertEqual(len(assigned_orders), num_orders, "All orders should be assigned")

        # Verify DB invariants: zero double-accepted offers, zero over-capacity riders.
        dup_accepts = self.app.state.db.fetchall(
            """
            SELECT order_id, COUNT(*) AS cnt
            FROM dispatch_offers
            WHERE status = 'ACCEPTED'
            GROUP BY order_id
            HAVING cnt > 1
            """
        )
        self.assertEqual(dup_accepts, [], f"Double assignment detected: {dup_accepts}")

        over_cap = self.app.state.db.fetchall(
            "SELECT id, active_orders, capacity FROM actors WHERE role = 'rider' AND active_orders > capacity"
        )
        self.assertEqual(over_cap, [], f"Rider capacity exceeded: {over_cap}")

    async def test_m5_realtime_sse_and_m7_ai_support_and_bonus_batching(self) -> None:
        actors = await self._provision(riders=1, restaurants=1, customers=1, capacity=2)
        rider = actors["riders"][0]
        rest = actors["restaurants"][0]
        cust = actors["customers"][0]

        rest_row = self.app.state.db.fetchone("SELECT lat, lng FROM actors WHERE id = ?", (rest["id"],))
        await self.client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": rest_row["lat"], "lng": rest_row["lng"], "speed_kmh": 24.0},
            headers={"Authorization": f"Bearer {rider['token']}"},
        )

        # Create 2 compatible orders (Bonus: route batching on 1 rider with capacity=2)
        o1 = (
            await self.client.post(
                "/api/orders",
                json={
                    "restaurant_id": rest["id"],
                    "total": 200.0,
                    "dropoff": {"lat": rest_row["lat"] + 0.015, "lng": rest_row["lng"] + 0.015},
                },
                headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "batch-1"},
            )
        ).json()
        o2 = (
            await self.client.post(
                "/api/orders",
                json={
                    "restaurant_id": rest["id"],
                    "total": 220.0,
                    "dropoff": {"lat": rest_row["lat"] + 0.017, "lng": rest_row["lng"] + 0.016},
                },
                headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "batch-2"},
            )
        ).json()

        # M7 AI Support before payment -> must ground in PLACED + PAYMENT_PENDING
        ask1 = (
            await self.client.post(
                "/api/support/ask",
                json={"order_id": o1["id"], "question": "Where is my order and why is it delayed?"},
                headers={"Authorization": f"Bearer {cust['token']}"},
            )
        ).json()
        self.assertEqual(ask1["order_status"], "PLACED")
        self.assertEqual(ask1["delay_classification"]["code"], "PAYMENT_PENDING")
        self.assertGreaterEqual(len(ask1["tool_calls"]), 4)

        # Pay, accept, ready both orders
        for oid in (o1["id"], o2["id"]):
            await self._pay_order(oid, 200.0)
            await self.client.post(
                f"/api/orders/{oid}/status",
                json={"status": "ACCEPTED"},
                headers={"Authorization": f"Bearer {rest['token']}"},
            )
            await self.client.post(
                f"/api/orders/{oid}/status",
                json={"status": "READY"},
                headers={"Authorization": f"Bearer {rest['token']}"},
            )

        # Accept both offers on the same rider (route batching!)
        accepted_ids = set()
        for _ in range(40):
            offers = (
                await self.client.get(
                    f"/api/riders/{rider['id']}/offers",
                    headers={"Authorization": f"Bearer {rider['token']}"},
                )
            ).json()["offers"]
            for off in offers:
                res = await self.client.post(
                    f"/api/riders/{rider['id']}/offers/{off['offer_id']}/accept",
                    headers={"Authorization": f"Bearer {rider['token']}"},
                )
                if res.status_code == 200:
                    accepted_ids.add(off["order_id"])
            if len(accepted_ids) == 2:
                break
            await asyncio.sleep(0.05)

        self.assertEqual(accepted_ids, {o1["id"], o2["id"]})
        o2_after = (
            await self.client.get(
                f"/api/orders/{o2['id']}",
                headers={"Authorization": f"Bearer {cust['token']}"},
            )
        ).json()
        self.assertIsNotNone(o2_after["batch_id"], "Second compatible order should be route-batched")

        # Rider picks up o1 and moves closer to dropoff -> verify SSE stream & decreasing ETA
        await self.client.post(
            f"/api/orders/{o1['id']}/status",
            json={"status": "PICKED_UP"},
            headers={"Authorization": f"Bearer {rider['token']}"},
        )

        # Verify live SSE endpoint over real HTTP (uvicorn on ephemeral port)
        import socket, uvicorn
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()

        config = uvicorn.Config(self.app, host="127.0.0.1", port=port, log_level="error", lifespan="off")
        server = uvicorn.Server(config)
        srv_task = asyncio.create_task(server.serve())
        while not server.started:
            await asyncio.sleep(0.02)

        received_events: list[dict] = []
        try:
            async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=5.0) as live_client:
                async def read_sse():
                    async with live_client.stream(
                        "GET",
                        f"/api/orders/{o1['id']}/track",
                        headers={"Authorization": f"Bearer {cust['token']}"},
                    ) as resp:
                        self.assertEqual(resp.status_code, 200)
                        async for line in resp.aiter_lines():
                            if line.startswith("data: "):
                                received_events.append(json.loads(line[6:]))
                                if len(received_events) >= 2:
                                    break

                sse_task = asyncio.create_task(read_sse())
                await asyncio.sleep(0.15)
                await live_client.post(
                    f"/api/riders/{rider['id']}/location",
                    json={"lat": rest_row["lat"] + 0.010, "lng": rest_row["lng"] + 0.010, "speed_kmh": 30.0},
                    headers={"Authorization": f"Bearer {rider['token']}"},
                )
                await asyncio.wait_for(sse_task, timeout=3.0)
        finally:
            server.should_exit = True
            await srv_task

        self.assertEqual(received_events[0]["event"], "snapshot")
        self.assertEqual(received_events[1]["event"], "location_update")
        eta_before = received_events[0]["data"]["eta_seconds"]
        eta_after = received_events[1]["data"]["eta_seconds"]
        self.assertLess(eta_after, eta_before, "ETA should decrease as rider moves closer")

        # Rider delivers o1 -> frees capacity
        deliv = await self.client.post(
            f"/api/orders/{o1['id']}/status",
            json={"status": "DELIVERED"},
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        self.assertEqual(deliv.status_code, 200)
        self.assertEqual(deliv.json()["status"], "DELIVERED")

        # M7 AI Support after delivery -> grounded in DELIVERED
        ask2 = (
            await self.client.post(
                "/api/support/ask",
                json={"order_id": o1["id"], "question": "Where is my order?"},
                headers={"Authorization": f"Bearer {cust['token']}"},
            )
        ).json()
        self.assertEqual(ask2["order_status"], "DELIVERED")
        self.assertEqual(ask2["delay_classification"]["code"], "DELIVERED")



    async def test_bonus_surge_and_rate_limiting(self) -> None:
        actors = await self._provision(riders=1, restaurants=1, customers=1)
        cust = actors["customers"][0]
        surge = await self.client.get(
            "/api/ops/surge",
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
        self.assertEqual(surge.status_code, 200)
        self.assertIn("zones", surge.json())

        # Enable tight rate limit on a dedicated app instance
        limited_settings = Settings(
            database_path=os.path.join(self._tmpdir.name, "rl.db"),
            enable_rate_limit=True,
            rate_limit_requests=3,
            rate_limit_window_seconds=60,
        )
        limited_app = create_app(limited_settings)
        async with limited_app.router.lifespan_context(limited_app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=limited_app), base_url="http://test"
            ) as c:
                statuses = [
                    (await c.get("/api/ops/surge", headers={"Authorization": "Bearer fake"})).status_code
                    for _ in range(4)
                ]
                self.assertEqual(statuses[:3], [401, 401, 401])
                self.assertEqual(statuses[3], 429)


if __name__ == "__main__":
    unittest.main()
