"""G2 Simulator: spawns 200 orders and 100 moving riders against a live Tomato API."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import random
import time
from typing import Any

import httpx


def sign_webhook(raw_body: str, secret: str) -> str:
    ts = int(time.time())
    sig = hmac.new(
        secret.encode("utf-8"), f"{ts}.{raw_body}".encode("utf-8"), hashlib.sha256
    ).hexdigest()
    return f"t={ts},v1={sig}"


async def run_simulation(
    base_url: str,
    num_orders: int,
    num_riders: int,
    num_restaurants: int,
    webhook_secret: str,
) -> None:
    center_lat, center_lng = 12.9716, 77.5946
    async with httpx.AsyncClient(base_url=base_url, timeout=15.0) as client:
        print(f"Provisioning {num_riders} riders, {num_restaurants} restaurants, 50 customers...")
        prov = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": num_restaurants,
                "customers": 50,
                "near": {"lat": center_lat, "lng": center_lng},
                "rider_capacity": 2,
            },
        )
        prov.raise_for_status()
        actors = prov.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        rider_pos: dict[str, list[float]] = {
            r["id"]: [
                center_lat + random.uniform(-0.01, 0.01),
                center_lng + random.uniform(-0.01, 0.01),
            ]
            for r in riders
        }
        stop_riders = asyncio.Event()
        delivered_count = 0
        assigned_count = 0
        active_by_rider: dict[str, list[dict[str, Any]]] = {r["id"]: [] for r in riders}

        async def rider_loop(rider: dict[str, Any]) -> None:
            nonlocal assigned_count, delivered_count
            rid = rider["id"]
            headers = {"Authorization": f"Bearer {rider['token']}"}
            while not stop_riders.is_set():
                # 1. Send GPS ping with simulated movement
                pos = rider_pos[rid]
                pos[0] += random.uniform(-0.0006, 0.0006)
                pos[1] += random.uniform(-0.0006, 0.0006)
                await client.post(
                    f"/api/riders/{rid}/location",
                    json={"lat": pos[0], "lng": pos[1], "speed_kmh": 26.0},
                    headers=headers,
                )

                # 2. Check and accept offers
                offers_resp = await client.get(f"/api/riders/{rid}/offers", headers=headers)
                if offers_resp.status_code == 200:
                    for off in offers_resp.json().get("offers", []):
                        acc = await client.post(
                            f"/api/riders/{rid}/offers/{off['offer_id']}/accept",
                            headers=headers,
                        )
                        if acc.status_code == 200:
                            assigned_count += 1
                            active_by_rider[rid].append(
                                {"order_id": off["order_id"], "stage": "READY"}
                            )

                # 3. Advance assigned orders: READY -> PICKED_UP -> DELIVERED
                remaining = []
                for item in active_by_rider[rid]:
                    oid = item["order_id"]
                    if item["stage"] == "READY":
                        r = await client.post(
                            f"/api/orders/{oid}/status",
                            json={"status": "PICKED_UP"},
                            headers=headers,
                        )
                        if r.status_code == 200:
                            item["stage"] = "PICKED_UP"
                        remaining.append(item)
                    elif item["stage"] == "PICKED_UP":
                        r = await client.post(
                            f"/api/orders/{oid}/status",
                            json={"status": "DELIVERED"},
                            headers=headers,
                        )
                        if r.status_code == 200:
                            delivered_count += 1
                        else:
                            remaining.append(item)
                active_by_rider[rid] = remaining
                await asyncio.sleep(0.5)

        rider_tasks = [asyncio.create_task(rider_loop(r)) for r in riders]
        t0 = time.time()

        async def submit_order(idx: int) -> str:
            cust = customers[idx % len(customers)]
            rest = restaurants[idx % len(restaurants)]
            r = await client.post(
                "/api/orders",
                json={
                    "restaurant_id": rest["id"],
                    "items": [{"name": "Biryani", "quantity": 1, "price": 240.0}],
                    "dropoff": {
                        "lat": center_lat + random.uniform(-0.015, 0.015),
                        "lng": center_lng + random.uniform(-0.015, 0.015),
                    },
                },
                headers={
                    "Authorization": f"Bearer {cust['token']}",
                    "Idempotency-Key": f"sim-{int(t0)}-{idx}",
                },
            )
            r.raise_for_status()
            oid = r.json()["id"]

            # Payment webhook
            raw = json.dumps(
                {
                    "id": f"evt_sim_{int(t0)}_{idx}",
                    "type": "payment.succeeded",
                    "data": {"order_id": oid, "amount": 240.0},
                },
                separators=(",", ":"),
            )
            w = await client.post(
                "/api/payments/webhook",
                content=raw,
                headers={
                    "Content-Type": "application/json",
                    "X-Signature": sign_webhook(raw, webhook_secret),
                },
            )
            w.raise_for_status()

            rest_headers = {"Authorization": f"Bearer {rest['token']}"}
            await client.post(
                f"/api/orders/{oid}/status", json={"status": "ACCEPTED"}, headers=rest_headers
            )
            await client.post(
                f"/api/orders/{oid}/status", json={"status": "READY"}, headers=rest_headers
            )
            return oid

        sem = asyncio.Semaphore(25)

        async def bounded_submit(i: int) -> str:
            async with sem:
                return await submit_order(i)

        print(f"Creating and dispatching {num_orders} orders...")
        await asyncio.gather(*(bounded_submit(i) for i in range(num_orders)))

        # Wait until all orders are delivered or timeout
        deadline = time.time() + 120.0
        while delivered_count < num_orders and time.time() < deadline:
            print(
                f"Progress: assigned={assigned_count}/{num_orders}, delivered={delivered_count}/{num_orders}"
            )
            await asyncio.sleep(1.0)

        stop_riders.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)

        elapsed = time.time() - t0
        print(
            f"Simulation complete in {elapsed:.1f}s: "
            f"orders={num_orders}, assigned={assigned_count}, delivered={delivered_count}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato load simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=20)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    args = parser.parse_args()
    asyncio.run(
        run_simulation(
            base_url=args.base_url,
            num_orders=args.orders,
            num_riders=args.riders,
            num_restaurants=args.restaurants,
            webhook_secret=args.webhook_secret,
        )
    )


if __name__ == "__main__":
    main()
