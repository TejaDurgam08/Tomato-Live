# Tomato Delivery Backend — Architecture & Design Trade-offs

## 1. System Architecture

```mermaid
flowchart LR
    Client["Customers / Restaurants / Riders"] -->|HTTP + JWT| RL["Pure-ASGI Rate Limiter"]
    RL --> API["FastAPI Order & Rider API"]
    Pay["Payment Provider"] -->|HMAC-SHA256 Webhook| API

    API -->|BEGIN IMMEDIATE| DB[("SQLite WAL / Postgres")]
    API -->|GEOADD / ZADD| GEO[("Redis GEO / Spatial Grid")]
    API -->|Enqueue READY order| Q["Async Priority Queue"]

    Q --> Worker["Async Dispatch Worker"]
    Sweeper["Timeout & Offline Sweeper"] -->|Re-enqueue expired| Q
    Worker -->|GEOSEARCH| GEO
    Worker -->|Atomic offer insert| DB

    API -->|Publish status/GPS| Broker["Realtime Pub/Sub Broker"]
    Worker -->|Publish rider_assigned| Broker
    Broker -->|SSE / WebSocket| Sub["Live Tracking Clients"]

    API -->|/api/support/ask| AI["Grounded AI Support Agent"]
    AI -->|Real Tool Calls| DB
    AI -->|Live ETA & GPS| GEO
```

### Core Modules
- **`app/main.py` & `app/config.py`**: Application factory, environment-driven settings, and FastAPI `lifespan` managing the background dispatch worker and sweeper cleanly.
- **`app/auth.py`**: Standard RFC 7519 HS256 JWT issuance/verification and role-based access control (`customer`, `restaurant`, `rider`, `admin`).
- **`app/routes/orders.py`**: Order creation with `Idempotency-Key`, strict state machine (`PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` + cancellation rules), and realtime SSE (`GET /api/orders/:id/track`) + WebSocket (`WS /ws/orders/:id/track`) gateways.
- **`app/geo.py`**: High-frequency rider location store supporting Redis GEO (`GEOADD`/`GEOSEARCH` + last-seen ZSET) with an automatic ~2.2km in-memory spatial grid fallback and 60-second silent offline eviction.
- **`app/dispatch.py`**: Queue-driven async dispatch worker (never runs inside HTTP handlers), 30-second offer timeout sweeper, atomic race-safe `accept_offer`, route batching (2 compatible orders per rider), and per-zone surge priority scoring.
- **`app/routes/payments.py`**: HMAC-SHA256 webhook verification (`t.<raw_body>`), 5-minute replay tolerance, and `payment_events` idempotency table gating `PLACED -> ACCEPTED`.
- **`app/support.py`**: Tool-calling support engine (`get_order_details`, `get_order_timeline`, `get_rider_location_and_eta`, `get_dispatch_offers`) with operational delay classification and optional Gemini synthesis.

---

## 2. Data Model

```mermaid
erDiagram
    ACTORS ||--o{ ORDERS : "places / fulfills / delivers"
    ORDERS ||--o{ ORDER_EVENTS : "logs lifecycle"
    ORDERS ||--o{ DISPATCH_OFFERS : "offered to riders"
    ACTORS ||--o{ DISPATCH_OFFERS : "receives offers"
    ORDERS ||--o{ PAYMENT_EVENTS : "paid via webhook"
    ACTORS ||--o{ IDEMPOTENCY_KEYS : "deduplicates POST /api/orders"

    ACTORS {
        text id PK
        text role "customer|restaurant|rider|admin"
        real lat
        real lng
        int capacity "default 2"
        int active_orders "CHECK >= 0"
    }
    ORDERS {
        text id PK
        text customer_id
        text restaurant_id
        text assigned_rider_id "nullable"
        text status "PLACED..DELIVERED|CANCELLED"
        text payment_status "PENDING|PAID|FAILED"
        real total
        real surge_multiplier
        text batch_id "nullable"
    }
    DISPATCH_OFFERS {
        text offer_id PK
        text order_id
        text rider_id
        text status "PENDING|ACCEPTED|REJECTED|EXPIRED|SUPERSEDED"
        real distance_km
        real expires_at
    }
    PAYMENT_EVENTS {
        text event_id PK
        text order_id
        text event_type
        real amount
    }
    IDEMPOTENCY_KEYS {
        text idempotency_key PK
        text actor_id PK
        text request_hash
        text order_id
    }
```

### Key Indexes & Invariants
- `idx_orders_status`, `idx_orders_rider`, `idx_orders_customer`, `idx_orders_restaurant`: Fast lookups for order access control, active rider load fan-out, and unassigned `READY` sweeps.
- `idx_offers_rider_status(rider_id, status, expires_at)` & `idx_offers_order_status(order_id, status)`: O(log N) offer polling and duplicate-offer prevention.
- `PRIMARY KEY (idempotency_key, actor_id)` on `idempotency_keys` and `PRIMARY KEY (event_id)` on `payment_events`: Hard database guarantees against duplicate orders and replayed payment webhooks.

---

## 3. Concurrency & Scale Guarantees

### Preventing Double Assignment & Over-Capacity
Every offer acceptance executes inside a single serialized `BEGIN IMMEDIATE` transaction (analogous to `SELECT ... FOR UPDATE` in PostgreSQL) with conditional updates:
```sql
UPDATE orders
SET assigned_rider_id = ?, assigned_at = ?, updated_at = ?
WHERE id = ? AND assigned_rider_id IS NULL AND status = 'READY';

UPDATE actors
SET active_orders = active_orders + 1
WHERE id = ? AND active_orders < capacity;
```
If either update matches `0` rows, the transaction rolls back immediately and returns `409 Conflict`. All other pending offers for the order are marked `SUPERSEDED` in the same transaction.

### Handling Late Acceptance After the 30-Second Timeout
Both the background sweeper and `accept_offer()` validate `now <= offer.expires_at`. Even if a rider submits `/accept` in the brief window before the sweeper tick runs, `accept_offer()` atomically marks the offer `EXPIRED`, pushes the order back onto the async dispatch queue for the next nearest rider, and rejects the request with `409 OFFER_EXPIRED`.

### Scaling Location Writes (50,000 Orders/Day)
- Location pings (`POST /api/riders/:id/location`, every 5s) **never write to the relational database**.
- Writes go strictly to Redis GEO (`GEOADD` + `ZADD` pipelined in one RTT) or the in-memory ~2.2km grid cell index.
- At 50,000 orders/day (~2,000 peak online riders = ~400 writes/sec), Redis GEO sustains >50,000 writes/sec on a single node with sub-millisecond `GEOSEARCH` radius queries.
- Fan-out only queries active orders assigned to that rider (0–2 rows) and pushes JSON frames to in-memory subscriber queues.

---

## 4. Key Trade-offs

| Decision | Chosen Approach | Trade-off & Path to Multi-Node Scale |
| :--- | :--- | :--- |
| **Database** | SQLite in WAL mode with `BEGIN IMMEDIATE` | Zero-ops single deployable with strong write serialization and zero lock-race bugs; swaps cleanly to PostgreSQL (`SELECT ... FOR UPDATE`) for multi-instance horizontal writes. |
| **Location Store** | Redis GEO with automatic in-memory spatial grid fallback | Runs identically in Docker/production (Redis GEO) and zero-infra local/CI environments (in-memory grid); both enforce 60s offline TTL. |
| **Dispatch Queue** | In-process `asyncio.PriorityQueue` + DB-backed restart recovery | Sub-millisecond dispatch latency and surge-aware ordering without extra broker ops; can be backed by Redis Streams/BullMQ when scaling to multiple worker pods. |
| **Realtime Tracking** | Both SSE (`GET /api/orders/:id/track`) and WebSocket (`WS /ws/orders/:id/track`) | SSE works seamlessly through standard HTTP proxies/CDNs with auto-reconnect; WebSocket is also exposed for bidirectional clients. Rate limiter is pure ASGI so streaming responses are never buffered. |
| **AI Support Grounding** | Mandatory tool execution before answer generation + deterministic fallback | Guarantees zero hallucinated statuses or ETAs even without an external LLM key; setting `GEMINI_API_KEY` enhances natural-language phrasing while keeping facts strictly bound to tool outputs. |
