# Tomato Delivery Backend

Real-time food delivery dispatch, high-frequency rider location ingestion, live tracking (SSE + WebSocket), signed payment webhooks, and grounded AI support backend built with FastAPI.

See [ARCHITECTURE.md](./ARCHITECTURE.md) for system diagrams, data model, concurrency guarantees, and trade-offs.

---

## Feature Status

| Requirement | Status | Implementation |
| :--- | :--- | :--- |
| **M1** Auth, roles (`customer`, `restaurant`, `rider`, `admin`), validation, consistent errors | Complete & Tested | `app/auth.py`, `app/errors.py`, `app/models.py` |
| **M2** Order state machine + cancellation rules + `Idempotency-Key` | Complete & Tested | `app/routes/orders.py`, `app/db.py` |
| **M3** High-frequency rider locations (Redis GEO / spatial grid) + 60s offline | Complete & Tested | `app/geo.py`, `app/routes/riders.py` |
| **M4** Async queue dispatch, 30s offer timeout, race-safe accept, capacity cap | Complete & Tested | `app/dispatch.py` |
| **M5** Live tracking (SSE + WebSocket) with updating ETA | Complete & Tested | `app/realtime.py`, `app/routes/orders.py` |
| **M6** Signed HMAC-SHA256 payment webhook + replay/duplicate protection | Complete & Tested | `app/routes/payments.py` |
| **M7** Grounded AI support (`POST /api/support/ask`) + ops delay classification | Complete & Tested | `app/support.py`, `app/routes/support.py` |
| **G1** Integration & concurrency race tests (100 riders x 120 orders) | Complete & Tested | `tests/test_tomato_suite.py` |
| **G2** Simulator script (200 orders, 100 moving riders) | Complete | `scripts/simulator.py` |
| **Bonus 1** Route batching (2 compatible orders on 1 rider) | Complete & Tested | `app/dispatch.py` |
| **Bonus 2** Surge-aware priority assignment + `/api/ops/surge` | Complete & Tested | `app/dispatch.py`, `app/routes/support.py` |
| **Bonus 3** Pure-ASGI sliding-window rate limiting | Complete & Tested | `app/ratelimit.py` |

---

## Setup & Deployment

### 1. Environment Variables (`.env.example`)
Copy `.env.example` to `.env` and adjust as needed:
```bash
cp .env.example .env
```
Key flags for evaluation deployments:
- `ENABLE_EVAL_HOOKS=true` (enables `POST /api/eval/actors`)
- `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`
- `REDIS_URL=redis://...` (optional; falls back automatically to the in-memory spatial grid when unset)
- `GEMINI_API_KEY=...` (optional; falls back to deterministic grounded synthesis from live tool outputs when unset)

### 2. Run Locally (Zero External Infra)
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export ENABLE_EVAL_HOOKS=true
export PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

### 3. Run with Docker Compose (API + Redis GEO)
```bash
docker compose up --build
```

### 4. Cloud Deployment (Render / Railway / Fly.io)
A ready-to-use `render.yaml` and `Dockerfile` are included. Opening the deployed root URL (`/`) returns service status and links to `/docs` and `/health` (works in any incognito window).

---

## Test Logins & Quick Verification

Provision fresh `customer`, `restaurant`, and `rider` accounts with valid HS256 JWT tokens in one call:
```bash
curl -s -X POST http://127.0.0.1:8000/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2}'
```
This returns ready-to-use `id` and `token` values for each role (`Authorization: Bearer <token>`).

To run the automated test suite and load simulator:
```bash
# Unit + integration + concurrency race suite
python3 -m unittest -v tests/test_tomato_suite.py

# G2 simulator (200 orders + 100 moving riders)
python3 scripts/simulator.py --base-url http://127.0.0.1:8000 --orders 200 --riders 100
```

---

## API Contract

Interactive OpenAPI documentation is served at **`/docs`** (and `/openapi.json`).

| Method & Path | Role | Description |
| :--- | :--- | :--- |
| `GET /` | Public | Interactive live dispatch, SSE rider map & AI support frontend |
| `GET /health` | Public | Health check, location backend, and online rider count |
| `POST /api/eval/actors` | Public (`ENABLE_EVAL_HOOKS=true`) | Provision riders, restaurants, customers + JWTs near `{lat, lng}` |
| `POST /api/orders` | `customer`, `admin` | Create order idempotently (`Idempotency-Key` header) |
| `GET /api/orders/:id` | Owner / Assigned / `admin` | Fetch order (`id`, `status`, `total`, `eta_seconds`, `rider_location`) |
| `POST /api/orders/:id/status` | Role-gated per transition | Advance state machine; `READY` enqueues async dispatch |
| `GET /api/orders/:id/track` | Owner / Assigned / `admin` | **SSE** live tracking stream (`Authorization: Bearer` or `?token=`) |
| `WS /ws/orders/:id/track` | Owner / Assigned / `admin` | **WebSocket** live tracking channel (`Authorization: Bearer` or `?token=`) |
| `POST /api/riders/:id/location` | `rider` (self), `admin` | High-frequency GPS ping; fans out updated ETA to active orders |
| `GET /api/riders/:id/offers` | `rider` (self), `admin` | List pending unexpired offers `{"offers": [{"offer_id", "order_id"}]}` |
| `POST /api/riders/:id/offers/:offerId/accept` | `rider` (self), `admin` | Atomically accept offer within 30s window |
| `POST /api/riders/:id/offers/:offerId/reject` | `rider` (self), `admin` | Decline offer and immediately re-enqueue order |
| `POST /api/payments/webhook` | Signed HMAC-SHA256 | Process `payment.succeeded` idempotently (`X-Signature`) |
| `POST /api/support/ask` | Owner / `admin` | Grounded AI support Q&A + ops delay classification |
| `GET /api/ops/delays` | `admin` | Operational delay breakdown across all active orders |
| `GET /api/ops/surge` | Authenticated | Live geo-zone surge multipliers and online supply |

---

## AI Usage Log

- **Tools used**: Gemini assistant for architecture scaffolding, FastAPI route/module drafting, concurrency test generation, and documentation review.
- **Human verification & debugging**:
  - Reviewed and verified all state machine transitions, JWT RBAC rules, HMAC-SHA256 webhook signature validation, and atomic SQLite WAL (`BEGIN IMMEDIATE`) guards.
  - Caught and fixed two real-world bugs via integration testing: (1) simultaneous offer route-batching when two compatible orders are dispatched before the first is accepted, and (2) `BaseHTTPMiddleware` buffering SSE streams, resolved by rewriting `RateLimitMiddleware` as a pure ASGI middleware.
  - Executed the full test suite (`tests/test_tomato_suite.py`) verifying zero double assignments and zero capacity overflows under concurrent dispatch load.
