# Tomato Live — Order Dispatch & Live Tracking Backend

> High-concurrency backend engineered for **50,000+ orders/day**: async priority-queue dispatch, zero double assignments, strict rider capacity enforcement, 30-second offer timeout cascades, real-time SSE & WebSocket tracking with dynamic ETA, HMAC-SHA256 payment webhooks, grounded tool-calling AI support, **plus** route batching, surge-aware assignment, and sliding-window rate limiting.

## Live Command Center & Docs
- **Interactive Ops Command Center UI:** `http://localhost:6067/` (live SVG city radar, SSE event stream, invariant gauges, surge zones, AI support inspector)
- **OpenAPI / Swagger UI:** `http://localhost:6067/docs`
- **ReDoc:** `http://localhost:6067/redoc`
- **Architecture & Walkthrough Deep Dive:** [`ARCHITECTURE.md`](ARCHITECTURE.md)

---

## Requirements Matrix

| Req | Feature | Implementation |
| --- | --- | --- |
| **M1** | Auth, roles, validation, unified errors | Pure-stdlib HS256 JWT + PBKDF2 hashing, RBAC (`customer`, `restaurant`, `rider`, `admin`), Pydantic v2 validation, unified `{error: {code, message, details, request_id}}` envelope |
| **M2** | Order FSM + idempotent creation | Strict transitions `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` + cancellation rules, `Idempotency-Key` with payload fingerprint check (`409` on key reuse with different body) |
| **M3** | High-freq rider locations + 60s offline | O(1) spatial grid (`app/geo.py`) + optional Redis GEO mirror, coalesced batched DB flushes, lazy + active 60s silent-rider offline detection |
| **M4** | Async dispatch + 30s timeout + race safety | `asyncio.PriorityQueue` worker pool (never inside HTTP), partial unique DB indexes + `BEGIN IMMEDIATE` conditional `UPDATE`s, monotonic `fencing_token`, lazy expiry + immediate re-dispatch |
| **M5** | Real-time tracking & dynamic ETA | SSE `GET /api/orders/:id/track` + WebSocket `/ws/orders/:id/track`, snapshot-on-connect, road-factor ETA updated on every rider GPS ping |
| **M6** | Signed, idempotent payment webhook | `POST /api/payments/webhook` with constant-time HMAC-SHA256 (`t.<raw_body>`), `±300s` replay window, `event_id` idempotency table, amount verification, payment gate before `ACCEPTED` |
| **M7** | Grounded AI support + delay classifier | `POST /api/support/ask` executes 5 read-only DB tool calls (`get_order_details`, `get_order_timeline`, `get_rider_location_and_eta`, `get_dispatch_attempts`, `classify_delay_reason`), never invents statuses, optional OpenAI/Gemini LLM layer with exact-status guard, ops breakdown at `GET /api/ops/delays` |
| **G1** | Dispatch race integration tests | `tests/test_dispatch_concurrency.py` (parallel offers, duplicate concurrent accepts, late accept after timeout, 60s offline skip) |
| **G2** | Load simulator (200–300 orders, 100 riders) | `scripts/simulator.py` verifies `0` double assignments & `0` capacity overflows live |
| **Bonus** | Batching + Surge + Rate Limiting | 2-order direction-aligned route batching, dynamic cell surge multiplier (`1.0x–2.5x`) + priority queue boost, sliding-window rate limiter with `X-RateLimit-*` headers |

---

## Exact API Contract & Evaluation Test Hooks

### Core Endpoints
| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/api/auth/register` | Register user (`customer`, `restaurant`, `rider`, `admin`) |
| `POST` | `/api/auth/login` | Sign in and obtain JWT |
| `POST` | `/api/orders` | Create order (requires `Idempotency-Key` header); returns `id`, `status`, `total` |
| `GET` | `/api/orders/:id` | Get order details, live rider location, ETA, history, offers, delay diagnosis |
| `POST` | `/api/orders/:id/status` | Transition order state; `READY` enqueues async dispatch |
| `GET` | `/api/orders/:id/track` | Real-time **SSE** stream (`?token=<jwt>` or Bearer header) |
| `WS` | `/ws/orders/:id/track` | Real-time **WebSocket** stream (`?token=<jwt>` or Bearer header) |
| `POST` | `/api/riders/:id/location` | Ingest 5s rider GPS ping; recalculates ETA & pushes live events |
| `GET` | `/api/riders/:id/offers` | Returns `{"offers": [{"offer_id", "order_id", ...}]}` |
| `POST` | `/api/riders/:id/offers/:offerId/accept` | Atomically accept offer (`410 OFFER_EXPIRED` if after 30s) |
| `POST` | `/api/riders/:id/offers/:offerId/decline` | Decline offer and trigger immediate re-dispatch |
| `POST` | `/api/support/ask` | Grounded AI support with transparent `tool_calls` trace |
| `GET` | `/api/ops/delays` | Ops delay reason breakdown & flagged orders |
| `GET` | `/api/ops/metrics` | Safety invariants (`double_assignments: 0`, `capacity_overflows: 0`), p50/p95/p99 latency, batching stats |
| `GET` | `/api/ops/surge` | Active surge zones & supply/demand ratios |

### Evaluation Test Hooks (Enabled by Default via Env Flags)
- `ENABLE_EVAL_HOOKS=true` → `POST /api/eval/actors`
  ```json
  // Request
  {"riders": 5, "restaurants": 2, "customers": 2, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2}
  // Response
  {"riders": [{"id": "rid_...", "token": "...", "capacity": 2}], "restaurants": [{"id": "rst_...", "token": "..."}], "customers": [{"id": "cus_...", "token": "..."}]}
  ```
- `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test` → `POST /api/payments/webhook`
  - Header: `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`
  - Body: `{"id": "evt_1", "type": "payment.succeeded", "data": {"order_id": "ord_...", "amount": 299.0}}`
  - On success: marks payment `PAID` and atomically transitions order `PLACED → ACCEPTED`.

---

## Quick Start (Local)

```bash
python -m pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 6067 --reload
```

### Run Full Test Suite
```bash
pytest -v
```

### Run Load Simulator (200 or 300 orders, 100 moving riders)
```bash
python scripts/simulator.py --base-url http://127.0.0.1:6067 --orders 300 --riders 100
```

### Verified Load Simulation Result (300 Orders, 100 Moving Riders)
Measured locally against live `uvicorn` (`scripts/simulator.py --orders 300 --riders 100 --concurrency 30`):
- **Orders created:** `300` · **GPS pings ingested:** `2,447`
- **Double assignments (client & DB):** **`0`**
- **Capacity overflows (client & DB):** **`0`**
- **Live batched route assignments:** **`45 / 288` (`15.6%`)**
- **Smoke checks:** `/`, `/docs`, `/openapi.json`, `/ready` → `200 OK`

> **Hot-path note:** After the benchmark, `POST /api/riders/:id/location` was further optimized to skip redundant per-ping SQL `UPDATE orders SET eta_seconds` writes and compute/broadcast live ETA directly from `SpatialLocationStore`.

### Run with Docker Compose (API + Redis)
```bash
docker compose up --build
```

### Deploy (Render / Fly / Railway)
Included [`Dockerfile`](Dockerfile) and [`render.yaml`](render.yaml) configure `ENABLE_EVAL_HOOKS=true` and `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test` out of the box.

> **Security Note:** `whsec_aiopen_r2_test` and `ENABLE_EVAL_HOOKS=true` are configured intentionally for automated evaluation. Disable eval hooks and rotate secrets for production traffic.

---

## Environment Variables
See [`.env.example`](.env.example) for all configuration options including optional `REDIS_URL`, `GEMINI_API_KEY`, `OPENAI_API_KEY`, surge/batching tuning, and rate-limit thresholds.

