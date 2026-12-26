# Tomato Live — Architecture & Walkthrough Deep Dive

This document explains the system design, concurrency invariants, and scaling math behind **Tomato Live**, structured around the three core walkthrough questions.

## System Topology

```mermaid
flowchart LR
    C[Customer / Restaurant / Rider] --> API[FastAPI Order & Location API]
    P[Payment Provider] -->|HMAC-SHA256 Webhook| API
    API -->|Rate Limit + JWT + FSM| DB[(SQLite WAL / Postgres)]
    API -->|O(1) Grid Write| GEO[SpatialLocationStore + Optional Redis GEO]
    API -->|Enqueue READY order| Q[Priority DispatchQueue]
    Q --> W[Async Dispatch Worker Pool]
    W -->|Nearest + Batch + Surge Score| GEO
    W -->|Atomic Offer + Fencing Token| DB
    API -->|Publish GPS + Status + ETA| BUS[EventBus / Optional Redis PubSub]
    BUS --> SSE[SSE & WebSocket Tracking]
    BUS --> UI[Ops Command Center UI]
    API --> AI[Grounded Tool-Calling AI Support]
    AI -->|Read-Only DB Tools| DB
```

---

## Walkthrough Q1: How do you prevent double assignment?

Tomato Live enforces **three independent defense-in-depth layers** so that even under extreme parallel dispatch (or a hypothetical bug in application code), **two riders can never own the same order** and **no rider can ever exceed `capacity`**:

1. **Database-Level Hard Invariants (`app/db.py`)**
   - Partial unique index on `rider_offers`:
     ```sql
     CREATE UNIQUE INDEX uq_offer_one_accepted ON rider_offers(order_id) WHERE status = 'ACCEPTED';
     CREATE UNIQUE INDEX uq_offer_one_pending  ON rider_offers(order_id) WHERE status = 'PENDING';
     ```
   - `CHECK` constraint on `riders`:
     ```sql
     CHECK(active_order_count >= 0 AND active_order_count <= capacity)
     ```
   - The database engine itself physically rejects violating writes.

2. **Single Atomic Transaction with Conditional `UPDATE`s (`accept_offer_atomic`)**
   - Executes inside `BEGIN IMMEDIATE` (equivalent to `SELECT ... FOR UPDATE` in PostgreSQL).
   - Step A: Conditionally reserve rider capacity:
     `UPDATE riders SET active_order_count = active_order_count + 1 WHERE id = ? AND active_order_count < capacity`
   - Step B: Conditionally claim the order:
     `UPDATE orders SET assigned_rider_id = ?, version = version + 1 WHERE id = ? AND status = 'READY' AND assigned_rider_id IS NULL`
   - Step C: Mark offer `ACCEPTED` strictly while `status = 'PENDING' AND expires_at > now`, then supersede any other offers.
   - If *any* step returns `rowcount != 1`, the prior mutations roll back cleanly — zero partial state, zero leaked capacity.

3. **Monotonic Fencing Token (`dispatch_seq`) + Async Queue Deduplication**
   - Each dispatch attempt increments `orders.dispatch_seq` on the offer (`fencing_token`).
   - Duplicate queue events are ignored both in-memory (`_inflight`) and by `uq_offer_one_pending`.
   - Terminal order transitions (`DELIVERED` / `CANCELLED`) atomically decrement `riders.active_order_count = MAX(0, active_order_count - 1)` inside the same transaction so capacity never drifts.

---

## Walkthrough Q2: What happens when a rider accepts after the 30-second timeout?

We **never** rely solely on a background sweep timer to stop stale accepts:

1. **Authoritative Server Clock Check inside the Accept Transaction**
   - Inside `accept_offer_atomic`, before touching the order or rider capacity, we compare `offer.expires_at <= server_now` (UTC epoch seconds; client timestamps are never trusted).
2. **Lazy Expiry + Immediate Re-Dispatch**
   - Even if a rider submits `/accept` at `t = 30.001s` before the reaper tick runs:
     - The offer is atomically marked `EXPIRED`.
     - `worker.stale_accept_rejections` increments (visible on `/api/ops/metrics`).
     - The order is **immediately re-enqueued** onto `DispatchQueue` so the next nearest rider receives an offer with zero extra delay.
     - Rider A receives **`410 Gone`** with error code `OFFER_EXPIRED`, `expired_at`, and `server_time`.
3. **Already Reassigned Case**
   - If the reaper already expired Rider A's offer and offered/assigned Rider B, Rider A receives `410 OFFER_EXPIRED` (or `409 ORDER_ALREADY_ASSIGNED`), and Rider B's offer/assignment is completely untouched.

---

## Walkthrough Q3: How do location writes scale?

### Back-of-the-Envelope Math (50,000 orders/day in one city)
- **50,000 orders/day** ≈ 0.58 avg orders/sec; dinner peak (6x) ≈ **~3.5–15 orders/sec**.
- **2,000–5,000 active riders** pinging GPS every **5 seconds** → **400–1,000 writes/sec** sustained (bursty up to ~3,000/sec).

### Write & Query Optimizations (`app/geo.py`)
1. **O(1) Hot Spatial Grid (RAM / Optional Redis GEO)**
   - Every ping hashes `(lat, lng)` into a ~550m × 550m grid cell (`cell_deg = 0.005`) and updates dictionaries in O(1) — zero full-table SQL scans and zero write lock contention on the HTTP path.
   - When `REDIS_URL` is configured, writes are pipelined to Redis `GEOADD tomato:riders:geo` + `ZADD tomato:riders:heartbeat`.
2. **Write Coalescing to Durable Storage**
   - Dirty rider records are coalesced in a dict (`_dirty[rider_id] = latest_rec`). If a rider pings twice before a flush, only the newest coordinate hits disk.
   - A background flusher persists all dirty riders once per second in **one batched `executemany` SQL transaction** (and flushes cleanly on shutdown).
3. **Dual Offline Detection (60s silent TTL)**
   - **Lazy filter:** `find_nearby()` checks `now - last_seen_at <= 60.0` at query time so a rider silent for 60.001s is immediately skipped even before the next reaper sweep.
   - **Active reaper:** Periodically marks stale riders offline, removes them from spatial cells / Redis GEO, and broadcasts `riders_offline` to ops.
4. **Horizontal Scaling Path**
   - Shard ingestion behind a stateless API layer keyed by `rider_id` / city zone using Redis Cluster GEO keys.
   - Scale SSE/WebSocket gateways horizontally via Redis Pub/Sub (`tomato:order:<id>`).
   - Archive sampled historical trajectories asynchronously to TimescaleDB / S3 Parquet for ETA ML training.

---

## Bonus Features Design

- **Route Batching (2 orders / 1 rider):** When an order becomes `READY`, `DispatchWorker._evaluate_batch_candidate()` evaluates riders carrying 1 order with remaining capacity, checking pickup detour (`<= 1.5 km`), dropoff detour (`<= 2.5 km`), and delivery-vector cosine similarity (`>= 0.25`). Compatible matches receive a batched offer (`is_batched: true`, shared `batch_id`, score bonus) protected by the exact same atomic capacity guard.
- **Surge-Aware Assignment:** `SurgeEngine` computes live cell demand/supply ratios, clamps multipliers smoothly to `[1.0x, 2.5x]`, prioritizes higher-surge orders in the `asyncio.PriorityQueue`, and widens dispatch radius slightly during surges.
- **Sliding-Window Rate Limiting:** Async-safe per-IP & per-route sliding window limiter emitting `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`, and `Retry-After` headers with the unified `429 RATE_LIMITED` error format.

