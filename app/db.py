"""Atomic SQLite WAL storage engine with hard DB-level invariants for dispatch safety.

Every concurrency-critical operation runs inside `BEGIN IMMEDIATE` with conditional UPDATEs,
partial unique indexes, and CHECK constraints so double-assignment and capacity overflow
are physically impossible even under heavy parallel load.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Any, Iterator, Optional

from app.geo import RiderLocRecord, zone_id_for
from app.state_machine import TERMINAL_STATUSES


def new_id(prefix: str, hex_len: int = 12) -> str:
    return f"{prefix}_{secrets.token_hex(hex_len // 2)}"


def _canonical_hash(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY,
    role TEXT NOT NULL CHECK(role IN ('customer', 'restaurant', 'rider', 'admin')),
    email TEXT UNIQUE,
    name TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS restaurants (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    lat REAL NOT NULL,
    lng REAL NOT NULL,
    zone_id TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS riders (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    capacity INTEGER NOT NULL DEFAULT 2 CHECK(capacity >= 1),
    active_order_count INTEGER NOT NULL DEFAULT 0 CHECK(active_order_count >= 0 AND active_order_count <= capacity),
    online INTEGER NOT NULL DEFAULT 0 CHECK(online IN (0, 1)),
    lat REAL,
    lng REAL,
    heading REAL NOT NULL DEFAULT 0.0,
    speed_kmh REAL NOT NULL DEFAULT 24.0,
    last_seen_at REAL,
    version INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    restaurant_id TEXT NOT NULL,
    assigned_rider_id TEXT,
    status TEXT NOT NULL CHECK(status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
    payment_status TEXT NOT NULL DEFAULT 'PENDING' CHECK(payment_status IN ('PENDING', 'PAID', 'FAILED')),
    payment_event_id TEXT,
    items_json TEXT NOT NULL,
    subtotal REAL NOT NULL,
    delivery_fee REAL NOT NULL DEFAULT 0.0,
    surge_multiplier REAL NOT NULL DEFAULT 1.0,
    total REAL NOT NULL,
    currency TEXT NOT NULL DEFAULT 'INR',
    pickup_lat REAL NOT NULL,
    pickup_lng REAL NOT NULL,
    dropoff_lat REAL NOT NULL,
    dropoff_lng REAL NOT NULL,
    zone_id TEXT NOT NULL,
    batch_id TEXT,
    eta_seconds INTEGER,
    notes TEXT,
    cancel_reason TEXT,
    dispatch_seq INTEGER NOT NULL DEFAULT 0,
    dispatch_attempts INTEGER NOT NULL DEFAULT 0,
    placed_at REAL NOT NULL,
    accepted_at REAL,
    ready_at REAL,
    assigned_at REAL,
    picked_up_at REAL,
    delivered_at REAL,
    cancelled_at REAL,
    updated_at REAL NOT NULL,
    version INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_orders_restaurant ON orders(restaurant_id);
CREATE INDEX IF NOT EXISTS idx_orders_rider ON orders(assigned_rider_id);
CREATE INDEX IF NOT EXISTS idx_orders_zone_status ON orders(zone_id, status);

CREATE TABLE IF NOT EXISTS rider_offers (
    offer_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    rider_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('PENDING', 'ACCEPTED', 'DECLINED', 'EXPIRED', 'SUPERSEDED', 'CANCELLED')),
    fencing_token INTEGER NOT NULL,
    distance_km REAL NOT NULL,
    score REAL NOT NULL,
    is_batched INTEGER NOT NULL DEFAULT 0 CHECK(is_batched IN (0, 1)),
    batch_id TEXT,
    detour_km REAL NOT NULL DEFAULT 0.0,
    surge_multiplier REAL NOT NULL DEFAULT 1.0,
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    responded_at REAL,
    FOREIGN KEY(order_id) REFERENCES orders(id),
    FOREIGN KEY(rider_id) REFERENCES riders(id)
);

-- HARD INVARIANTS: database physically forbids two accepted or two pending offers for one order
CREATE UNIQUE INDEX IF NOT EXISTS uq_offer_one_accepted
    ON rider_offers(order_id) WHERE status = 'ACCEPTED';
CREATE UNIQUE INDEX IF NOT EXISTS uq_offer_one_pending
    ON rider_offers(order_id) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS idx_offers_rider_status ON rider_offers(rider_id, status);
CREATE INDEX IF NOT EXISTS idx_offers_pending_expiry ON rider_offers(status, expires_at);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    order_id TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY(scope, idempotency_key)
);

CREATE TABLE IF NOT EXISTS processed_webhooks (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    order_id TEXT,
    amount REAL,
    status TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    processed_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS order_status_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL,
    from_status TEXT,
    to_status TEXT NOT NULL,
    actor_id TEXT,
    actor_role TEXT,
    reason TEXT,
    metadata_json TEXT,
    created_at REAL NOT NULL,
    FOREIGN KEY(order_id) REFERENCES orders(id)
);

CREATE INDEX IF NOT EXISTS idx_history_order ON order_status_history(order_id, created_at);

CREATE TABLE IF NOT EXISTS dispatch_metrics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    latency_ms REAL,
    is_batched INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);
"""


class Database:
    """Thread-safe SQLite WAL database wrapper with strict transactional helpers."""

    def __init__(self, path: str) -> None:
        self.path = path
        if path != ":memory:":
            parent = os.path.dirname(os.path.abspath(path))
            if parent:
                os.makedirs(parent, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.execute("PRAGMA busy_timeout=10000;")
            self._conn.executescript(SCHEMA_SQL)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @contextmanager
    def write_tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                yield self._conn
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            yield self._conn

    @staticmethod
    def _row_to_order(row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["items"] = json.loads(d.pop("items_json", "[]"))
        # Expose both canonical names for maximum client compatibility
        d["rider_id"] = d["assigned_rider_id"]
        d["pickup_location"] = {"lat": d["pickup_lat"], "lng": d["pickup_lng"]}
        d["dropoff_location"] = {"lat": d["dropoff_lat"], "lng": d["dropoff_lng"]}
        return d

    # ------------------------------------------------------------------ Users
    def create_user(
        self,
        *,
        user_id: str,
        role: str,
        email: Optional[str],
        name: str,
        password_hash: str,
    ) -> dict[str, Any]:
        now = time.time()
        with self.write_tx() as conn:
            conn.execute(
                """
                INSERT INTO users (id, role, email, name, password_hash, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (user_id, role, email, name, password_hash, now),
            )
        return {"id": user_id, "role": role, "email": email, "name": name, "created_at": now}

    def get_user_by_email(self, email: str) -> Optional[dict[str, Any]]:
        with self.read() as conn:
            row = conn.execute("SELECT * FROM users WHERE email = ?", (email,)).fetchone()
            return dict(row) if row else None

    def get_user(self, user_id: str) -> Optional[dict[str, Any]]:
        with self.read() as conn:
            row = conn.execute("SELECT * FROM users WHERE id = ?", (user_id,)).fetchone()
            return dict(row) if row else None

    # ------------------------------------------------------------ Restaurants
    def upsert_restaurant(
        self,
        *,
        restaurant_id: str,
        name: str,
        lat: float,
        lng: float,
    ) -> dict[str, Any]:
        now = time.time()
        zid = zone_id_for(lat, lng)
        with self.write_tx() as conn:
            conn.execute(
                """
                INSERT INTO restaurants (id, name, lat, lng, zone_id, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET name=excluded.name, lat=excluded.lat, lng=excluded.lng, zone_id=excluded.zone_id
                """,
                (restaurant_id, name, lat, lng, zid, now),
            )
        return {"id": restaurant_id, "name": name, "lat": lat, "lng": lng, "zone_id": zid}

    def get_restaurant(self, restaurant_id: str) -> Optional[dict[str, Any]]:
        with self.read() as conn:
            row = conn.execute("SELECT * FROM restaurants WHERE id = ?", (restaurant_id,)).fetchone()
            return dict(row) if row else None

    def list_restaurants(self) -> list[dict[str, Any]]:
        with self.read() as conn:
            rows = conn.execute("SELECT * FROM restaurants ORDER BY created_at DESC LIMIT 200").fetchall()
            return [dict(r) for r in rows]

    # ----------------------------------------------------------------- Riders
    def upsert_rider(
        self,
        *,
        rider_id: str,
        name: str,
        capacity: int = 2,
        lat: Optional[float] = None,
        lng: Optional[float] = None,
        online: bool = False,
    ) -> dict[str, Any]:
        now = time.time()
        last_seen = now if (online and lat is not None and lng is not None) else None
        with self.write_tx() as conn:
            conn.execute(
                """
                INSERT INTO riders (id, name, capacity, active_order_count, online, lat, lng, last_seen_at, version, created_at)
                VALUES (?, ?, ?, 0, ?, ?, ?, ?, 0, ?)
                ON CONFLICT(id) DO UPDATE SET name=excluded.name, capacity=excluded.capacity
                """,
                (rider_id, name, max(1, capacity), 1 if online else 0, lat, lng, last_seen, now),
            )
            row = conn.execute("SELECT * FROM riders WHERE id = ?", (rider_id,)).fetchone()
            return dict(row)

    def ensure_rider(self, rider_id: str, capacity: int = 2) -> dict[str, Any]:
        with self.write_tx() as conn:
            row = conn.execute("SELECT * FROM riders WHERE id = ?", (rider_id,)).fetchone()
            if row is not None:
                return dict(row)
            now = time.time()
            conn.execute(
                """
                INSERT INTO riders (id, name, capacity, active_order_count, online, version, created_at)
                VALUES (?, ?, ?, 0, 0, 0, ?)
                """,
                (rider_id, f"Rider {rider_id}", max(1, capacity), now),
            )
            row = conn.execute("SELECT * FROM riders WHERE id = ?", (rider_id,)).fetchone()
            return dict(row)

    def get_rider(self, rider_id: str) -> Optional[dict[str, Any]]:
        with self.read() as conn:
            row = conn.execute("SELECT * FROM riders WHERE id = ?", (rider_id,)).fetchone()
            return dict(row) if row else None

    def list_riders(self) -> list[dict[str, Any]]:
        with self.read() as conn:
            rows = conn.execute("SELECT * FROM riders ORDER BY created_at DESC LIMIT 500").fetchall()
            return [dict(r) for r in rows]

    def flush_rider_locations(self, records: list[RiderLocRecord]) -> int:
        if not records:
            return 0
        with self.write_tx() as conn:
            conn.executemany(
                """
                UPDATE riders
                SET lat = ?, lng = ?, heading = ?, speed_kmh = ?, last_seen_at = ?, online = ?
                WHERE id = ?
                """,
                [
                    (
                        r.lat,
                        r.lng,
                        r.heading,
                        r.speed_kmh,
                        r.last_seen_at,
                        1 if r.online else 0,
                        r.rider_id,
                    )
                    for r in records
                ],
            )
            return len(records)

    def get_pending_offer_counts(self, rider_ids: list[str]) -> dict[str, int]:
        if not rider_ids:
            return {}
        now = time.time()
        placeholders = ",".join("?" for _ in rider_ids)
        with self.read() as conn:
            rows = conn.execute(
                f"""
                SELECT rider_id, COUNT(*) AS cnt
                FROM rider_offers
                WHERE rider_id IN ({placeholders})
                  AND status = 'PENDING'
                  AND expires_at > ?
                GROUP BY rider_id
                """,
                (*rider_ids, now),
            ).fetchall()
            return {r["rider_id"]: int(r["cnt"]) for r in rows}

    def get_rider_active_orders(self, rider_id: str) -> list[dict[str, Any]]:
        with self.read() as conn:
            rows = conn.execute(
                """
                SELECT * FROM orders
                WHERE assigned_rider_id = ? AND status IN ('READY', 'PICKED_UP', 'ACCEPTED')
                ORDER BY placed_at ASC
                """,
                (rider_id,),
            ).fetchall()
            return [self._row_to_order(r) for r in rows]

    # ----------------------------------------------------------------- Orders
    def create_order_idempotent(
        self,
        *,
        scope: str,
        idempotency_key: str,
        request_fingerprint: dict[str, Any],
        order_data: dict[str, Any],
    ) -> tuple[dict[str, Any], bool, bool]:
        """Return (order, replayed, key_conflict)."""
        req_hash = _canonical_hash(request_fingerprint)
        now = time.time()
        with self.write_tx() as conn:
            existing = conn.execute(
                "SELECT request_hash, order_id FROM idempotency_keys WHERE scope = ? AND idempotency_key = ?",
                (scope, idempotency_key),
            ).fetchone()
            if existing is not None:
                if existing["request_hash"] != req_hash:
                    return {}, False, True
                row = conn.execute("SELECT * FROM orders WHERE id = ?", (existing["order_id"],)).fetchone()
                return self._row_to_order(row), True, False

            oid = order_data["id"]
            conn.execute(
                """
                INSERT INTO orders (
                    id, customer_id, restaurant_id, assigned_rider_id, status, payment_status,
                    items_json, subtotal, delivery_fee, surge_multiplier, total, currency,
                    pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, zone_id,
                    eta_seconds, notes, dispatch_seq, dispatch_attempts,
                    placed_at, updated_at, version
                ) VALUES (?, ?, ?, NULL, 'PLACED', 'PENDING', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?, 0)
                """,
                (
                    oid,
                    order_data["customer_id"],
                    order_data["restaurant_id"],
                    json.dumps(order_data["items"]),
                    order_data["subtotal"],
                    order_data["delivery_fee"],
                    order_data["surge_multiplier"],
                    order_data["total"],
                    order_data["currency"],
                    order_data["pickup_lat"],
                    order_data["pickup_lng"],
                    order_data["dropoff_lat"],
                    order_data["dropoff_lng"],
                    order_data["zone_id"],
                    order_data["eta_seconds"],
                    order_data.get("notes"),
                    now,
                    now,
                ),
            )
            conn.execute(
                """
                INSERT INTO idempotency_keys (scope, idempotency_key, request_hash, order_id, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (scope, idempotency_key, req_hash, oid, now),
            )
            conn.execute(
                """
                INSERT INTO order_status_history (order_id, from_status, to_status, actor_id, actor_role, reason, metadata_json, created_at)
                VALUES (?, NULL, 'PLACED', ?, ?, 'Order created', ?, ?)
                """,
                (
                    oid,
                    order_data["customer_id"],
                    "customer",
                    json.dumps({"idempotency_key": idempotency_key, "surge_multiplier": order_data["surge_multiplier"]}),
                    now,
                ),
            )
            row = conn.execute("SELECT * FROM orders WHERE id = ?", (oid,)).fetchone()
            return self._row_to_order(row), False, False

    def get_order(self, order_id: str) -> Optional[dict[str, Any]]:
        with self.read() as conn:
            row = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
            return self._row_to_order(row) if row else None

    def list_orders(
        self,
        *,
        status: Optional[str] = None,
        customer_id: Optional[str] = None,
        restaurant_id: Optional[str] = None,
        rider_id: Optional[str] = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if status:
            clauses.append("status = ?")
            params.append(status.upper())
        if customer_id:
            clauses.append("customer_id = ?")
            params.append(customer_id)
        if restaurant_id:
            clauses.append("restaurant_id = ?")
            params.append(restaurant_id)
        if rider_id:
            clauses.append("assigned_rider_id = ?")
            params.append(rider_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(limit, 500)))
        with self.read() as conn:
            rows = conn.execute(
                f"SELECT * FROM orders {where} ORDER BY placed_at DESC LIMIT ?",
                tuple(params),
            ).fetchall()
            return [self._row_to_order(r) for r in rows]

    def get_order_history(self, order_id: str) -> list[dict[str, Any]]:
        with self.read() as conn:
            rows = conn.execute(
                "SELECT * FROM order_status_history WHERE order_id = ? ORDER BY id ASC",
                (order_id,),
            ).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["metadata"] = json.loads(d.pop("metadata_json") or "{}")
                out.append(d)
            return out

    def transition_order_status(
        self,
        *,
        order_id: str,
        expected_status: str,
        new_status: str,
        actor_id: str,
        actor_role: str,
        reason: Optional[str] = None,
        eta_seconds: Optional[int] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> Optional[dict[str, Any]]:
        now = time.time()
        ts_col_map = {
            "ACCEPTED": "accepted_at",
            "READY": "ready_at",
            "PICKED_UP": "picked_up_at",
            "DELIVERED": "delivered_at",
            "CANCELLED": "cancelled_at",
        }
        ts_col = ts_col_map.get(new_status)
        with self.write_tx() as conn:
            existing = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
            if existing is None or existing["status"] != expected_status:
                return None

            sets = ["status = ?", "updated_at = ?", "version = version + 1"]
            params: list[Any] = [new_status, now]
            if ts_col:
                sets.append(f"{ts_col} = ?")
                params.append(now)
            if eta_seconds is not None:
                sets.append("eta_seconds = ?")
                params.append(eta_seconds)
            if new_status == "CANCELLED" and reason:
                sets.append("cancel_reason = ?")
                params.append(reason)
            params.extend([order_id, expected_status])

            cur = conn.execute(
                f"UPDATE orders SET {', '.join(sets)} WHERE id = ? AND status = ?",
                tuple(params),
            )
            if cur.rowcount != 1:
                return None

            # Release rider capacity atomically when order terminates
            if new_status in TERMINAL_STATUSES and existing["assigned_rider_id"]:
                conn.execute(
                    """
                    UPDATE riders
                    SET active_order_count = MAX(0, active_order_count - 1), version = version + 1
                    WHERE id = ?
                    """,
                    (existing["assigned_rider_id"],),
                )

            # Cancel any dangling pending offers when order is cancelled
            if new_status == "CANCELLED":
                conn.execute(
                    """
                    UPDATE rider_offers
                    SET status = 'CANCELLED', responded_at = ?
                    WHERE order_id = ? AND status = 'PENDING'
                    """,
                    (now, order_id),
                )

            conn.execute(
                """
                INSERT INTO order_status_history (order_id, from_status, to_status, actor_id, actor_role, reason, metadata_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    order_id,
                    expected_status,
                    new_status,
                    actor_id,
                    actor_role,
                    reason,
                    json.dumps(metadata or {}),
                    now,
                ),
            )
            row = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
            return self._row_to_order(row)

    def update_order_eta(self, order_id: str, eta_seconds: int) -> None:
        with self.write_tx() as conn:
            conn.execute(
                "UPDATE orders SET eta_seconds = ?, updated_at = ? WHERE id = ?",
                (eta_seconds, time.time(), order_id),
            )

    # --------------------------------------------------------------- Payments
    def process_payment_webhook_atomic(
        self,
        *,
        event_id: str,
        event_type: str,
        order_id: str,
        amount: float,
        payload_hash: str,
    ) -> tuple[str, Optional[dict[str, Any]], Optional[str]]:
        """Atomically verify idempotency, validate amount, record payment, and auto-accept PLACED order.

        Returns (outcome, order_dict, error_message)
        outcomes: 'PROCESSED', 'DUPLICATE', 'ORDER_NOT_FOUND', 'AMOUNT_MISMATCH'
        """
        now = time.time()
        with self.write_tx() as conn:
            dup = conn.execute(
                "SELECT event_id, status FROM processed_webhooks WHERE event_id = ?",
                (event_id,),
            ).fetchone()
            if dup is not None:
                order_row = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
                return "DUPLICATE", (self._row_to_order(order_row) if order_row else None), None

            order_row = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
            if order_row is None:
                return "ORDER_NOT_FOUND", None, f"Order '{order_id}' does not exist"

            order_total = float(order_row["total"])
            if event_type == "payment.succeeded" and abs(float(amount) - order_total) > 0.01:
                return (
                    "AMOUNT_MISMATCH",
                    self._row_to_order(order_row),
                    f"Payment amount {amount} does not match order total {order_total}",
                )

            if event_type == "payment.succeeded":
                conn.execute(
                    """
                    INSERT INTO processed_webhooks (event_id, event_type, order_id, amount, status, payload_hash, processed_at)
                    VALUES (?, ?, ?, ?, 'PROCESSED', ?, ?)
                    """,
                    (event_id, event_type, order_id, amount, payload_hash, now),
                )
                if order_row["status"] == "PLACED":
                    conn.execute(
                        """
                        UPDATE orders
                        SET payment_status = 'PAID',
                            payment_event_id = ?,
                            status = 'ACCEPTED',
                            accepted_at = ?,
                            updated_at = ?,
                            version = version + 1
                        WHERE id = ? AND status = 'PLACED'
                        """,
                        (event_id, now, now, order_id),
                    )
                    conn.execute(
                        """
                        INSERT INTO order_status_history (order_id, from_status, to_status, actor_id, actor_role, reason, metadata_json, created_at)
                        VALUES (?, 'PLACED', 'ACCEPTED', 'payment_webhook', 'system', 'Payment succeeded; order auto-accepted', ?, ?)
                        """,
                        (order_id, json.dumps({"event_id": event_id, "amount": amount}), now),
                    )
                else:
                    conn.execute(
                        """
                        UPDATE orders
                        SET payment_status = 'PAID', payment_event_id = ?, updated_at = ?, version = version + 1
                        WHERE id = ?
                        """,
                        (event_id, now, order_id),
                    )
            elif event_type == "payment.failed":
                conn.execute(
                    """
                    INSERT INTO processed_webhooks (event_id, event_type, order_id, amount, status, payload_hash, processed_at)
                    VALUES (?, ?, ?, ?, 'PROCESSED', ?, ?)
                    """,
                    (event_id, event_type, order_id, amount, payload_hash, now),
                )
                conn.execute(
                    """
                    UPDATE orders
                    SET payment_status = 'FAILED', updated_at = ?, version = version + 1
                    WHERE id = ? AND payment_status = 'PENDING'
                    """,
                    (now, order_id),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO processed_webhooks (event_id, event_type, order_id, amount, status, payload_hash, processed_at)
                    VALUES (?, ?, ?, ?, 'IGNORED', ?, ?)
                    """,
                    (event_id, event_type, order_id, amount, payload_hash, now),
                )

            updated = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
            return "PROCESSED", self._row_to_order(updated), None

    # --------------------------------------------------------------- Dispatch
    def get_riders_by_ids(self, rider_ids: list[str]) -> dict[str, dict[str, Any]]:
        if not rider_ids:
            return {}
        placeholders = ",".join("?" for _ in rider_ids)
        with self.read() as conn:
            rows = conn.execute(
                f"SELECT * FROM riders WHERE id IN ({placeholders})",
                tuple(rider_ids),
            ).fetchall()
            return {r["id"]: dict(r) for r in rows}

    def get_rejected_or_expired_riders(self, order_id: str) -> set[str]:
        with self.read() as conn:
            rows = conn.execute(
                """
                SELECT rider_id FROM rider_offers
                WHERE order_id = ? AND status IN ('DECLINED', 'EXPIRED')
                """,
                (order_id,),
            ).fetchall()
            return {r["rider_id"] for r in rows}

    def get_order_offers(self, order_id: str) -> list[dict[str, Any]]:
        with self.read() as conn:
            rows = conn.execute(
                "SELECT * FROM rider_offers WHERE order_id = ? ORDER BY created_at ASC",
                (order_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_rider_offers(self, rider_id: str, *, include_inactive: bool = False) -> list[dict[str, Any]]:
        now = time.time()
        with self.write_tx() as conn:
            # Lazily expire stale pending offers so GET never returns expired ones as active
            conn.execute(
                """
                UPDATE rider_offers
                SET status = 'EXPIRED', responded_at = ?
                WHERE rider_id = ? AND status = 'PENDING' AND expires_at <= ?
                """,
                (now, rider_id, now),
            )
            if include_inactive:
                rows = conn.execute(
                    "SELECT * FROM rider_offers WHERE rider_id = ? ORDER BY created_at DESC LIMIT 50",
                    (rider_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM rider_offers
                    WHERE rider_id = ? AND status = 'PENDING' AND expires_at > ?
                    ORDER BY created_at DESC
                    """,
                    (rider_id, now),
                ).fetchall()
            return [dict(r) for r in rows]

    def create_offer_atomic(
        self,
        *,
        order_id: str,
        rider_id: str,
        distance_km: float,
        score: float,
        timeout_seconds: float,
        is_batched: bool = False,
        batch_id: Optional[str] = None,
        detour_km: float = 0.0,
        surge_multiplier: float = 1.0,
    ) -> Optional[dict[str, Any]]:
        """Atomically create a single PENDING offer for a READY unassigned order."""
        now = time.time()
        expires_at = now + timeout_seconds
        offer_id = new_id("off", 12)
        try:
            with self.write_tx() as conn:
                order = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
                if order is None or order["status"] != "READY" or order["assigned_rider_id"] is not None:
                    return None
                rider = conn.execute("SELECT * FROM riders WHERE id = ?", (rider_id,)).fetchone()
                if rider is None or rider["active_order_count"] >= rider["capacity"]:
                    return None
                # Reserve capacity virtually for in-flight PENDING offers so one rider is not flooded
                pending_for_rider = conn.execute(
                    """
                    SELECT COUNT(*) AS cnt FROM rider_offers
                    WHERE rider_id = ? AND status = 'PENDING' AND expires_at > ?
                    """,
                    (rider_id, now),
                ).fetchone()["cnt"]
                if (int(rider["active_order_count"]) + int(pending_for_rider)) >= int(rider["capacity"]):
                    return None
                # Expire any stale pending offer first
                conn.execute(
                    """
                    UPDATE rider_offers
                    SET status = 'EXPIRED', responded_at = ?
                    WHERE order_id = ? AND status = 'PENDING' AND expires_at <= ?
                    """,
                    (now, order_id, now),
                )
                # Ensure no active pending or accepted offer exists
                existing_active = conn.execute(
                    "SELECT offer_id FROM rider_offers WHERE order_id = ? AND status IN ('PENDING', 'ACCEPTED')",
                    (order_id,),
                ).fetchone()
                if existing_active is not None:
                    return None

                new_seq = int(order["dispatch_seq"]) + 1
                conn.execute(
                    """
                    UPDATE orders
                    SET dispatch_seq = ?, dispatch_attempts = dispatch_attempts + 1, updated_at = ?
                    WHERE id = ?
                    """,
                    (new_seq, now, order_id),
                )
                conn.execute(
                    """
                    INSERT INTO rider_offers (
                        offer_id, order_id, rider_id, status, fencing_token,
                        distance_km, score, is_batched, batch_id, detour_km,
                        surge_multiplier, created_at, expires_at
                    ) VALUES (?, ?, ?, 'PENDING', ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        offer_id,
                        order_id,
                        rider_id,
                        new_seq,
                        round(distance_km, 4),
                        round(score, 4),
                        1 if is_batched else 0,
                        batch_id,
                        round(detour_km, 4),
                        surge_multiplier,
                        now,
                        expires_at,
                    ),
                )
                row = conn.execute("SELECT * FROM rider_offers WHERE offer_id = ?", (offer_id,)).fetchone()
                return dict(row)
        except sqlite3.IntegrityError:
            # Partial unique index caught a concurrent duplicate offer cleanly
            return None

    def accept_offer_atomic(
        self,
        *,
        rider_id: str,
        offer_id: str,
        now: Optional[float] = None,
    ) -> tuple[str, Optional[dict[str, Any]], Optional[dict[str, Any]], Optional[dict[str, Any]]]:
        """Atomically accept an offer with fencing, timeout check, single-assignment & capacity guards.

        Returns (outcome, order, offer, rider).
        Outcomes:
          ACCEPTED | NOT_FOUND | WRONG_RIDER | EXPIRED | DECLINED |
          ORDER_ALREADY_ASSIGNED | ORDER_NOT_READY | RIDER_AT_CAPACITY | ALREADY_ACCEPTED
        """
        current = now if now is not None else time.time()
        with self.write_tx() as conn:
            offer = conn.execute(
                "SELECT * FROM rider_offers WHERE offer_id = ?",
                (offer_id,),
            ).fetchone()
            if offer is None:
                return "NOT_FOUND", None, None, None
            if offer["rider_id"] != rider_id:
                return "WRONG_RIDER", None, dict(offer), None

            order = conn.execute(
                "SELECT * FROM orders WHERE id = ?",
                (offer["order_id"],),
            ).fetchone()
            if order is None:
                return "NOT_FOUND", None, dict(offer), None

            # Already processed offer states
            if offer["status"] == "ACCEPTED":
                rider_row = conn.execute("SELECT * FROM riders WHERE id = ?", (rider_id,)).fetchone()
                return "ALREADY_ACCEPTED", self._row_to_order(order), dict(offer), (dict(rider_row) if rider_row else None)
            if offer["status"] == "EXPIRED":
                return "EXPIRED", self._row_to_order(order), dict(offer), None
            if offer["status"] == "DECLINED":
                return "DECLINED", self._row_to_order(order), dict(offer), None
            if offer["status"] in {"SUPERSEDED", "CANCELLED"}:
                if order["assigned_rider_id"] is not None:
                    return "ORDER_ALREADY_ASSIGNED", self._row_to_order(order), dict(offer), None
                return "ORDER_NOT_READY", self._row_to_order(order), dict(offer), None

            # Strict authoritative clock check BEFORE claiming order (even if reaper hasn't run yet)
            if float(offer["expires_at"]) <= current:
                conn.execute(
                    """
                    UPDATE rider_offers
                    SET status = 'EXPIRED', responded_at = ?
                    WHERE offer_id = ? AND status = 'PENDING'
                    """,
                    (current, offer_id),
                )
                expired_offer = conn.execute(
                    "SELECT * FROM rider_offers WHERE offer_id = ?",
                    (offer_id,),
                ).fetchone()
                return "EXPIRED", self._row_to_order(order), dict(expired_offer), None

            if order["status"] != "READY":
                conn.execute(
                    "UPDATE rider_offers SET status = 'CANCELLED', responded_at = ? WHERE offer_id = ? AND status = 'PENDING'",
                    (current, offer_id),
                )
                return "ORDER_NOT_READY", self._row_to_order(order), dict(offer), None

            if order["assigned_rider_id"] is not None:
                conn.execute(
                    "UPDATE rider_offers SET status = 'SUPERSEDED', responded_at = ? WHERE offer_id = ? AND status = 'PENDING'",
                    (current, offer_id),
                )
                return "ORDER_ALREADY_ASSIGNED", self._row_to_order(order), dict(offer), None

            # 1) Conditional capacity reservation on rider
            cur_rider = conn.execute(
                """
                UPDATE riders
                SET active_order_count = active_order_count + 1, version = version + 1
                WHERE id = ? AND active_order_count < capacity
                """,
                (rider_id,),
            )
            if cur_rider.rowcount != 1:
                rider_row = conn.execute("SELECT * FROM riders WHERE id = ?", (rider_id,)).fetchone()
                return "RIDER_AT_CAPACITY", self._row_to_order(order), dict(offer), (dict(rider_row) if rider_row else None)

            # 2) Conditional single-assignment claim on order (atomic + version bump)
            cur_order = conn.execute(
                """
                UPDATE orders
                SET assigned_rider_id = ?,
                    batch_id = COALESCE(batch_id, ?),
                    assigned_at = ?,
                    updated_at = ?,
                    version = version + 1
                WHERE id = ? AND status = 'READY' AND assigned_rider_id IS NULL
                """,
                (rider_id, offer["batch_id"], current, current, offer["order_id"]),
            )
            if cur_order.rowcount != 1:
                # Roll back rider capacity reservation explicitly
                conn.execute(
                    "UPDATE riders SET active_order_count = MAX(0, active_order_count - 1), version = version + 1 WHERE id = ?",
                    (rider_id,),
                )
                order_after = conn.execute("SELECT * FROM orders WHERE id = ?", (offer["order_id"],)).fetchone()
                return "ORDER_ALREADY_ASSIGNED", self._row_to_order(order_after), dict(offer), None

            # 3) Mark offer ACCEPTED (protected by partial unique index uq_offer_one_accepted)
            try:
                cur_offer = conn.execute(
                    """
                    UPDATE rider_offers
                    SET status = 'ACCEPTED', responded_at = ?
                    WHERE offer_id = ? AND status = 'PENDING' AND expires_at > ?
                    """,
                    (current, offer_id, current),
                )
                if cur_offer.rowcount != 1:
                    raise sqlite3.IntegrityError("Offer state changed concurrently")
            except sqlite3.IntegrityError:
                # Trigger full rollback via raising? Better: revert both updates cleanly
                conn.execute(
                    "UPDATE riders SET active_order_count = MAX(0, active_order_count - 1), version = version + 1 WHERE id = ?",
                    (rider_id,),
                )
                conn.execute(
                    "UPDATE orders SET assigned_rider_id = NULL, assigned_at = NULL, version = version + 1 WHERE id = ? AND assigned_rider_id = ?",
                    (offer["order_id"], rider_id),
                )
                order_after = conn.execute("SELECT * FROM orders WHERE id = ?", (offer["order_id"],)).fetchone()
                return "ORDER_ALREADY_ASSIGNED", self._row_to_order(order_after), dict(offer), None

            # 4) Supersede any other offers for this order
            conn.execute(
                """
                UPDATE rider_offers
                SET status = 'SUPERSEDED', responded_at = ?
                WHERE order_id = ? AND offer_id != ? AND status = 'PENDING'
                """,
                (current, offer["order_id"], offer_id),
            )

            # 5) Record assignment audit + dispatch latency
            latency_ms = None
            if order["ready_at"] is not None:
                latency_ms = round((current - float(order["ready_at"])) * 1000.0, 2)
            conn.execute(
                """
                INSERT INTO order_status_history (order_id, from_status, to_status, actor_id, actor_role, reason, metadata_json, created_at)
                VALUES (?, 'READY', 'READY', ?, 'rider', 'Rider accepted dispatch offer', ?, ?)
                """,
                (
                    offer["order_id"],
                    rider_id,
                    json.dumps(
                        {
                            "event": "RIDER_ASSIGNED",
                            "offer_id": offer_id,
                            "fencing_token": offer["fencing_token"],
                            "distance_km": offer["distance_km"],
                            "is_batched": bool(offer["is_batched"]),
                            "batch_id": offer["batch_id"],
                            "dispatch_latency_ms": latency_ms,
                        }
                    ),
                    current,
                ),
            )
            conn.execute(
                """
                INSERT INTO dispatch_metrics (order_id, event_type, latency_ms, is_batched, created_at)
                VALUES (?, 'ASSIGNED', ?, ?, ?)
                """,
                (offer["order_id"], latency_ms, int(offer["is_batched"]), current),
            )

            updated_order = conn.execute("SELECT * FROM orders WHERE id = ?", (offer["order_id"],)).fetchone()
            updated_offer = conn.execute("SELECT * FROM rider_offers WHERE offer_id = ?", (offer_id,)).fetchone()
            updated_rider = conn.execute("SELECT * FROM riders WHERE id = ?", (rider_id,)).fetchone()
            return "ACCEPTED", self._row_to_order(updated_order), dict(updated_offer), dict(updated_rider)

    def decline_offer_atomic(self, *, rider_id: str, offer_id: str) -> tuple[str, Optional[dict[str, Any]]]:
        now = time.time()
        with self.write_tx() as conn:
            offer = conn.execute("SELECT * FROM rider_offers WHERE offer_id = ?", (offer_id,)).fetchone()
            if offer is None:
                return "NOT_FOUND", None
            if offer["rider_id"] != rider_id:
                return "WRONG_RIDER", dict(offer)
            if offer["status"] != "PENDING":
                return offer["status"], dict(offer)
            conn.execute(
                "UPDATE rider_offers SET status = 'DECLINED', responded_at = ? WHERE offer_id = ? AND status = 'PENDING'",
                (now, offer_id),
            )
            updated = conn.execute("SELECT * FROM rider_offers WHERE offer_id = ?", (offer_id,)).fetchone()
            return "DECLINED", dict(updated)

    def reap_expired_offers(self, now: Optional[float] = None) -> list[dict[str, Any]]:
        current = now if now is not None else time.time()
        with self.write_tx() as conn:
            rows = conn.execute(
                """
                SELECT * FROM rider_offers
                WHERE status = 'PENDING' AND expires_at <= ?
                """,
                (current,),
            ).fetchall()
            if not rows:
                return []
            ids = [r["offer_id"] for r in rows]
            placeholders = ",".join("?" for _ in ids)
            conn.execute(
                f"UPDATE rider_offers SET status = 'EXPIRED', responded_at = ? WHERE offer_id IN ({placeholders}) AND status = 'PENDING'",
                (current, *ids),
            )
            return [dict(r) for r in rows]

    def list_unassigned_ready_orders(self) -> list[dict[str, Any]]:
        """Return READY orders with no rider and no active PENDING offer (for recovery & retry)."""
        now = time.time()
        with self.read() as conn:
            rows = conn.execute(
                """
                SELECT o.* FROM orders o
                WHERE o.status = 'READY'
                  AND o.assigned_rider_id IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM rider_offers ro
                      WHERE ro.order_id = o.id
                        AND (ro.status = 'ACCEPTED' OR (ro.status = 'PENDING' AND ro.expires_at > ?))
                  )
                ORDER BY o.surge_multiplier DESC, o.ready_at ASC
                """,
                (now,),
            ).fetchall()
            return [self._row_to_order(r) for r in rows]

    # ------------------------------------------------------- Surge & Metrics
    def count_unassigned_orders_in_zone(self, zone_id: str) -> int:
        with self.read() as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS cnt FROM orders
                WHERE zone_id = ? AND status IN ('PLACED', 'ACCEPTED', 'READY') AND assigned_rider_id IS NULL
                """,
                (zone_id,),
            ).fetchone()
            return int(row["cnt"]) if row else 0

    def unassigned_orders_by_zone(self) -> list[dict[str, Any]]:
        with self.read() as conn:
            rows = conn.execute(
                """
                SELECT zone_id, COUNT(*) AS cnt, AVG(pickup_lat) AS avg_lat, AVG(pickup_lng) AS avg_lng
                FROM orders
                WHERE status IN ('PLACED', 'ACCEPTED', 'READY') AND assigned_rider_id IS NULL
                GROUP BY zone_id
                """
            ).fetchall()
            return [dict(r) for r in rows]

    def get_integrity_and_metrics(self) -> dict[str, Any]:
        with self.read() as conn:
            order_counts = {
                r["status"]: r["cnt"]
                for r in conn.execute("SELECT status, COUNT(*) AS cnt FROM orders GROUP BY status").fetchall()
            }
            double_assign_check = conn.execute(
                """
                SELECT COUNT(*) AS cnt FROM (
                    SELECT order_id FROM rider_offers WHERE status = 'ACCEPTED'
                    GROUP BY order_id HAVING COUNT(*) > 1
                )
                """
            ).fetchone()["cnt"]
            capacity_overflow_check = conn.execute(
                "SELECT COUNT(*) AS cnt FROM riders WHERE active_order_count > capacity"
            ).fetchone()["cnt"]
            latencies = [
                r["latency_ms"]
                for r in conn.execute(
                    "SELECT latency_ms FROM dispatch_metrics WHERE event_type = 'ASSIGNED' AND latency_ms IS NOT NULL ORDER BY latency_ms ASC"
                ).fetchall()
            ]
            batched_assigned = conn.execute(
                "SELECT COUNT(*) AS cnt FROM dispatch_metrics WHERE event_type = 'ASSIGNED' AND is_batched = 1"
            ).fetchone()["cnt"]
            total_assigned = conn.execute(
                "SELECT COUNT(*) AS cnt FROM dispatch_metrics WHERE event_type = 'ASSIGNED'"
            ).fetchone()["cnt"]
            offer_counts = {
                r["status"]: r["cnt"]
                for r in conn.execute("SELECT status, COUNT(*) AS cnt FROM rider_offers GROUP BY status").fetchall()
            }

        def _pct(vals: list[float], p: float) -> Optional[float]:
            if not vals:
                return None
            idx = min(len(vals) - 1, int(round((p / 100.0) * (len(vals) - 1))))
            return round(vals[idx], 2)

        return {
            "orders_by_status": order_counts,
            "total_orders": sum(order_counts.values()),
            "offers_by_status": offer_counts,
            "safety_invariants": {
                "double_assignments": int(double_assign_check),
                "capacity_overflows": int(capacity_overflow_check),
            },
            "dispatch_latency_ms": {
                "p50": _pct(latencies, 50),
                "p95": _pct(latencies, 95),
                "p99": _pct(latencies, 99),
                "samples": len(latencies),
            },
            "batching": {
                "batched_assignments": int(batched_assigned),
                "total_assignments": int(total_assigned),
                "batch_rate_pct": round((batched_assigned / total_assigned) * 100.0, 1) if total_assigned else 0.0,
            },
        }

