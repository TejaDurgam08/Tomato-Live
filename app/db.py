"""SQLite WAL database layer with atomic transaction helpers."""

from __future__ import annotations

import contextlib
import json
import sqlite3
import threading
import time
from typing import Any, Iterator

SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 10000;

CREATE TABLE IF NOT EXISTS actors (
    id TEXT PRIMARY KEY,
    role TEXT NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
    name TEXT NOT NULL,
    lat REAL,
    lng REAL,
    capacity INTEGER NOT NULL DEFAULT 2,
    active_orders INTEGER NOT NULL DEFAULT 0 CHECK (active_orders >= 0),
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    restaurant_id TEXT NOT NULL,
    assigned_rider_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
    payment_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (payment_status IN ('PENDING', 'PAID', 'FAILED')),
    items_json TEXT NOT NULL,
    total REAL NOT NULL CHECK (total >= 0),
    pickup_lat REAL NOT NULL,
    pickup_lng REAL NOT NULL,
    dropoff_lat REAL NOT NULL,
    dropoff_lng REAL NOT NULL,
    surge_multiplier REAL NOT NULL DEFAULT 1.0,
    batch_id TEXT,
    cancellation_reason TEXT,
    placed_at REAL NOT NULL,
    accepted_at REAL,
    ready_at REAL,
    assigned_at REAL,
    picked_up_at REAL,
    delivered_at REAL,
    cancelled_at REAL,
    updated_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS idx_orders_rider ON orders(assigned_rider_id);
CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_orders_restaurant ON orders(restaurant_id);

CREATE TABLE IF NOT EXISTS order_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_order_events_order ON order_events(order_id, id);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    idempotency_key TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    order_id TEXT NOT NULL,
    response_json TEXT NOT NULL,
    status_code INTEGER NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (idempotency_key, actor_id)
);

CREATE TABLE IF NOT EXISTS dispatch_offers (
    offer_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    rider_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'ACCEPTED', 'REJECTED', 'EXPIRED', 'SUPERSEDED')),
    distance_km REAL NOT NULL,
    score REAL NOT NULL DEFAULT 0.0,
    batched INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    resolved_at REAL
);

CREATE INDEX IF NOT EXISTS idx_offers_rider_status ON dispatch_offers(rider_id, status, expires_at);
CREATE INDEX IF NOT EXISTS idx_offers_order_status ON dispatch_offers(order_id, status);

CREATE TABLE IF NOT EXISTS payment_events (
    event_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    amount REAL NOT NULL,
    processed_at REAL NOT NULL
);
"""


class Database:
    """Thread-safe SQLite WAL database wrapper with explicit write serialization."""

    def __init__(self, path: str) -> None:
        self.path = path
        self._write_lock = threading.RLock()
        self._conn = sqlite3.connect(
            path,
            timeout=30.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self.init_schema()

    def init_schema(self) -> None:
        with self._write_lock:
            self._conn.executescript(SCHEMA_SQL)

    def close(self) -> None:
        with self._write_lock:
            self._conn.close()

    @contextlib.contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Acquire write lock and run an atomic BEGIN IMMEDIATE transaction."""
        with self._write_lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def fetchone(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        with self._write_lock:
            cur = self._conn.execute(sql, params)
            row = cur.fetchone()
            return dict(row) if row is not None else None

    def fetchall(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        with self._write_lock:
            cur = self._conn.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]

    def record_order_event(
        self,
        conn: sqlite3.Connection,
        order_id: str,
        event_type: str,
        payload: dict[str, Any],
        now: float | None = None,
    ) -> None:
        conn.execute(
            """
            INSERT INTO order_events (order_id, event_type, payload_json, created_at)
            VALUES (?, ?, ?, ?)
            """,
            (order_id, event_type, json.dumps(payload), now or time.time()),
        )
