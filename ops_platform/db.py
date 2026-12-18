"""Unified SQLite WAL database manager and shared schema for ops-lakehouse-platform.

Consolidates all five platform domains into ONE SQLite WAL database (`ops_platform.db`):
1. Auth & RBAC: `users`, `refresh_tokens`, `revoked_jtis`, `audit_logs`
2. Telemetry & Alerts: `telemetry_events`, `alerts`
3. Orders & Transactional Outbox: `orders`, `order_history`, `outbox_events`, `inbox_applied`
4. Lakehouse SCD2 Dimensions: `dim_shipment_scd2`, `dim_truck_scd2`, `scd2_batch_log`
5. Recommender Store: `items`, `user_interactions`
"""

from __future__ import annotations

from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Iterator

SCHEMA_SQL = """
-- 1. Auth & RBAC
CREATE TABLE IF NOT EXISTS users (
    user_id TEXT PRIMARY KEY,
    username TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    department TEXT NOT NULL,
    roles_json TEXT NOT NULL,
    is_active INTEGER NOT NULL DEFAULT 1,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS refresh_tokens (
    jti TEXT PRIMARY KEY,
    family_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    issued_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    rotated_at REAL,
    replaced_by_jti TEXT,
    revoked INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (user_id) REFERENCES users (user_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_refresh_tokens_family
    ON refresh_tokens (family_id);

CREATE TABLE IF NOT EXISTS revoked_jtis (
    jti TEXT PRIMARY KEY,
    token_type TEXT NOT NULL,
    user_id TEXT NOT NULL,
    expires_at REAL NOT NULL,
    revoked_at REAL NOT NULL,
    reason TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type TEXT NOT NULL,
    actor TEXT,
    tenant_id TEXT,
    resource_type TEXT,
    resource_id TEXT,
    outcome TEXT NOT NULL DEFAULT 'ok',
    trace_id TEXT,
    detail_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_logs_created
    ON audit_logs (created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_audit_logs_tenant
    ON audit_logs (tenant_id, id DESC);

-- 2. Telemetry & Real-Time Alerts
CREATE TABLE IF NOT EXISTS telemetry_events (
    event_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    truck_id TEXT NOT NULL,
    event_time REAL NOT NULL,
    event_ts_iso TEXT NOT NULL,
    speed_kmh REAL NOT NULL,
    fuel_pct REAL NOT NULL,
    corridor_deviation_m REAL NOT NULL,
    lat REAL NOT NULL,
    lon REAL NOT NULL,
    route_id TEXT NOT NULL,
    ingested_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_telemetry_tenant_truck_time
    ON telemetry_events (tenant_id, truck_id, event_time);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    truck_id TEXT NOT NULL,
    rule_name TEXT NOT NULL,
    severity TEXT NOT NULL,
    event_time REAL NOT NULL,
    event_ts_iso TEXT NOT NULL,
    detected_at_ns INTEGER NOT NULL,
    processing_latency_ms REAL NOT NULL,
    metric_value REAL NOT NULL,
    threshold REAL NOT NULL,
    window_size INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'OPEN',
    acknowledged_by TEXT,
    acknowledged_at REAL,
    trace_id TEXT,
    message TEXT NOT NULL,
    details_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_alerts_tenant_time
    ON alerts (tenant_id, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_truck_rule
    ON alerts (tenant_id, truck_id, rule_name);

-- 3. Orders & Transactional Outbox / Idempotent Inbox
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    tenant_id TEXT NOT NULL,
    department TEXT NOT NULL,
    customer_name TEXT NOT NULL,
    item_code TEXT NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    amount_cents INTEGER NOT NULL CHECK (amount_cents >= 0),
    truck_id TEXT,
    status TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    created_by TEXT NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_orders_tenant_status
    ON orders (tenant_id, status);
CREATE INDEX IF NOT EXISTS idx_orders_truck
    ON orders (tenant_id, truck_id, status);

CREATE TABLE IF NOT EXISTS order_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL,
    from_state TEXT,
    to_state TEXT NOT NULL,
    actor TEXT NOT NULL,
    reason TEXT NOT NULL,
    version INTEGER NOT NULL,
    created_at REAL NOT NULL,
    FOREIGN KEY (order_id) REFERENCES orders (order_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS outbox_events (
    event_id TEXT PRIMARY KEY,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    source TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 4,
    replay_count INTEGER NOT NULL DEFAULT 0,
    next_retry_at REAL NOT NULL,
    last_error TEXT,
    trace_id TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    delivered_at REAL
);

CREATE INDEX IF NOT EXISTS idx_outbox_status_retry
    ON outbox_events (status, next_retry_at);
CREATE INDEX IF NOT EXISTS idx_outbox_tenant_status
    ON outbox_events (tenant_id, status, created_at DESC);

CREATE TABLE IF NOT EXISTS inbox_applied (
    idempotency_key TEXT PRIMARY KEY,
    event_id TEXT,
    source TEXT NOT NULL,
    event_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    handler_result TEXT NOT NULL,
    applied_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_inbox_tenant_applied
    ON inbox_applied (tenant_id, applied_at DESC);

-- 4. Lakehouse SCD2 Dimensions
CREATE TABLE IF NOT EXISTS dim_shipment_scd2 (
    sk INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL DEFAULT 'tenant-a',
    shipment_id TEXT NOT NULL,
    truck_id TEXT NOT NULL,
    status TEXT NOT NULL,
    hub_city TEXT NOT NULL,
    cargo_weight_kg REAL NOT NULL,
    route_id TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    valid_from TEXT NOT NULL,
    valid_to TEXT NOT NULL,
    is_current INTEGER NOT NULL CHECK (is_current IN (0, 1)),
    created_at_batch TEXT NOT NULL,
    updated_at_batch TEXT NOT NULL,
    CHECK (valid_from < valid_to)
);

CREATE INDEX IF NOT EXISTS idx_dim_shipment_lookup
    ON dim_shipment_scd2 (tenant_id, shipment_id, valid_from, valid_to);

CREATE UNIQUE INDEX IF NOT EXISTS idx_dim_shipment_single_current
    ON dim_shipment_scd2 (tenant_id, shipment_id)
    WHERE is_current = 1;

CREATE TABLE IF NOT EXISTS dim_truck_scd2 (
    sk INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL,
    truck_id TEXT NOT NULL,
    route_id TEXT NOT NULL,
    health_state TEXT NOT NULL,
    severity TEXT NOT NULL,
    active_rules_json TEXT NOT NULL,
    last_alert_id TEXT,
    last_fuel_pct REAL NOT NULL,
    last_speed_kmh REAL NOT NULL,
    last_deviation_m REAL NOT NULL,
    row_hash TEXT NOT NULL,
    valid_from TEXT NOT NULL,
    valid_to TEXT NOT NULL,
    is_current INTEGER NOT NULL CHECK (is_current IN (0, 1)),
    updated_reason TEXT NOT NULL,
    CHECK (valid_from < valid_to)
);

CREATE INDEX IF NOT EXISTS idx_dim_truck_lookup
    ON dim_truck_scd2 (tenant_id, truck_id, valid_from, valid_to);

CREATE UNIQUE INDEX IF NOT EXISTS idx_dim_truck_single_current
    ON dim_truck_scd2 (tenant_id, truck_id)
    WHERE is_current = 1;

CREATE TABLE IF NOT EXISTS scd2_batch_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL,
    target_table TEXT NOT NULL,
    batch_label TEXT NOT NULL,
    inserted INTEGER NOT NULL,
    closed INTEGER NOT NULL,
    opened INTEGER NOT NULL,
    unchanged INTEGER NOT NULL,
    deleted_closed INTEGER NOT NULL,
    created_at REAL NOT NULL
);

-- 5. Recommender Store (items + interactions)
CREATE TABLE IF NOT EXISTS items (
    item_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    domain TEXT NOT NULL,
    city TEXT NOT NULL,
    seniority TEXT NOT NULL,
    tags_json TEXT NOT NULL,
    text TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS user_interactions (
    user_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    label INTEGER NOT NULL CHECK (label IN (0, 1)),
    split TEXT NOT NULL CHECK (split IN ('train', 'test')),
    preferred_domains_json TEXT NOT NULL,
    user_city TEXT NOT NULL,
    user_seniority TEXT NOT NULL,
    user_skills_json TEXT NOT NULL,
    query_text TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (user_id, item_id),
    FOREIGN KEY (item_id) REFERENCES items (item_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_interactions_split_user
    ON user_interactions (split, user_id);

-- 6. Municipal GIS Geo-Fences
CREATE TABLE IF NOT EXISTS geo_fences (
    fence_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    name TEXT NOT NULL,
    fence_type TEXT NOT NULL CHECK (fence_type IN ('depot', 'delivery_zone', 'restricted')),
    polygon_json TEXT NOT NULL,
    min_lat REAL NOT NULL,
    max_lat REAL NOT NULL,
    min_lon REAL NOT NULL,
    max_lon REAL NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    created_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_geo_fences_tenant
    ON geo_fences (tenant_id, active);

-- 7. Inventory Reservation Saga & Compensation
CREATE TABLE IF NOT EXISTS inventory_items (
    tenant_id TEXT NOT NULL,
    sku TEXT NOT NULL,
    name TEXT NOT NULL,
    available_qty INTEGER NOT NULL CHECK (available_qty >= 0),
    reserved_qty INTEGER NOT NULL CHECK (reserved_qty >= 0),
    price_cents INTEGER NOT NULL CHECK (price_cents >= 0),
    version INTEGER NOT NULL DEFAULT 1,
    updated_at REAL NOT NULL,
    PRIMARY KEY (tenant_id, sku)
);

CREATE TABLE IF NOT EXISTS saga_instances (
    saga_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    tenant_id TEXT NOT NULL,
    sku TEXT NOT NULL,
    qty INTEGER NOT NULL CHECK (qty > 0),
    amount_cents INTEGER NOT NULL CHECK (amount_cents >= 0),
    truck_id TEXT,
    status TEXT NOT NULL,
    current_step TEXT NOT NULL,
    order_id TEXT,
    payment_ref TEXT,
    error_message TEXT,
    steps_json TEXT NOT NULL,
    trace_id TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_saga_tenant_created
    ON saga_instances (tenant_id, created_at DESC);
"""


class OpsDatabase:
    """Thread-safe unified SQLite WAL database shared by every platform service."""

    def __init__(self, db_path: str | Path = "ops_platform.db") -> None:
        self.db_path = str(db_path)
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.conn = sqlite3.connect(
            self.db_path,
            check_same_thread=False,
            isolation_level=None,
            timeout=10.0,
        )
        self.conn.row_factory = sqlite3.Row
        self.journal_mode = self._configure_and_init()

    def _configure_and_init(self) -> str:
        with self.lock:
            self.conn.execute("PRAGMA foreign_keys = ON")
            self.conn.execute("PRAGMA busy_timeout = 5000")
            mode_row = self.conn.execute("PRAGMA journal_mode = WAL").fetchone()
            mode = str(mode_row[0]).lower() if mode_row else "unknown"
            self.conn.execute("PRAGMA synchronous = NORMAL")
            self.conn.executescript(SCHEMA_SQL)
            # Idempotent column migration for existing v1.0 SQLite databases
            for tbl in ("audit_logs", "alerts", "outbox_events"):
                cols = {r[1] for r in self.conn.execute(f"PRAGMA table_info({tbl})").fetchall()}
                if "trace_id" not in cols:
                    self.conn.execute(f"ALTER TABLE {tbl} ADD COLUMN trace_id TEXT")
            return mode

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Acquire the process lock and execute inside an atomic BEGIN IMMEDIATE transaction."""
        with self.lock:
            started_here = not self.conn.in_transaction
            if started_here:
                self.conn.execute("BEGIN IMMEDIATE")
            try:
                yield self.conn
                if started_here and self.conn.in_transaction:
                    self.conn.execute("COMMIT")
            except Exception:
                if started_here and self.conn.in_transaction:
                    self.conn.execute("ROLLBACK")
                raise

    def write_audit_log(
        self,
        event_type: str,
        *,
        actor: str | None = None,
        tenant_id: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        outcome: str = "ok",
        trace_id: str | None = None,
        detail: dict[str, Any] | str | None = None,
        now: float | None = None,
        conn: sqlite3.Connection | None = None,
    ) -> None:
        """Persist an audit log row.

        When `conn` is omitted, executes and commits immediately in its own short transaction
        (safe outside rolled-back callers!). When called inside an already-open transaction
        where commit should be atomic with business state, pass `conn` explicitly.
        """
        ts = time.time() if now is None else float(now)
        if isinstance(detail, dict):
            detail_json = json.dumps(detail, ensure_ascii=False, sort_keys=True)
        elif detail is None:
            detail_json = "{}"
        else:
            detail_json = json.dumps({"note": str(detail)}, ensure_ascii=False, sort_keys=True)

        params = (event_type, actor, tenant_id, resource_type, resource_id, outcome, trace_id, detail_json, ts)
        sql = """
            INSERT INTO audit_logs
                (event_type, actor, tenant_id, resource_type, resource_id, outcome, trace_id, detail_json, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        if conn is not None:
            conn.execute(sql, params)
            return
        with self.transaction() as tx:
            tx.execute(sql, params)

    def list_audit_logs(
        self,
        *,
        tenant_id: str | None = None,
        event_type: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if tenant_id is not None:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        if event_type is not None:
            clauses.append("event_type = ?")
            params.append(event_type)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(int(limit), 500)))
        with self.lock:
            rows = self.conn.execute(
                f"""
                SELECT id, event_type, actor, tenant_id, resource_type, resource_id,
                       outcome, trace_id, detail_json, created_at
                FROM audit_logs
                {where}
                ORDER BY id DESC
                LIMIT ?
                """,
                params,
            ).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            try:
                item["detail"] = json.loads(item.pop("detail_json"))
            except json.JSONDecodeError:
                item["detail"] = {"raw": item.pop("detail_json", "")}
            out.append(item)
        return out

    def table_counts(self) -> dict[str, int]:
        tables = (
            "users",
            "refresh_tokens",
            "revoked_jtis",
            "audit_logs",
            "telemetry_events",
            "alerts",
            "orders",
            "outbox_events",
            "inbox_applied",
            "dim_shipment_scd2",
            "dim_truck_scd2",
            "items",
            "user_interactions",
            "geo_fences",
            "inventory_items",
            "saga_instances",
        )
        counts: dict[str, int] = {}
        with self.lock:
            for tbl in tables:
                counts[tbl] = int(self.conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
        return counts

    def close(self) -> None:
        with self.lock:
            self.conn.close()

    def __enter__(self) -> "OpsDatabase":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
