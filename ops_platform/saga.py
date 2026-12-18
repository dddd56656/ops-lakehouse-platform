"""Atomic Inventory Reservation Saga & Compensation engine (zero-oversell).

Models a distributed multi-step order saga backed by the unified SQLite WAL store:
  Step 1: RESERVE_STOCK         (atomic conditional UPDATE guarding available_qty >= qty)
  Step 2: CREATE_PAYMENT_INTENT (guarded by optional CircuitBreaker; supports fault injection)
  Step 3: CONFIRM_ORDER         (finalize stock deduction + create order + atomic outbox event)
  Compensate: RELEASE_STOCK     (automatically restores reserved -> available stock on failure)

Under concurrent multi-threaded bursts (e.g., 20 threads competing for 5 units), SQLite's
`BEGIN IMMEDIATE` + conditional `WHERE available_qty >= ?` strictly guarantees zero oversell
and zero negative inventory.
"""

from __future__ import annotations

import json
import secrets
import time
from typing import Any

from .db import OpsDatabase
from .observability import CircuitBreaker, CircuitBreakerOpenError
from .pipeline import OpsPipelineService

DEFAULT_INVENTORY: tuple[tuple[str, str, int, int], ...] = (
    ("COLD-VAX-500", "冷链生物制剂标准箱", 25, 25800),
    ("CHIP-BOX-200", "精密车规芯片防震盒", 18, 48000),
    ("MED-KIT-100", "应急医疗配送包", 40, 9600),
    ("FLASH-DEAL-SKU", "限量秒杀调度资源包", 5, 19900),
)


class SagaError(Exception):
    """Base inventory saga error."""


class OutOfStockError(SagaError):
    """Insufficient available stock for reservation."""


class PaymentSagaError(SagaError):
    """Payment authorization failed; stock reservation was compensated."""


class InventorySagaService:
    """Thread-safe multi-step inventory reservation saga with compensating rollback."""

    def __init__(
        self,
        db: OpsDatabase,
        pipeline: OpsPipelineService,
        *,
        payment_breaker: CircuitBreaker | None = None,
    ) -> None:
        self.db = db
        self.pipeline = pipeline
        self.payment_breaker = payment_breaker or CircuitBreaker(
            name="payment-gateway", failure_threshold=3, recovery_timeout_s=15.0
        )

    def ensure_seeded(self, tenant_id: str = "tenant-a") -> int:
        with self.db.lock:
            cnt = int(
                self.db.conn.execute(
                    "SELECT COUNT(*) FROM inventory_items WHERE tenant_id = ?", (tenant_id,)
                ).fetchone()[0]
            )
        if cnt > 0:
            return cnt
        ts = time.time()
        with self.db.transaction() as conn:
            conn.executemany(
                """
                INSERT OR IGNORE INTO inventory_items
                    (tenant_id, sku, name, available_qty, reserved_qty, price_cents, version, updated_at)
                VALUES (?, ?, ?, ?, 0, ?, 1, ?)
                """,
                [(tenant_id, sku, name, qty, price, ts) for sku, name, qty, price in DEFAULT_INVENTORY],
            )
        return len(DEFAULT_INVENTORY)

    def list_inventory(self, *, tenant_id: str | None = None) -> list[dict[str, Any]]:
        clauses = ["tenant_id = ?"] if tenant_id is not None else []
        params = (tenant_id,) if tenant_id is not None else ()
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.db.lock:
            rows = self.db.conn.execute(
                f"SELECT * FROM inventory_items {where} ORDER BY tenant_id, sku", params
            ).fetchall()
        return [dict(r) for r in rows]

    def set_stock(
        self, *, tenant_id: str, sku: str, name: str, available_qty: int, price_cents: int = 10000
    ) -> dict[str, Any]:
        if available_qty < 0:
            raise ValueError("available_qty must be >= 0")
        ts = time.time()
        with self.db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO inventory_items
                    (tenant_id, sku, name, available_qty, reserved_qty, price_cents, version, updated_at)
                VALUES (?, ?, ?, ?, 0, ?, 1, ?)
                ON CONFLICT(tenant_id, sku) DO UPDATE SET
                    name = excluded.name,
                    available_qty = excluded.available_qty,
                    reserved_qty = 0,
                    price_cents = excluded.price_cents,
                    version = inventory_items.version + 1,
                    updated_at = excluded.updated_at
                """,
                (tenant_id, sku, name, int(available_qty), int(price_cents), ts),
            )
            row = conn.execute(
                "SELECT * FROM inventory_items WHERE tenant_id = ? AND sku = ?", (tenant_id, sku)
            ).fetchone()
        return dict(row)

    @staticmethod
    def _saga_dict(row: Any) -> dict[str, Any]:
        item = dict(row)
        item["steps"] = json.loads(item.pop("steps_json"))
        return item

    def list_sagas(self, *, tenant_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        where = "WHERE tenant_id = ?" if tenant_id is not None else ""
        params: list[Any] = [tenant_id] if tenant_id is not None else []
        params.append(max(1, min(int(limit), 200)))
        with self.db.lock:
            rows = self.db.conn.execute(
                f"SELECT * FROM saga_instances {where} ORDER BY created_at DESC LIMIT ?",
                params,
            ).fetchall()
        return [self._saga_dict(r) for r in rows]

    def execute_order_saga(
        self,
        *,
        idempotency_key: str,
        tenant_id: str,
        sku: str,
        qty: int,
        customer_name: str = "在线客户",
        department: str = "logistics-ops",
        truck_id: str | None = None,
        simulate_payment_fail: bool = False,
        actor: str = "saga-client",
        trace_id: str | None = None,
    ) -> dict[str, Any]:
        """Run RESERVE_STOCK -> CREATE_PAYMENT_INTENT -> CONFIRM_ORDER (or RELEASE_STOCK)."""
        key = idempotency_key.strip()
        if not key:
            raise ValueError("idempotency_key is required")
        order_qty = int(qty)
        if order_qty <= 0:
            raise ValueError("qty must be > 0")

        ts = time.time()
        saga_id = f"saga_{secrets.token_hex(8)}"
        steps: list[dict[str, Any]] = []

        # Step 0 + Step 1: Idempotency check + atomic stock reservation
        with self.db.transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM saga_instances WHERE idempotency_key = ?", (key,)
            ).fetchone()
            if existing is not None:
                return {"saga": self._saga_dict(existing), "deduplicated": True}

            inv = conn.execute(
                "SELECT * FROM inventory_items WHERE tenant_id = ? AND sku = ?",
                (tenant_id, sku),
            ).fetchone()
            if inv is None:
                raise ValueError(f"Unknown SKU '{sku}' for tenant '{tenant_id}'")

            amount_cents = int(inv["price_cents"]) * order_qty
            upd = conn.execute(
                """
                UPDATE inventory_items
                SET available_qty = available_qty - ?,
                    reserved_qty = reserved_qty + ?,
                    version = version + 1,
                    updated_at = ?
                WHERE tenant_id = ? AND sku = ? AND available_qty >= ?
                """,
                (order_qty, order_qty, ts, tenant_id, sku, order_qty),
            )
            if upd.rowcount != 1:
                steps.append({"step": "RESERVE_STOCK", "status": "FAILED", "reason": "insufficient_stock", "ts": ts})
                conn.execute(
                    """
                    INSERT INTO saga_instances
                        (saga_id, idempotency_key, tenant_id, sku, qty, amount_cents, truck_id,
                         status, current_step, order_id, payment_ref, error_message, steps_json,
                         trace_id, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, 'FAILED_OUT_OF_STOCK', 'RESERVE_STOCK', NULL, NULL, ?, ?, ?, ?, ?)
                    """,
                    (
                        saga_id,
                        key,
                        tenant_id,
                        sku,
                        order_qty,
                        amount_cents,
                        truck_id,
                        f"Insufficient stock for {sku} (requested={order_qty}, available={inv['available_qty']})",
                        json.dumps(steps, ensure_ascii=False),
                        trace_id,
                        ts,
                        ts,
                    ),
                )
                self.db.write_audit_log(
                    "saga.out_of_stock",
                    actor=actor,
                    tenant_id=tenant_id,
                    resource_type="saga",
                    resource_id=saga_id,
                    outcome="denied",
                    trace_id=trace_id,
                    detail={"sku": sku, "qty": order_qty, "available": int(inv["available_qty"])},
                    now=ts,
                    conn=conn,
                )
                row = conn.execute("SELECT * FROM saga_instances WHERE saga_id = ?", (saga_id,)).fetchone()
                return {"saga": self._saga_dict(row), "deduplicated": False}

            steps.append({"step": "RESERVE_STOCK", "status": "OK", "qty": order_qty, "ts": ts})
            conn.execute(
                """
                INSERT INTO saga_instances
                    (saga_id, idempotency_key, tenant_id, sku, qty, amount_cents, truck_id,
                     status, current_step, order_id, payment_ref, error_message, steps_json,
                     trace_id, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'RESERVED', 'CREATE_PAYMENT_INTENT', NULL, NULL, NULL, ?, ?, ?, ?)
                """,
                (
                    saga_id,
                    key,
                    tenant_id,
                    sku,
                    order_qty,
                    amount_cents,
                    truck_id,
                    json.dumps(steps, ensure_ascii=False),
                    trace_id,
                    ts,
                    ts,
                ),
            )

        # Step 2: External payment intent guarded by CircuitBreaker
        payment_ref: str | None = None
        pay_err: str | None = None
        ts2 = time.time()
        try:
            def _charge() -> str:
                if simulate_payment_fail:
                    raise RuntimeError("simulated payment declined / gateway 502")
                return f"pay_{secrets.token_hex(6)}"

            payment_ref = self.payment_breaker.call(_charge)
            steps.append({"step": "CREATE_PAYMENT_INTENT", "status": "OK", "payment_ref": payment_ref, "ts": ts2})
        except (CircuitBreakerOpenError, Exception) as exc:
            pay_err = f"{type(exc).__name__}: {exc}"
            steps.append({"step": "CREATE_PAYMENT_INTENT", "status": "FAILED", "error": pay_err, "ts": ts2})

        # Compensation branch on Step 2 failure: atomically release reserved stock!
        if pay_err is not None:
            ts_comp = time.time()
            with self.db.transaction() as conn:
                conn.execute(
                    """
                    UPDATE inventory_items
                    SET available_qty = available_qty + ?,
                        reserved_qty = reserved_qty - ?,
                        version = version + 1,
                        updated_at = ?
                    WHERE tenant_id = ? AND sku = ? AND reserved_qty >= ?
                    """,
                    (order_qty, order_qty, ts_comp, tenant_id, sku, order_qty),
                )
                steps.append({"step": "COMPENSATE_RELEASE_STOCK", "status": "OK", "qty": order_qty, "ts": ts_comp})
                conn.execute(
                    """
                    UPDATE saga_instances
                    SET status = 'COMPENSATED', current_step = 'COMPENSATE_RELEASE_STOCK',
                        error_message = ?, steps_json = ?, updated_at = ?
                    WHERE saga_id = ?
                    """,
                    (pay_err, json.dumps(steps, ensure_ascii=False), ts_comp, saga_id),
                )
                self.db.write_audit_log(
                    "saga.compensated",
                    actor=actor,
                    tenant_id=tenant_id,
                    resource_type="saga",
                    resource_id=saga_id,
                    outcome="error",
                    trace_id=trace_id,
                    detail={"sku": sku, "qty": order_qty, "error": pay_err},
                    now=ts_comp,
                    conn=conn,
                )
                row = conn.execute("SELECT * FROM saga_instances WHERE saga_id = ?", (saga_id,)).fetchone()
            return {"saga": self._saga_dict(row), "deduplicated": False}

        # Step 3: CONFIRM_ORDER — finalize reserved stock deduction + create order + atomic outbox event
        ts3 = time.time()
        order_id = f"ord_{secrets.token_hex(8)}"
        with self.db.transaction() as conn:
            conn.execute(
                """
                UPDATE inventory_items
                SET reserved_qty = reserved_qty - ?,
                    version = version + 1,
                    updated_at = ?
                WHERE tenant_id = ? AND sku = ? AND reserved_qty >= ?
                """,
                (order_qty, ts3, tenant_id, sku, order_qty),
            )
            conn.execute(
                """
                INSERT INTO orders
                    (order_id, idempotency_key, tenant_id, department, customer_name,
                     item_code, quantity, amount_cents, truck_id, status, version,
                     created_by, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'PROCESSING', 1, ?, ?, ?)
                """,
                (
                    order_id,
                    f"saga-ord:{key}",
                    tenant_id,
                    department,
                    customer_name,
                    sku,
                    order_qty,
                    amount_cents,
                    truck_id,
                    actor,
                    ts3,
                    ts3,
                ),
            )
            conn.execute(
                """
                INSERT INTO order_history
                    (order_id, from_state, to_state, actor, reason, version, created_at)
                VALUES (?, NULL, 'PROCESSING', ?, ?, 1, ?)
                """,
                (order_id, actor, f"saga_confirmed:{saga_id}", ts3),
            )
            self.pipeline._insert_outbox_locked(  # noqa: SLF001 - intentional internal atomic bridge
                conn,
                aggregate_type="saga",
                aggregate_id=saga_id,
                event_type="saga.order_confirmed",
                idempotency_key=f"saga:{saga_id}:confirmed",
                source="inventory-saga",
                tenant_id=tenant_id,
                payload={
                    "saga_id": saga_id,
                    "order_id": order_id,
                    "sku": sku,
                    "qty": order_qty,
                    "payment_ref": payment_ref,
                    "amount_cents": amount_cents,
                    "truck_id": truck_id,
                },
                trace_id=trace_id,
                now=ts3,
            )
            steps.append({"step": "CONFIRM_ORDER", "status": "OK", "order_id": order_id, "ts": ts3})
            conn.execute(
                """
                UPDATE saga_instances
                SET status = 'COMPLETED', current_step = 'CONFIRM_ORDER',
                    order_id = ?, payment_ref = ?, steps_json = ?, updated_at = ?
                WHERE saga_id = ?
                """,
                (order_id, payment_ref, json.dumps(steps, ensure_ascii=False), ts3, saga_id),
            )
            self.db.write_audit_log(
                "saga.completed",
                actor=actor,
                tenant_id=tenant_id,
                resource_type="saga",
                resource_id=saga_id,
                trace_id=trace_id,
                detail={"order_id": order_id, "sku": sku, "qty": order_qty, "payment_ref": payment_ref},
                now=ts3,
                conn=conn,
            )
            row = conn.execute("SELECT * FROM saga_instances WHERE saga_id = ?", (saga_id,)).fetchone()
        return {"saga": self._saga_dict(row), "deduplicated": False}
