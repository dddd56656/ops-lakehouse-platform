"""Unified Bearer-JWT REST Gateway + zero-CDN static Ops Dashboard server.

Enforces HS256 JWT + 7-role multi-tenant RBAC on EVERY `/api/*` endpoint, logs
unauthorized/forbidden attempts to commit-safe `audit_logs`, preserves the offline
`知远` `/api/nasa/apod` multi-platform contract, and serves the 5-tab dashboard
at `/` from `ops_platform/static/index.html`.
"""

from __future__ import annotations

from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import mimetypes
from pathlib import Path
import re
import secrets
import time
from typing import Any
from urllib.parse import parse_qs, urlparse

from .auth import (
    AuthError,
    AuthenticationError,
    AuthorizationError,
    InvalidTokenError,
    OpsAuthService,
    expand_permissions,
    has_permission,
)
from .db import OpsDatabase
from .geo_gis import GeoGISService
from .observability import (
    CircuitBreaker,
    MetricsRegistry,
    TokenBucketRateLimiter,
    format_traceparent,
    parse_traceparent,
)
from .openapi import build_openapi_spec
from .pipeline import (
    AlertNotFoundError,
    ConflictError,
    InvalidStateTransitionError,
    OpsPipelineService,
    OrderNotFoundError,
    TruckEvent,
    generate_truck_telemetry,
)
from .recommender import RecommenderService
from .saga import InventorySagaService

MAX_BODY_BYTES = 1024 * 1024  # 1 MiB
STATIC_DIR = Path(__file__).resolve().parent / "static"

OFFLINE_APOD_CATALOG: list[dict[str, str]] = [
    {
        "date": "2026-12-18",
        "title": "Carina Nebula Cosmic Cliffs (Offline Mock)",
        "explanation": (
            "Synthetic offline APOD record matching the 知远 multi-platform client contract "
            "for repeatable local integration testing without external internet access."
        ),
        "media_type": "image",
        "url": "https://offline.local/assets/apod/carina-nebula.jpg",
        "hdurl": "https://offline.local/assets/apod/carina-nebula-hd.jpg",
        "copyright": "Offline Fixture / Demo",
        "service_version": "v1",
    },
    {
        "date": "2026-12-17",
        "title": "Jezero Crater Delta Stratigraphy (Offline Mock)",
        "explanation": (
            "Mock Mars exploration frame providing deterministic image URL, date, and narrative "
            "fields for React Web and Flutter go-router detail views."
        ),
        "media_type": "image",
        "url": "https://offline.local/assets/apod/jezero-delta.jpg",
        "hdurl": "https://offline.local/assets/apod/jezero-delta-hd.jpg",
        "copyright": "Offline Fixture / Demo",
        "service_version": "v1",
    },
    {
        "date": "2026-12-16",
        "title": "Pillars of Creation Infrared Study (Offline Mock)",
        "explanation": (
            "Offline astronomical metadata fixture validating Bearer JWT protection and "
            "RBAC scoping for external client applications."
        ),
        "media_type": "image",
        "url": "https://offline.local/assets/apod/pillars-ir.jpg",
        "hdurl": "https://offline.local/assets/apod/pillars-ir-hd.jpg",
        "copyright": "Offline Fixture / Demo",
        "service_version": "v1",
    },
    {
        "date": "2026-12-15",
        "title": "Saturn Ring Plane Crossing (Offline Mock)",
        "explanation": "Deterministic planetary catalog entry for offline unit tests and CI smoke checks.",
        "media_type": "image",
        "url": "https://offline.local/assets/apod/saturn-rings.jpg",
        "hdurl": "https://offline.local/assets/apod/saturn-rings-hd.jpg",
        "copyright": "Offline Fixture / Demo",
        "service_version": "v1",
    },
    {
        "date": "2026-12-14",
        "title": "Andromeda Galaxy Dust Lanes (Offline Mock)",
        "explanation": "Deterministic deep-sky sample entry supporting list/detail contract verification.",
        "media_type": "image",
        "url": "https://offline.local/assets/apod/andromeda-dust.jpg",
        "hdurl": "https://offline.local/assets/apod/andromeda-dust-hd.jpg",
        "copyright": "Offline Fixture / Demo",
        "service_version": "v1",
    },
]

_ORDER_ITEM_RE = re.compile(r"^/api/orders/([A-Za-z0-9_-]+)$")
_ORDER_STATUS_RE = re.compile(r"^/api/orders/([A-Za-z0-9_-]+)/status$")
_ALERT_ACK_RE = re.compile(r"^/api/alerts/([A-Za-z0-9_-]+)/ack$")


@dataclass
class PlatformContext:
    """Shared services backed by ONE OpsDatabase SQLite WAL store."""

    db: OpsDatabase
    auth: OpsAuthService
    pipeline: OpsPipelineService
    recommender: RecommenderService
    gis: GeoGISService
    saga: InventorySagaService
    rate_limiter: TokenBucketRateLimiter
    metrics: MetricsRegistry
    payment_breaker: CircuitBreaker
    demo_mode: bool = True
    quiet: bool = True

    def close(self) -> None:
        self.db.close()


class _PlatformHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address: tuple[str, int], context: PlatformContext) -> None:
        self.context = context
        super().__init__(server_address, PlatformRequestHandler)


class PlatformRequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    @property
    def ctx(self) -> PlatformContext:
        return self.server.context  # type: ignore[attr-defined]

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        if not self.ctx.quiet:
            super().log_message(format, *args)

    def _request_id(self) -> str:
        incoming = self.headers.get("X-Correlation-Id") or self.headers.get("X-Request-Id")
        return incoming.strip() if incoming and incoming.strip() else f"req_{secrets.token_hex(6)}"

    def _send_bytes(
        self,
        status: int,
        payload: bytes,
        content_type: str,
        *,
        request_id: str | None = None,
        trace_id: str | None = None,
        extra_headers: dict[str, str] | None = None,
        cache_control: str = "no-store",
    ) -> None:
        self._resp_status = int(status)
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("X-Request-Id", request_id or self._request_id())
        if trace_id:
            self.send_header("X-Trace-Id", trace_id)
            self.send_header("traceparent", format_traceparent(trace_id))
        if extra_headers:
            for hk, hv in extra_headers.items():
                self.send_header(hk, hv)
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Cache-Control", cache_control)
        self.end_headers()
        self.wfile.write(payload)

    def _send_json(
        self,
        status: int,
        body: Any,
        *,
        request_id: str | None = None,
        trace_id: str | None = None,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        raw = json.dumps(body, ensure_ascii=False, sort_keys=False).encode("utf-8")
        self._send_bytes(
            status,
            raw,
            "application/json; charset=utf-8",
            request_id=request_id,
            trace_id=trace_id,
            extra_headers=extra_headers,
            cache_control="no-store",
        )

    def _send_error_json(
        self,
        status: int,
        error_code: str,
        message: str,
        *,
        request_id: str,
        trace_id: str | None = None,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        self._send_json(
            status,
            {"error": error_code, "message": message, "request_id": request_id, "trace_id": trace_id},
            request_id=request_id,
            trace_id=trace_id,
            extra_headers=extra_headers,
        )

    def _read_json_body(self, *, allow_empty: bool = False) -> dict[str, Any]:
        length_header = self.headers.get("Content-Length")
        if not length_header:
            if allow_empty:
                return {}
            raise ValueError("Missing request body")
        try:
            length = int(length_header)
        except ValueError as exc:
            raise ValueError("Invalid Content-Length header") from exc
        if length < 0 or length > MAX_BODY_BYTES:
            raise ValueError("Request body size out of bounds")
        if length == 0:
            if allow_empty:
                return {}
            raise ValueError("Empty request body")
        raw = self.rfile.read(length)
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("Malformed JSON body") from exc
        if not isinstance(parsed, dict):
            raise ValueError("JSON body must be an object")
        return parsed

    def _extract_bearer_token(self) -> str | None:
        auth_header = self.headers.get("Authorization", "")
        if not auth_header:
            return None
        parts = auth_header.split(None, 1)
        if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
            raise InvalidTokenError("Authorization header must use Bearer <token>")
        return parts[1].strip()

    def _authenticate(self) -> dict[str, Any]:
        token = self._extract_bearer_token()
        if not token:
            raise InvalidTokenError("Missing Bearer token")
        return self.ctx.auth.verify_access_token(token)

    def _scope_tenant(self, claims: dict[str, Any], query: dict[str, list[str]], perm: str) -> str | None:
        requested = (query.get("tenant_id") or [None])[0]
        target = requested or str(claims["tenant_id"])
        self.ctx.auth.require_permission(claims, perm, target_tenant=target)
        can_cross = has_permission(
            claims.get("roles", []), "tenant:cross", role_matrix=self.ctx.auth.role_matrix
        )
        return None if (requested is None and can_cross) else target

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")

    def do_PATCH(self) -> None:  # noqa: N802
        self._dispatch("PATCH")

    def _serve_static(self, rel_path: str, req_id: str) -> None:
        clean = rel_path.lstrip("/") or "index.html"
        target = (STATIC_DIR / clean).resolve()
        try:
            target.relative_to(STATIC_DIR.resolve())
        except ValueError:
            self._send_error_json(HTTPStatus.FORBIDDEN, "forbidden", "Invalid static path", request_id=req_id)
            return
        if not target.is_file():
            self._send_error_json(HTTPStatus.NOT_FOUND, "not_found", "Static file not found", request_id=req_id)
            return
        ctype, _ = mimetypes.guess_type(str(target))
        if target.suffix == ".html":
            ctype = "text/html; charset=utf-8"
        elif target.suffix in {".js", ".css", ".json", ".svg"}:
            ctype = f"{ctype or 'text/plain'}; charset=utf-8"
        self._send_bytes(
            HTTPStatus.OK,
            target.read_bytes(),
            ctype or "application/octet-stream",
            request_id=req_id,
            cache_control="no-cache",
        )

    def _dispatch(self, method: str) -> None:
        t0 = time.perf_counter()
        req_id = self._request_id()
        trace_id, _ = parse_traceparent(self.headers.get("traceparent"))
        self._active_trace_id = trace_id
        self._resp_status = 200
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        metric_route = path if not path.startswith("/api/orders/") and not path.startswith("/api/alerts/") else re.sub(r"/(ord|alr)_[a-f0-9]+", "/:id", path)

        try:
            # 1. Public static dashboard & observability endpoints
            if method == "GET" and path in {"/", "/index.html"}:
                self._serve_static("index.html", req_id)
                return
            if method == "GET" and path.startswith("/static/"):
                self._serve_static(path[len("/static/") :], req_id)
                return

            if method == "GET" and path == "/openapi.json":
                self._send_json(HTTPStatus.OK, build_openapi_spec(), request_id=req_id, trace_id=trace_id)
                return

            if method == "GET" and path == "/metrics":
                om = self.ctx.pipeline.get_outbox_metrics()
                for k, v in om.items():
                    self.ctx.metrics.set_gauge("ops_outbox_queue", float(v), {"state": k})
                for tbl, cnt in self.ctx.db.table_counts().items():
                    self.ctx.metrics.set_gauge("ops_db_table_rows", float(cnt), {"table": tbl})
                self.ctx.metrics.set_gauge(
                    "ops_circuit_breaker_state",
                    float(self.ctx.payment_breaker.state_numeric()),
                    {"name": self.ctx.payment_breaker.name},
                )
                body_txt = self.ctx.metrics.render_prometheus().encode("utf-8")
                self._send_bytes(
                    HTTPStatus.OK, body_txt, "text/plain; version=0.0.4; charset=utf-8", request_id=req_id, trace_id=trace_id
                )
                return

            # 2. Public health endpoint (exempt from tight API rate limiting)
            if method == "GET" and path == "/health":
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "service": "ops-lakehouse-platform",
                        "version": "2.0.0",
                        "timestamp": int(time.time()),
                        "db_journal_mode": self.ctx.db.journal_mode,
                        "demo_mode": self.ctx.demo_mode,
                        "circuit_breaker": self.ctx.payment_breaker.state,
                        "outbox_metrics": self.ctx.pipeline.get_outbox_metrics(),
                        "table_counts": self.ctx.db.table_counts(),
                    },
                    request_id=req_id,
                    trace_id=trace_id,
                )
                return

            # Token-bucket rate limiter on API & Auth routes
            client_key = self.client_address[0] if self.client_address else "local"
            allowed, retry_after = self.ctx.rate_limiter.allow(client_key)
            if not allowed:
                self._resp_status = 429
                self.ctx.metrics.inc_counter("ops_http_rate_limited_total", labels={"route": metric_route})
                self._send_error_json(
                    HTTPStatus.TOO_MANY_REQUESTS,
                    "rate_limited",
                    "Too many requests; retry after backoff",
                    request_id=req_id,
                    trace_id=trace_id,
                    extra_headers={"Retry-After": str(max(1, int(retry_after + 0.999)))},
                )
                return

            if method == "POST" and path == "/auth/login":
                body = self._read_json_body()
                pair = self.ctx.auth.authenticate(
                    str(body.get("username", "")), str(body.get("password", ""))
                )
                self._send_json(HTTPStatus.OK, pair.to_dict(), request_id=req_id)
                return

            if method == "POST" and path == "/auth/refresh":
                body = self._read_json_body()
                refresh_token = body.get("refresh_token")
                if not isinstance(refresh_token, str) or not refresh_token:
                    raise ValueError("refresh_token is required")
                pair = self.ctx.auth.refresh_tokens(refresh_token)
                self._send_json(HTTPStatus.OK, pair.to_dict(), request_id=req_id)
                return

            if method == "POST" and path == "/auth/logout":
                body = self._read_json_body(allow_empty=True)
                access_token = self._extract_bearer_token()
                refresh_token = body.get("refresh_token")
                if refresh_token is not None and not isinstance(refresh_token, str):
                    raise ValueError("refresh_token must be a string")
                res = self.ctx.auth.logout(access_token=access_token, refresh_token=refresh_token)
                self._send_json(HTTPStatus.OK, {"status": "logged_out", **res}, request_id=req_id)
                return

            # 3. Every remaining endpoint requires a valid Bearer HS256 JWT.
            claims = self._authenticate()
            perms = expand_permissions(claims.get("roles", []), self.ctx.auth.role_matrix)

            if method == "GET" and path == "/auth/me":
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "user_id": claims["sub"],
                        "username": claims["username"],
                        "tenant_id": claims["tenant_id"],
                        "department": claims["department"],
                        "roles": claims["roles"],
                        "permissions": sorted(perms),
                    },
                    request_id=req_id,
                )
                return

            if method == "GET" and path == "/api/overview":
                can_cross = "tenant:cross" in perms
                t_scope = None if can_cross else str(claims["tenant_id"])
                out: dict[str, Any] = {
                    "tenant_scope": t_scope or "ALL",
                    "db_journal_mode": self.ctx.db.journal_mode,
                    "roles": claims["roles"],
                }
                if "alerts:read" in perms:
                    out["alerts_summary"] = self.ctx.pipeline.list_alerts(tenant_id=t_scope, limit=1)["summary"]
                if "outbox:read" in perms:
                    out["outbox_metrics"] = self.ctx.pipeline.get_outbox_metrics(tenant_id=t_scope)
                if "scd2:read" in perms:
                    out["scd2_audit"] = self.ctx.pipeline.audit_scd2(tenant_id=t_scope)
                if "orders:read" in perms:
                    out["orders_count"] = len(self.ctx.pipeline.list_orders(tenant_id=t_scope, limit=500))
                self._send_json(HTTPStatus.OK, out, request_id=req_id)
                return

            # --- Domain 2: Telemetry & Real-Time Alerts ---
            if path == "/api/telemetry/ingest" and method == "POST":
                body = self._read_json_body()
                target_tenant = str(body.get("tenant_id") or claims["tenant_id"])
                self.ctx.auth.require_permission(
                    claims, "telemetry:ingest", target_tenant=target_tenant, resource_type="telemetry"
                )
                raw_events = body.get("events")
                if raw_events is None:
                    raw_events = [body]
                if not isinstance(raw_events, list) or not raw_events:
                    raise ValueError("events must be a non-empty list")
                events = [self._parse_truck_event(item) for item in raw_events]
                result = self.ctx.pipeline.ingest_telemetry(
                    events,
                    tenant_id=target_tenant,
                    escalate_orders=bool(body.get("escalate_orders", True)),
                    actor=str(claims["username"]),
                    trace_id=trace_id,
                )
                if result["alerts_triggered"]:
                    self.ctx.metrics.inc_counter("ops_alerts_triggered_total", float(result["alerts_triggered"]))
                if result.get("geo_fence_violations"):
                    self.ctx.metrics.inc_counter("ops_gis_fence_violations_total", float(result["geo_fence_violations"]))
                self._send_json(HTTPStatus.OK, result, request_id=req_id, trace_id=trace_id)
                return

            if path == "/api/telemetry/simulate" and method == "POST":
                body = self._read_json_body(allow_empty=True)
                target_tenant = str(body.get("tenant_id") or claims["tenant_id"])
                self.ctx.auth.require_permission(
                    claims, "telemetry:ingest", target_tenant=target_tenant, resource_type="telemetry"
                )
                num_trucks = max(1, min(int(body.get("num_trucks", 6)), 20))
                steps = max(5, min(int(body.get("steps", 60)), 120))
                seed = int(body.get("seed", 42))
                prefix = "" if target_tenant == "tenant-a" else f"{target_tenant}-"
                events = generate_truck_telemetry(
                    seed=seed, num_trucks=num_trucks, steps=steps, event_id_prefix=prefix
                )
                result = self.ctx.pipeline.ingest_telemetry(
                    events,
                    tenant_id=target_tenant,
                    escalate_orders=bool(body.get("escalate_orders", True)),
                    actor=str(claims["username"]),
                    trace_id=trace_id,
                )
                if result["alerts_triggered"]:
                    self.ctx.metrics.inc_counter("ops_alerts_triggered_total", float(result["alerts_triggered"]))
                if result.get("geo_fence_violations"):
                    self.ctx.metrics.inc_counter("ops_gis_fence_violations_total", float(result["geo_fence_violations"]))
                self._send_json(HTTPStatus.OK, result, request_id=req_id, trace_id=trace_id)
                return

            if path == "/api/telemetry/events" and method == "GET":
                scope_tenant = self._scope_tenant(claims, query, "telemetry:read")
                truck_id = (query.get("truck_id") or [None])[0]
                limit = int((query.get("limit") or ["60"])[0])
                items = self.ctx.pipeline.list_telemetry(tenant_id=scope_tenant, truck_id=truck_id, limit=limit)
                self._send_json(HTTPStatus.OK, {"events": items, "count": len(items)}, request_id=req_id)
                return

            if path == "/api/alerts" and method == "GET":
                scope_tenant = self._scope_tenant(claims, query, "alerts:read")
                severity = (query.get("severity") or [None])[0] or None
                truck_id = (query.get("truck_id") or [None])[0] or None
                limit = int((query.get("limit") or ["100"])[0])
                res = self.ctx.pipeline.list_alerts(
                    tenant_id=scope_tenant, severity=severity, truck_id=truck_id, limit=limit
                )
                self._send_json(HTTPStatus.OK, res, request_id=req_id)
                return

            ack_match = _ALERT_ACK_RE.match(path)
            if ack_match and method == "POST":
                alert_id = ack_match.group(1)
                with self.ctx.db.lock:
                    row = self.ctx.db.conn.execute(
                        "SELECT tenant_id FROM alerts WHERE alert_id = ?", (alert_id,)
                    ).fetchone()
                if row is None:
                    raise AlertNotFoundError(f"Alert '{alert_id}' not found")
                self.ctx.auth.require_permission(
                    claims, "alerts:ack", target_tenant=str(row["tenant_id"]), resource_type="alert", resource_id=alert_id
                )
                updated = self.ctx.pipeline.ack_alert(
                    alert_id, actor=str(claims["username"]), tenant_id=str(row["tenant_id"])
                )
                self._send_json(HTTPStatus.OK, {"alert": updated}, request_id=req_id)
                return

            # --- Domain 2b: Municipal GIS & Geo-Fencing ---
            if path == "/api/gis/fences" and method == "GET":
                scope_tenant = self._scope_tenant(claims, query, "gis:read")
                fences = self.ctx.gis.list_fences(tenant_id=scope_tenant)
                self._send_json(HTTPStatus.OK, {"fences": fences, "count": len(fences)}, request_id=req_id, trace_id=trace_id)
                return

            if path == "/api/gis/fences" and method == "POST":
                body = self._read_json_body()
                target_tenant = str(body.get("tenant_id") or claims["tenant_id"])
                self.ctx.auth.require_permission(claims, "gis:write", target_tenant=target_tenant, resource_type="geo_fence")
                fence = self.ctx.gis.upsert_fence(
                    fence_id=str(body["fence_id"]),
                    tenant_id=target_tenant,
                    name=str(body["name"]),
                    fence_type=str(body["fence_type"]),
                    polygon=body["polygon"],
                )
                self._send_json(HTTPStatus.CREATED, {"fence": fence}, request_id=req_id, trace_id=trace_id)
                return

            if path == "/api/gis/geojson" and method == "GET":
                scope_tenant = self._scope_tenant(claims, query, "gis:read")
                include_trails = (query.get("trails") or ["1"])[0] not in {"0", "false"}
                fc = self.ctx.gis.build_geojson(tenant_id=scope_tenant, include_trails=include_trails)
                self._send_json(HTTPStatus.OK, fc, request_id=req_id, trace_id=trace_id)
                return

            if path == "/api/gis/nearest" and method == "GET":
                scope_tenant = self._scope_tenant(claims, query, "gis:read")
                lat = float((query.get("lat") or ["30.5928"])[0])
                lon = float((query.get("lon") or ["114.3055"])[0])
                k = max(1, min(int((query.get("k") or ["3"])[0]), 20))
                nearest = self.ctx.gis.find_nearest_trucks(lat, lon, k=k, tenant_id=scope_tenant)
                self._send_json(
                    HTTPStatus.OK,
                    {"query": {"lat": lat, "lon": lon, "k": k}, "trucks": nearest, "count": len(nearest)},
                    request_id=req_id,
                    trace_id=trace_id,
                )
                return

            # --- Domain 3b: Inventory Reservation Saga & Compensation ---
            if path == "/api/inventory" and method == "GET":
                scope_tenant = self._scope_tenant(claims, query, "saga:read")
                items = self.ctx.saga.list_inventory(tenant_id=scope_tenant)
                self._send_json(HTTPStatus.OK, {"items": items, "count": len(items)}, request_id=req_id, trace_id=trace_id)
                return

            if path == "/api/saga/orders" and method == "GET":
                scope_tenant = self._scope_tenant(claims, query, "saga:read")
                sagas = self.ctx.saga.list_sagas(tenant_id=scope_tenant)
                self._send_json(HTTPStatus.OK, {"sagas": sagas, "count": len(sagas)}, request_id=req_id, trace_id=trace_id)
                return

            if path == "/api/saga/orders" and method == "POST":
                body = self._read_json_body()
                target_tenant = str(body.get("tenant_id") or claims["tenant_id"])
                self.ctx.auth.require_permission(claims, "saga:write", target_tenant=target_tenant, resource_type="saga")
                idem_key = self.headers.get("Idempotency-Key") or body.get("idempotency_key") or f"saga-{secrets.token_hex(6)}"
                res = self.ctx.saga.execute_order_saga(
                    idempotency_key=str(idem_key),
                    tenant_id=target_tenant,
                    sku=str(body.get("sku", "")),
                    qty=int(body.get("qty", 1)),
                    customer_name=str(body.get("customer_name") or "在线客户"),
                    department=str(body.get("department") or claims["department"]),
                    truck_id=body.get("truck_id"),
                    simulate_payment_fail=bool(body.get("simulate_payment_fail", False)),
                    actor=str(claims["username"]),
                    trace_id=trace_id,
                )
                saga_status = res["saga"]["status"]
                self.ctx.metrics.inc_counter("ops_saga_executions_total", labels={"status": saga_status})
                http_code = HTTPStatus.CREATED if (saga_status == "COMPLETED" and not res["deduplicated"]) else (HTTPStatus.OK if res["deduplicated"] else HTTPStatus.CONFLICT)
                self._send_json(http_code, res, request_id=req_id, trace_id=trace_id)
                return

            # --- Domain 3: Orders, Transactional Outbox & DLQ Replay ---
            if path == "/api/orders" and method == "GET":
                scope_tenant = self._scope_tenant(claims, query, "orders:read")
                orders = self.ctx.pipeline.list_orders(tenant_id=scope_tenant)
                self._send_json(
                    HTTPStatus.OK,
                    {"orders": orders, "count": len(orders), "tenant_scope": scope_tenant or "ALL"},
                    request_id=req_id,
                )
                return

            if path == "/api/orders" and method == "POST":
                body = self._read_json_body()
                target_tenant = str(body.get("tenant_id") or claims["tenant_id"])
                self.ctx.auth.require_permission(
                    claims, "orders:write", target_tenant=target_tenant, resource_type="order"
                )
                idem_key = (
                    self.headers.get("Idempotency-Key") or body.get("idempotency_key") or ""
                )
                result = self.ctx.pipeline.create_order(
                    idempotency_key=str(idem_key),
                    tenant_id=target_tenant,
                    department=str(body.get("department") or claims["department"]),
                    customer_name=str(body.get("customer_name") or ""),
                    item_code=str(body.get("item_code") or ""),
                    quantity=int(body.get("quantity", 1)),
                    amount_cents=int(body.get("amount_cents", 0)),
                    truck_id=body.get("truck_id"),
                    actor=str(claims["username"]),
                )
                status = HTTPStatus.OK if result["deduplicated"] else HTTPStatus.CREATED
                self._send_json(status, result, request_id=req_id)
                return

            order_match = _ORDER_ITEM_RE.match(path)
            if order_match and method == "GET":
                order_id = order_match.group(1)
                order = self.ctx.pipeline.get_order(order_id)
                self.ctx.auth.require_permission(
                    claims, "orders:read", target_tenant=order["tenant_id"], resource_type="order", resource_id=order_id
                )
                self._send_json(HTTPStatus.OK, {"order": order}, request_id=req_id)
                return

            status_match = _ORDER_STATUS_RE.match(path)
            if status_match and method == "PATCH":
                order_id = status_match.group(1)
                body = self._read_json_body()
                target_state = str(body.get("status", "")).strip().upper()
                order = self.ctx.pipeline.get_order(order_id)
                needed_perm = "orders:cancel" if target_state == "CANCELLED" else "orders:transition"
                self.ctx.auth.require_permission(
                    claims, needed_perm, target_tenant=order["tenant_id"], resource_type="order", resource_id=order_id
                )
                expected_version = body.get("expected_version")
                result = self.ctx.pipeline.transition_order(
                    order_id,
                    target_state,
                    actor=str(claims["username"]),
                    tenant_id=order["tenant_id"],
                    expected_version=int(expected_version) if expected_version is not None else None,
                    reason=str(body.get("reason") or ""),
                )
                self._send_json(HTTPStatus.OK, result, request_id=req_id)
                return

            if path == "/api/outbox" and method == "GET":
                scope_tenant = self._scope_tenant(claims, query, "outbox:read")
                status_filter = (query.get("status") or [None])[0] or None
                limit = int((query.get("limit") or ["100"])[0])
                res = self.ctx.pipeline.list_outbox(
                    tenant_id=scope_tenant, status=status_filter, limit=limit
                )
                self._send_json(HTTPStatus.OK, res, request_id=req_id)
                return

            if path == "/api/outbox/webhook" and method == "POST":
                body = self._read_json_body()
                target_tenant = str(body.get("tenant_id") or claims["tenant_id"])
                self.ctx.auth.require_permission(
                    claims, "outbox:write", target_tenant=target_tenant, resource_type="outbox"
                )
                idem_key = self.headers.get("Idempotency-Key") or body.get("idempotency_key") or ""
                payload = body.get("payload") if body.get("payload") is not None else {}
                if not isinstance(payload, dict):
                    raise ValueError("payload must be a JSON object")
                res = self.ctx.pipeline.enqueue_webhook(
                    source=str(body.get("source") or "external-webhook"),
                    idempotency_key=str(idem_key),
                    event_type=str(body.get("event_type") or "sync.updated"),
                    aggregate_id=str(body.get("aggregate_id") or "agg_unknown"),
                    tenant_id=target_tenant,
                    payload=payload,
                    max_attempts=int(body.get("max_attempts", 3)),
                )
                status = HTTPStatus.OK if res["deduplicated"] else HTTPStatus.CREATED
                self._send_json(status, res, request_id=req_id)
                return

            if path == "/api/outbox/dispatch" and method == "POST":
                body = self._read_json_body(allow_empty=True)
                req_tenant = body.get("tenant_id")
                target_tenant = str(req_tenant) if req_tenant else str(claims["tenant_id"])
                self.ctx.auth.require_permission(
                    claims, "outbox:dispatch", target_tenant=target_tenant, resource_type="outbox"
                )
                can_cross = "tenant:cross" in perms
                scope_tenant = None if (not req_tenant and can_cross) else target_tenant
                stats = self.ctx.pipeline.dispatch_outbox(
                    tenant_id=scope_tenant,
                    limit=int(body.get("limit", 50)),
                    base_backoff=float(body.get("base_backoff", 1.0)),
                    max_backoff=float(body.get("max_backoff", 60.0)),
                    simulate_flaky=bool(body.get("simulate_flaky", False)),
                    fail_count=int(body.get("fail_count", 0)),
                    now=float(body["now"]) if "now" in body else None,
                )
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "dispatched",
                        "stats": stats,
                        "metrics": self.ctx.pipeline.get_outbox_metrics(tenant_id=scope_tenant),
                    },
                    request_id=req_id,
                )
                return

            if path == "/api/outbox/replay-dlq" and method == "POST":
                body = self._read_json_body(allow_empty=True)
                event_id = body.get("event_id")
                target_tenant: str | None = body.get("tenant_id")
                if event_id:
                    with self.ctx.db.lock:
                        row = self.ctx.db.conn.execute(
                            "SELECT tenant_id FROM outbox_events WHERE event_id = ?", (str(event_id),)
                        ).fetchone()
                    if row is None:
                        raise OrderNotFoundError(f"Outbox event '{event_id}' not found")
                    target_tenant = str(row["tenant_id"])
                check_tenant = target_tenant or str(claims["tenant_id"])
                self.ctx.auth.require_permission(
                    claims,
                    "outbox:replay",
                    target_tenant=check_tenant,
                    resource_type="outbox_dlq",
                    resource_id=str(event_id) if event_id else "batch",
                )
                can_cross = "tenant:cross" in perms
                scope_tenant = None if (not event_id and not target_tenant and can_cross) else check_tenant
                res = self.ctx.pipeline.replay_dead_letter(
                    event_id=str(event_id) if event_id else None,
                    tenant_id=scope_tenant,
                    actor=str(claims["username"]),
                    reset_attempts=bool(body.get("reset_attempts", True)),
                )
                self._send_json(HTTPStatus.OK, res, request_id=req_id)
                return

            # --- Domain 4: Dual SCD2 Time-Travel & Auditor ---
            if path == "/api/scd2/as-of" and method == "GET":
                scope_tenant = self._scope_tenant(claims, query, "scd2:read")
                ts_param = (query.get("ts") or query.get("as_of") or ["2026-12-01T00:25:00Z"])[0]
                table = (query.get("table") or ["both"])[0].lower()
                key = (query.get("key") or [None])[0] or None
                payload: dict[str, Any] = {"as_of": ts_param, "table": table}
                if table in {"both", "truck"}:
                    payload["trucks"] = self.ctx.pipeline.lookup_truck_as_of(
                        ts_param, tenant_id=scope_tenant, truck_id=key
                    )
                if table in {"both", "shipment"}:
                    payload["shipments"] = self.ctx.pipeline.lookup_shipment_as_of(
                        ts_param, tenant_id=scope_tenant, shipment_id=key
                    )
                self._send_json(HTTPStatus.OK, payload, request_id=req_id)
                return

            if path == "/api/scd2/history" and method == "GET":
                scope_tenant = self._scope_tenant(claims, query, "scd2:read")
                table = (query.get("table") or ["truck"])[0].lower()
                key = (query.get("key") or [None])[0] or None
                if table == "truck":
                    rows = self.ctx.pipeline.get_truck_history(truck_id=key, tenant_id=scope_tenant)
                elif table == "shipment":
                    if not key:
                        raise ValueError("key query parameter is required for shipment history")
                    rows = self.ctx.pipeline.get_shipment_history(key, tenant_id=scope_tenant)
                else:
                    raise ValueError("table must be 'truck' or 'shipment'")
                self._send_json(HTTPStatus.OK, {"table": table, "key": key, "history": rows}, request_id=req_id)
                return

            if path == "/api/scd2/trucks" and method == "GET":
                scope_tenant = self._scope_tenant(claims, query, "scd2:read")
                trucks = self.ctx.pipeline.list_current_trucks(tenant_id=scope_tenant)
                self._send_json(HTTPStatus.OK, {"trucks": trucks, "count": len(trucks)}, request_id=req_id)
                return

            if path == "/api/scd2/seed-shipments" and method == "POST":
                body = self._read_json_body(allow_empty=True)
                target_tenant = str(body.get("tenant_id") or claims["tenant_id"])
                self.ctx.auth.require_permission(
                    claims, "scd2:write", target_tenant=target_tenant, resource_type="dim_shipment_scd2"
                )
                res = self.ctx.pipeline.seed_sample_shipments(
                    tenant_id=target_tenant, actor=str(claims["username"])
                )
                self._send_json(HTTPStatus.OK, res, request_id=req_id)
                return

            if path == "/api/scd2/audit" and method == "GET":
                scope_tenant = self._scope_tenant(claims, query, "scd2:read")
                report = self.ctx.pipeline.audit_scd2(tenant_id=scope_tenant)
                self._send_json(HTTPStatus.OK, report, request_id=req_id)
                return

            # --- Domain 5: Recommender & RBAC Audit Log ---
            if path == "/api/recommend" and method == "GET":
                self.ctx.auth.require_permission(claims, "recommender:read", resource_type="recommender")
                user_id = (query.get("user_id") or [None])[0] or None
                skills_raw = (query.get("skills") or [None])[0] or None
                skills = [s.strip() for s in skills_raw.split(",") if s.strip()] if skills_raw else None
                city = (query.get("city") or [None])[0] or None
                seniority = (query.get("seniority") or ["mid"])[0]
                top_k = int((query.get("k") or ["5"])[0])
                res = self.ctx.recommender.recommend(
                    user_id=user_id, skills=skills, city=city, seniority=seniority, top_k=top_k
                )
                res["sample_users"] = self.ctx.recommender.list_sample_users(limit=15)
                self._send_json(HTTPStatus.OK, res, request_id=req_id)
                return

            if path == "/api/recommend/eval" and method == "GET":
                self.ctx.auth.require_permission(claims, "recommender:eval", resource_type="recommender")
                top_k = max(1, min(int((query.get("k") or ["5"])[0]), 20))
                force = (query.get("force") or ["0"])[0] in {"1", "true", "yes"}
                res = self.ctx.recommender.train_and_evaluate(top_k=top_k, force=force)
                self._send_json(HTTPStatus.OK, res, request_id=req_id)
                return

            if path == "/api/audit-logs" and method == "GET":
                scope_tenant = self._scope_tenant(claims, query, "audit:read")
                event_type = (query.get("event_type") or [None])[0] or None
                limit = int((query.get("limit") or ["100"])[0])
                logs = self.ctx.auth.list_audit_logs(
                    tenant_id=scope_tenant, event_type=event_type, limit=limit
                )
                self._send_json(HTTPStatus.OK, {"logs": logs, "count": len(logs)}, request_id=req_id)
                return

            # --- Preserved 知远 multi-platform offline contract ---
            if path == "/api/nasa/apod" and method == "GET":
                self.ctx.auth.require_permission(claims, "nasa:read", resource_type="nasa_apod")
                self._handle_apod(query, req_id)
                return

            self._send_error_json(
                HTTPStatus.NOT_FOUND, "not_found", f"Route {method} {path} not found", request_id=req_id
            )
        except AuthorizationError as exc:
            self._resp_status = 403
            self._send_error_json(HTTPStatus.FORBIDDEN, "forbidden", str(exc), request_id=req_id, trace_id=trace_id)
        except (AuthenticationError, AuthError) as exc:
            self._resp_status = 401
            self.ctx.db.write_audit_log(
                "auth.unauthorized",
                actor=None,
                tenant_id=None,
                resource_type="http",
                resource_id=f"{method} {path}",
                outcome="denied",
                trace_id=trace_id,
                detail={"reason": str(exc)},
            )
            self._send_error_json(HTTPStatus.UNAUTHORIZED, "unauthorized", str(exc), request_id=req_id, trace_id=trace_id)
        except (OrderNotFoundError, AlertNotFoundError) as exc:
            self._resp_status = 404
            self._send_error_json(HTTPStatus.NOT_FOUND, "not_found", str(exc), request_id=req_id, trace_id=trace_id)
        except (InvalidStateTransitionError, ConflictError) as exc:
            self._resp_status = 409
            self._send_error_json(HTTPStatus.CONFLICT, "conflict", str(exc), request_id=req_id, trace_id=trace_id)
        except ValueError as exc:
            self._resp_status = 400
            self._send_error_json(HTTPStatus.BAD_REQUEST, "bad_request", str(exc), request_id=req_id, trace_id=trace_id)
        except Exception as exc:  # pragma: no cover - defensive boundary
            self._resp_status = 500
            self._send_error_json(
                HTTPStatus.INTERNAL_SERVER_ERROR,
                "internal_error",
                f"Unexpected error: {type(exc).__name__}",
                request_id=req_id,
                trace_id=trace_id,
            )
        finally:
            dur = time.perf_counter() - t0
            self.ctx.metrics.inc_counter(
                "ops_http_requests_total",
                labels={"method": method, "route": metric_route, "status": str(self._resp_status)},
            )
            self.ctx.metrics.observe_histogram(
                "ops_http_request_duration_seconds",
                dur,
                labels={"method": method, "route": metric_route},
            )

    @staticmethod
    def _parse_truck_event(raw: Any) -> TruckEvent:
        if not isinstance(raw, dict):
            raise ValueError("Each telemetry event must be a JSON object")
        return TruckEvent(
            event_id=str(raw["event_id"]),
            truck_id=str(raw["truck_id"]),
            event_time=float(raw["event_time"]),
            speed_kmh=float(raw["speed_kmh"]),
            fuel_pct=float(raw["fuel_pct"]),
            corridor_deviation_m=float(raw["corridor_deviation_m"]),
            lat=float(raw.get("lat", 0.0)),
            lon=float(raw.get("lon", 0.0)),
            route_id=str(raw.get("route_id", "R-UNKNOWN")),
        )

    def _handle_apod(self, query: dict[str, list[str]], req_id: str) -> None:
        meta = {
            "source": "offline_mock",
            "client_contract": "zhiyuan-apod-v1",
            "note": "Offline mock matching NASA APOD schema for Web (React) and Mobile (Flutter go-router).",
        }
        count_raw = (query.get("count") or [None])[0]
        if count_raw is not None:
            count = int(count_raw)
            if count < 1 or count > len(OFFLINE_APOD_CATALOG):
                raise ValueError(f"count must be between 1 and {len(OFFLINE_APOD_CATALOG)}")
            items = [{**item, "_meta": meta} for item in OFFLINE_APOD_CATALOG[:count]]
            self._send_json(HTTPStatus.OK, {"items": items, "count": len(items), "_meta": meta}, request_id=req_id)
            return

        date_raw = (query.get("date") or [None])[0]
        selected = OFFLINE_APOD_CATALOG[0]
        if date_raw:
            for item in OFFLINE_APOD_CATALOG:
                if item["date"] == date_raw:
                    selected = item
                    break
            else:
                selected = {**OFFLINE_APOD_CATALOG[0], "date": date_raw}
        self._send_json(HTTPStatus.OK, {**selected, "_meta": meta}, request_id=req_id)


def create_platform_server(
    host: str = "127.0.0.1",
    port: int = 0,
    *,
    db_path: str | Path = "ops_platform.db",
    jwt_secret: str | None = None,
    seed_demo: bool = True,
    quiet: bool = True,
    pbkdf2_iterations: int = 120_000,
    rate_limit_rps: float = 200.0,
    rate_limit_burst: int = 400,
) -> tuple[ThreadingHTTPServer, PlatformContext]:
    """Instantiate unified ThreadingHTTPServer + single WAL OpsDatabase backing ALL services."""
    db = OpsDatabase(db_path)
    auth = OpsAuthService(db, jwt_secret=jwt_secret, pbkdf2_iterations=pbkdf2_iterations)
    gis = GeoGISService(db)
    pipeline = OpsPipelineService(db, gis=gis)
    payment_breaker = CircuitBreaker(name="payment-gateway", failure_threshold=3, recovery_timeout_s=15.0)
    saga = InventorySagaService(db, pipeline, payment_breaker=payment_breaker)
    recommender = RecommenderService(db)
    rate_limiter = TokenBucketRateLimiter(rate_per_sec=rate_limit_rps, burst=rate_limit_burst)
    metrics = MetricsRegistry()
    metrics.register("ops_http_requests_total", "counter", "Total HTTP requests handled by gateway")
    metrics.register("ops_http_request_duration_seconds", "histogram", "HTTP request latency in seconds")
    metrics.register("ops_http_rate_limited_total", "counter", "Requests rejected with HTTP 429")
    metrics.register("ops_alerts_triggered_total", "counter", "Total real-time alerts emitted")
    metrics.register("ops_gis_fence_violations_total", "counter", "Total GIS restricted geo-fence violations")
    metrics.register("ops_saga_executions_total", "counter", "Total inventory saga executions by outcome")
    metrics.register("ops_outbox_queue", "gauge", "Transactional outbox counts by status")
    metrics.register("ops_db_table_rows", "gauge", "Row counts across unified SQLite WAL tables")
    metrics.register("ops_circuit_breaker_state", "gauge", "Circuit breaker state (0=CLOSED,1=HALF_OPEN,2=OPEN)")

    if seed_demo:
        auth.seed_default_users()
        gis.ensure_seeded("tenant-a")
        saga.ensure_seeded("tenant-a")
        recommender.ensure_seeded()
    context = PlatformContext(
        db=db,
        auth=auth,
        pipeline=pipeline,
        recommender=recommender,
        gis=gis,
        saga=saga,
        rate_limiter=rate_limiter,
        metrics=metrics,
        payment_breaker=payment_breaker,
        demo_mode=seed_demo,
        quiet=quiet,
    )
    server = _PlatformHTTPServer((host, port), context)
    return server, context
