"""OpenAPI 3.1.0 specification generator for ops-lakehouse-platform REST gateway."""

from __future__ import annotations

from typing import Any


def build_openapi_spec() -> dict[str, Any]:
    """Return a valid OpenAPI 3.1.0 document describing every platform endpoint."""
    auth_req = [{"BearerAuth": []}]
    std_errors = {
        "400": {"description": "Bad request / validation failure"},
        "401": {"description": "Missing, tampered, expired, or revoked Bearer JWT"},
        "403": {"description": "RBAC permission denied or cross-tenant violation"},
        "429": {"description": "Token-bucket rate limit exceeded"},
    }

    def op(summary: str, tag: str, *, secured: bool = True, extra_responses: dict[str, Any] | None = None, parameters: list[dict[str, Any]] | None = None, request_body: dict[str, Any] | None = None) -> dict[str, Any]:
        responses: dict[str, Any] = {"200": {"description": "OK"}}
        if secured:
            responses.update(std_errors)
        if extra_responses:
            responses.update(extra_responses)
        spec: dict[str, Any] = {"tags": [tag], "summary": summary, "responses": responses}
        if secured:
            spec["security"] = auth_req
        if parameters:
            spec["parameters"] = parameters
        if request_body:
            spec["requestBody"] = request_body
        return spec

    json_body = lambda props, req=(): {
        "required": True,
        "content": {
            "application/json": {
                "schema": {"type": "object", "properties": props, **({"required": list(req)} if req else {})}
            }
        },
    }

    return {
        "openapi": "3.1.0",
        "info": {
            "title": "ops-lakehouse-platform API",
            "version": "2.0.0",
            "description": (
                "Unified real-time observability, municipal GIS geo-fencing, inventory saga, "
                "transactional outbox/DLQ, dual SCD2 time-travel, SSO/RBAC, and L2 LR recommender control plane."
            ),
            "license": {"name": "MIT"},
        },
        "servers": [{"url": "/", "description": "Current gateway origin"}],
        "components": {
            "securitySchemes": {
                "BearerAuth": {
                    "type": "http",
                    "scheme": "bearer",
                    "bearerFormat": "JWT",
                    "description": "HS256 access token issued by POST /auth/login",
                }
            }
        },
        "paths": {
            "/health": {"get": op("Service health, WAL mode, and table counts", "System", secured=False)},
            "/metrics": {"get": op("Prometheus text exposition metrics (0.0.4)", "Observability", secured=False)},
            "/openapi.json": {"get": op("OpenAPI 3.1.0 specification", "Observability", secured=False)},
            "/auth/login": {
                "post": op(
                    "Authenticate with PBKDF2 password and issue HS256 JWT pair",
                    "Auth",
                    secured=False,
                    request_body=json_body({"username": {"type": "string"}, "password": {"type": "string"}}, ("username", "password")),
                    extra_responses={"401": {"description": "Invalid credentials"}},
                )
            },
            "/auth/refresh": {
                "post": op(
                    "Rotate refresh token (replay triggers whole-family revocation)",
                    "Auth",
                    secured=False,
                    request_body=json_body({"refresh_token": {"type": "string"}}, ("refresh_token",)),
                    extra_responses={"401": {"description": "Expired/revoked/replayed token"}},
                )
            },
            "/auth/logout": {"post": op("Revoke access JTI and/or refresh session family", "Auth", secured=False)},
            "/auth/me": {"get": op("Inspect active principal claims and expanded RBAC permissions", "Auth")},
            "/api/overview": {"get": op("Role-scoped platform overview snapshot", "System")},
            "/api/telemetry/ingest": {
                "post": op(
                    "Ingest truck telemetry batch (triggers alerts, GIS geo-fences, outbox, SCD2, order escalation)",
                    "Telemetry",
                    request_body=json_body({"events": {"type": "array"}, "escalate_orders": {"type": "boolean"}}),
                )
            },
            "/api/telemetry/simulate": {
                "post": op(
                    "Run deterministic truck telemetry simulation directly into closed-loop pipeline",
                    "Telemetry",
                    request_body=json_body({"num_trucks": {"type": "integer"}, "steps": {"type": "integer"}, "seed": {"type": "integer"}, "escalate_orders": {"type": "boolean"}}),
                )
            },
            "/api/telemetry/events": {"get": op("List recent telemetry events (tenant-scoped)", "Telemetry")},
            "/api/alerts": {"get": op("List alerts with latency percentiles and rule/severity breakdown", "Telemetry")},
            "/api/alerts/{alert_id}/ack": {
                "post": op("Acknowledge an open alert", "Telemetry", parameters=[{"name": "alert_id", "in": "path", "required": True, "schema": {"type": "string"}}])
            },
            "/api/gis/fences": {
                "get": op("List active municipal GIS geo-fences", "GIS"),
                "post": op(
                    "Create or update a geo-fence polygon",
                    "GIS",
                    request_body=json_body({"fence_id": {"type": "string"}, "name": {"type": "string"}, "fence_type": {"type": "string"}, "polygon": {"type": "array"}}, ("fence_id", "name", "fence_type", "polygon")),
                    extra_responses={"201": {"description": "Created"}},
                ),
            },
            "/api/gis/geojson": {"get": op("Build RFC 7946 GeoJSON FeatureCollection for fences, trucks, and trails", "GIS")},
            "/api/gis/nearest": {
                "get": op(
                    "Exact k-nearest-truck lookup via uniform-grid spatial index",
                    "GIS",
                    parameters=[
                        {"name": "lat", "in": "query", "required": True, "schema": {"type": "number"}},
                        {"name": "lon", "in": "query", "required": True, "schema": {"type": "number"}},
                        {"name": "k", "in": "query", "required": False, "schema": {"type": "integer"}},
                    ],
                )
            },
            "/api/orders": {
                "get": op("List orders (tenant-scoped; platform_admin sees all)", "Orders"),
                "post": op(
                    "Create idempotent order and atomic outbox event",
                    "Orders",
                    request_body=json_body({"customer_name": {"type": "string"}, "item_code": {"type": "string"}, "quantity": {"type": "integer"}, "amount_cents": {"type": "integer"}, "truck_id": {"type": "string"}}),
                    extra_responses={"201": {"description": "Created"}},
                ),
            },
            "/api/orders/{order_id}": {
                "get": op("Get order detail and transition history", "Orders", parameters=[{"name": "order_id", "in": "path", "required": True, "schema": {"type": "string"}}])
            },
            "/api/orders/{order_id}/status": {
                "patch": op(
                    "Transition order state with optimistic-lock version guard",
                    "Orders",
                    parameters=[{"name": "order_id", "in": "path", "required": True, "schema": {"type": "string"}}],
                    request_body=json_body({"status": {"type": "string"}, "expected_version": {"type": "integer"}, "reason": {"type": "string"}}, ("status",)),
                    extra_responses={"409": {"description": "Version conflict or illegal transition"}},
                )
            },
            "/api/inventory": {"get": op("List warehouse inventory SKUs (available/reserved/version)", "Saga")},
            "/api/saga/orders": {
                "get": op("List order saga instances and compensation traces", "Saga"),
                "post": op(
                    "Execute multi-step inventory reservation saga (RESERVE -> PAYMENT -> CONFIRM or RELEASE_STOCK)",
                    "Saga",
                    request_body=json_body({"sku": {"type": "string"}, "qty": {"type": "integer"}, "customer_name": {"type": "string"}, "simulate_payment_fail": {"type": "boolean"}}, ("sku", "qty")),
                    extra_responses={"201": {"description": "Saga completed"}, "409": {"description": "Compensated or out of stock"}},
                ),
            },
            "/api/outbox": {"get": op("List outbox events and queue metrics", "Outbox")},
            "/api/outbox/webhook": {"post": op("Idempotently enqueue external webhook into outbox", "Outbox")},
            "/api/outbox/dispatch": {"post": op("Dispatch pending outbox events with exponential backoff and circuit breaker", "Outbox")},
            "/api/outbox/replay-dlq": {"post": op("RBAC-protected manual DLQ replay back to PENDING", "Outbox")},
            "/api/scd2/as-of": {"get": op("Point-in-time historical snapshot query across dim_truck_scd2 and dim_shipment_scd2", "SCD2")},
            "/api/scd2/history": {"get": op("Full version timeline for truck or shipment SCD2 dimension", "SCD2")},
            "/api/scd2/trucks": {"get": op("Current health state rows from dim_truck_scd2", "SCD2")},
            "/api/scd2/seed-shipments": {"post": op("Seed 5-day sample shipment SCD2 snapshots", "SCD2")},
            "/api/scd2/audit": {"get": op("Automated zero-overlap / single-current SCD2 invariant auditor", "SCD2")},
            "/api/recommend": {"get": op("Live multi-way recall + NumPy L2 LR recommendation endpoint", "Recommender")},
            "/api/recommend/eval": {"get": op("User-level 70/30 evaluation metrics (AUC, P@K, R@K, NDCG@K, weights)", "Recommender")},
            "/api/audit-logs": {"get": op("Query commit-safe RBAC & security audit logs", "Audit")},
            "/api/nasa/apod": {"get": op("Offline 知远 multi-platform NASA APOD contract mock", "External")},
        },
    }
