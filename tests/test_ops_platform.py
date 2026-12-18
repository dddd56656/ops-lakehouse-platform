"""Comprehensive unittest + pytest-compatible test suite for ops-lakehouse-platform."""

from __future__ import annotations

import ast
import json
from pathlib import Path
import re
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import yaml

from ops_platform.auth import (
    DEFAULT_ROLE_PERMISSIONS,
    DEMO_ACCOUNTS,
    InvalidTokenError,
    OpsAuthService,
    TokenExpiredError,
    TokenRevokedError,
    b64url_encode,
    decode_jwt,
    encode_jwt,
    hash_password,
    verify_password,
)
from ops_platform.cli import run_demo
from ops_platform.db import OpsDatabase
from ops_platform.geo_gis import (
    GeoGISService,
    UniformGridSpatialIndex,
    build_geojson_feature_collection,
    haversine_m,
    point_in_polygon,
)
from ops_platform.observability import (
    CircuitBreaker,
    CircuitBreakerOpenError,
    TokenBucketRateLimiter,
    parse_traceparent,
)
from ops_platform.openapi import build_openapi_spec
from ops_platform.pipeline import (
    ConflictError,
    InvalidStateTransitionError,
    OpsPipelineService,
    TruckEvent,
    compute_backoff_seconds,
    generate_truck_telemetry,
)
from ops_platform.recommender import (
    LogisticRegressionL2,
    RecommenderService,
    TfidfVectorizerLite,
    compute_roc_auc,
    ndcg_at_k,
    precision_at_k,
    recall_at_k,
)
from ops_platform.saga import InventorySagaService
from ops_platform.server import create_platform_server

REPO_ROOT = Path(__file__).resolve().parent.parent
DEMO_PW = {u: pw for u, pw, *_ in DEMO_ACCOUNTS}


def _http_call(
    method: str,
    url: str,
    *,
    body: dict | None = None,
    token: str | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict | str]:
    hdrs: dict[str, str] = {"Accept": "application/json"}
    if token:
        hdrs["Authorization"] = f"Bearer {token}"
    if headers:
        hdrs.update(headers)
    raw_body = None
    if body is not None:
        raw_body = json.dumps(body).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    req = Request(url, data=raw_body, headers=hdrs, method=method)
    try:
        with urlopen(req, timeout=15) as resp:
            ctype = resp.headers.get("Content-Type", "")
            text = resp.read().decode("utf-8")
            return resp.status, (json.loads(text) if "application/json" in ctype else text)
    except HTTPError as err:
        text = err.read().decode("utf-8")
        try:
            return err.code, json.loads(text)
        except json.JSONDecodeError:
            return err.code, text


class TestUnifiedDatabaseAndAuth(unittest.TestCase):
    def test_sqlite_wal_mode_and_unified_schema(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "ops_platform.db"
            with OpsDatabase(db_path) as db:
                self.assertEqual(db.journal_mode, "wal")
                tables = {
                    r[0]
                    for r in db.conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                }
                expected = {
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
                    "user_interactions",
                    "items",
                }
                self.assertTrue(expected.issubset(tables), f"Missing tables: {expected - tables}")

    def test_pbkdf2_hashing_and_no_plaintext_storage(self) -> None:
        h1 = hash_password("Secret#2026!", iterations=20_000)
        h2 = hash_password("Secret#2026!", iterations=20_000)
        self.assertNotEqual(h1, h2)
        self.assertTrue(verify_password("Secret#2026!", h1))
        self.assertFalse(verify_password("wrong", h1))
        self.assertFalse(verify_password("Secret#2026!", "md5$fake$hash"))

        with OpsDatabase(":memory:") as db:
            auth = OpsAuthService(db, pbkdf2_iterations=20_000)
            auth.register_user("alice", "Alice#Pass2026!", tenant_id="tenant-a", roles=["viewer"])
            stored = db.conn.execute("SELECT password_hash FROM users WHERE username='alice'").fetchone()[0]
            self.assertNotIn("Alice#Pass2026!", stored)
            self.assertTrue(stored.startswith("pbkdf2_sha256$20000$"))

    def test_jwt_tamper_alg_none_expiry_and_type_checks(self) -> None:
        secret = "unit-test-super-secret-key-2026"
        token = encode_jwt(
            {"iss": "ops-lakehouse-platform", "sub": "u1", "typ": "access", "exp": 2000, "nbf": 1000, "jti": "j1"},
            secret,
        )
        claims = decode_jwt(token, secret, now=1500, expected_type="access", issuer="ops-lakehouse-platform")
        self.assertEqual(claims["sub"], "u1")

        # Tampered payload rejected
        p0, _, p2 = token.split(".")
        tampered_payload = b64url_encode(b'{"sub":"admin","exp":9999}')
        tampered = f"{p0}.{tampered_payload}.{p2}"
        with self.assertRaises(InvalidTokenError):
            decode_jwt(tampered, secret, now=1500)

        # alg=none rejected
        alg_none_hdr = b64url_encode(b'{"alg":"none","typ":"JWT"}')
        alg_none = f"{alg_none_hdr}.{token.split('.')[1]}."
        with self.assertRaises(InvalidTokenError):
            decode_jwt(alg_none, secret, now=1500)

        # Wrong type / issuer / expiry rejected
        with self.assertRaises(InvalidTokenError):
            decode_jwt(token, secret, now=1500, expected_type="refresh")
        with self.assertRaises(InvalidTokenError):
            decode_jwt(token, secret, now=1500, issuer="wrong-iss")
        with self.assertRaises(TokenExpiredError):
            decode_jwt(token, secret, now=2001)
        with self.assertRaises(InvalidTokenError):
            decode_jwt(token, secret, now=999)

    def test_refresh_rotation_replay_family_revocation_and_commit_safe_audit(self) -> None:
        with OpsDatabase(":memory:") as db:
            auth = OpsAuthService(db, jwt_secret="secret-key-for-replay-test-1234", pbkdf2_iterations=20_000)
            auth.seed_default_users()
            # Ensure all 7 roles exist in matrix
            self.assertEqual(
                set(DEFAULT_ROLE_PERMISSIONS.keys()),
                {"platform_admin", "tenant_admin", "dept_operator", "analyst", "sync_worker", "viewer", "external_client"},
            )

            pair1 = auth.authenticate("operator", DEMO_PW["operator"], now=1000)
            pair2 = auth.refresh_tokens(pair1.refresh_token, now=1010)

            # Replaying old rotated refresh token MUST revoke entire family AND persist audit log!
            with self.assertRaises(TokenRevokedError):
                auth.refresh_tokens(pair1.refresh_token, now=1020)
            with self.assertRaises(TokenRevokedError):
                auth.refresh_tokens(pair2.refresh_token, now=1030)

            audits = db.list_audit_logs(event_type="auth.refresh_replay_detected")
            self.assertEqual(len(audits), 1)
            self.assertEqual(audits[0]["outcome"], "blocked")

            # Failed login audit must also commit cleanly outside exception path
            with self.assertRaises(Exception):
                auth.authenticate("operator", "WRONG!", now=1040)
            fails = db.list_audit_logs(event_type="auth.login_failed")
            self.assertEqual(len(fails), 1)

    def test_multi_tenant_rbac_matrix_isolation(self) -> None:
        with OpsDatabase(":memory:") as db:
            auth = OpsAuthService(db, jwt_secret="secret-key-for-rbac-test-123456", pbkdf2_iterations=20_000)
            auth.seed_default_users()
            op = auth.verify_access_token(auth.authenticate("operator", DEMO_PW["operator"]).access_token)
            admin = auth.verify_access_token(auth.authenticate("platform_admin", DEMO_PW["platform_admin"]).access_token)
            ext = auth.verify_access_token(auth.authenticate("external", DEMO_PW["external"]).access_token)

            auth.require_permission(op, "orders:write", target_tenant="tenant-a")
            with self.assertRaises(Exception):
                auth.require_permission(op, "orders:read", target_tenant="tenant-b")
            auth.require_permission(admin, "orders:read", target_tenant="tenant-b")
            auth.require_permission(ext, "nasa:read")
            with self.assertRaises(Exception):
                auth.require_permission(ext, "alerts:read")
            forbidden_logs = db.list_audit_logs(event_type="rbac.forbidden")
            self.assertEqual(len(forbidden_logs), 2)


class TestClosedLoopPipelineAndSCD2(unittest.TestCase):
    def test_end_to_end_telemetry_alert_outbox_scd2_order_bridge_and_idempotency(self) -> None:
        with OpsDatabase(":memory:") as db:
            pipe = OpsPipelineService(db)
            ord_t2 = pipe.create_order(
                idempotency_key="ord-key-t2",
                tenant_id="tenant-a",
                department="logistics-ops",
                customer_name="华东医药",
                item_code="VAX-1",
                quantity=2,
                amount_cents=50000,
                truck_id="TRUCK-002",
                actor="operator",
            )["order"]
            pipe.transition_order(ord_t2["order_id"], "PROCESSING", actor="operator", expected_version=1)

            events = generate_truck_telemetry(seed=42, num_trucks=6, steps=60)
            res = pipe.ingest_telemetry(events, tenant_id="tenant-a", escalate_orders=True)
            self.assertEqual(res["ingested"], 360)
            self.assertEqual(res["alerts_by_rule"]["low_fuel"], 6)
            self.assertEqual(res["alerts_by_rule"]["off_route"], 6)
            self.assertEqual(res["alerts_by_rule"]["prolonged_stop"], 2)
            self.assertGreaterEqual(res["alerts_by_rule"].get("geo_fence_violation", 0), 1)
            self.assertEqual(res["alerts_triggered"], 14 + res["geo_fence_violations"])

            # Baseline & single-sample glitch trucks produce 0 alerts
            by_truck = pipe.list_alerts(tenant_id="tenant-a")["summary"]["by_truck"]
            self.assertNotIn("TRUCK-001", by_truck)
            self.assertNotIn("TRUCK-005", by_truck)

            # Replaying exact same telemetry NEVER double-alerts, double-outbox, or double-escalates!
            replay = pipe.ingest_telemetry(events, tenant_id="tenant-a", escalate_orders=True)
            self.assertEqual(replay["alerts_triggered"], 0)
            self.assertEqual(replay["outbox_created"], 0)
            self.assertEqual(replay["duplicate_events_skipped"], 360)

            # Order linked to TRUCK-002 auto-escalated PROCESSING -> DELAYED (version 2 -> 3)
            after = pipe.get_order(ord_t2["order_id"])
            self.assertEqual(after["status"], "DELAYED")
            self.assertEqual(after["version"], 3)

            # Stale optimistic lock rejected & illegal transition rejected
            with self.assertRaises(ConflictError):
                pipe.transition_order(ord_t2["order_id"], "COMPLETED", actor="operator", expected_version=2)
            pipe.transition_order(ord_t2["order_id"], "COMPLETED", actor="operator", expected_version=3)
            with self.assertRaises(InvalidStateTransitionError):
                pipe.transition_order(ord_t2["order_id"], "PENDING", actor="operator", expected_version=4)

            # dim_truck_scd2 shows HEALTHY -> ALERTING -> RECOVERED for TRUCK-002
            t2_hist = pipe.get_truck_history("TRUCK-002", tenant_id="tenant-a")
            states = [row["health_state"] for row in t2_hist]
            self.assertEqual(states[0], "HEALTHY")
            self.assertIn("ALERTING", states)
            self.assertEqual(states[-1], "RECOVERED")

            # Time-travel verifies TRUCK-002 during fuel drain (00:20Z) vs post-refuel (00:55Z)
            mid = pipe.lookup_truck_as_of("2026-12-01T00:20:00Z", tenant_id="tenant-a", truck_id="TRUCK-002")
            end = pipe.lookup_truck_as_of("2026-12-01T00:55:00Z", tenant_id="tenant-a", truck_id="TRUCK-002")
            self.assertEqual(mid[0]["health_state"], "ALERTING")
            self.assertEqual(end[0]["health_state"], "RECOVERED")

            # Even submitting NEW event_ids with identical timestamps cannot double-alert!
            dup_new_id = [
                TruckEvent(
                    event_id=f"replayed-{ev.event_id}",
                    truck_id=ev.truck_id,
                    event_time=ev.event_time,
                    speed_kmh=ev.speed_kmh,
                    fuel_pct=ev.fuel_pct,
                    corridor_deviation_m=ev.corridor_deviation_m,
                    lat=ev.lat,
                    lon=ev.lon,
                    route_id=ev.route_id,
                )
                for ev in events[:60]
            ]
            # Fresh detector instance simulates another worker re-ingesting same timestamps
            pipe2 = OpsPipelineService(db)
            rep2 = pipe2.ingest_telemetry(dup_new_id, tenant_id="tenant-a", escalate_orders=True)
            self.assertEqual(rep2["alerts_triggered"], 0)
            self.assertEqual(rep2["outbox_created"], 0)

            # Full SCD2 invariant audit passes with 0 defects
            audit = pipe.audit_scd2(tenant_id="tenant-a")
            self.assertTrue(audit["is_valid"])
            self.assertEqual(audit["dim_truck_scd2"]["overlapping_intervals"], 0)
            self.assertEqual(audit["dim_truck_scd2"]["multiple_current_keys"], 0)
            self.assertEqual(audit["dim_truck_scd2"]["invalid_intervals"], 0)

    def test_flaky_outbox_backoff_dlq_isolation_and_manual_replay(self) -> None:
        self.assertEqual([compute_backoff_seconds(i, base_seconds=2.0, max_seconds=10.0) for i in (1, 2, 3, 4)], [2.0, 4.0, 8.0, 10.0])

        with OpsDatabase(":memory:") as db:
            pipe = OpsPipelineService(db)
            enq = pipe.enqueue_webhook(
                source="wms",
                idempotency_key="wh-flaky-1",
                event_type="wms.shipped",
                aggregate_id="SHP-99",
                tenant_id="tenant-a",
                payload={"qty": 3},
                max_attempts=3,
                now=100.0,
            )
            self.assertTrue(enq["accepted"])
            # Duplicate webhook is deduplicated
            dup = pipe.enqueue_webhook(
                source="wms",
                idempotency_key="wh-flaky-1",
                event_type="wms.shipped",
                aggregate_id="SHP-99",
                tenant_id="tenant-a",
                payload={"qty": 3},
                now=101.0,
            )
            self.assertTrue(dup["deduplicated"])

            # Fail 1 -> retry at 100 + 2 = 102
            s1 = pipe.dispatch_outbox(now=100.0, base_backoff=2.0, simulate_flaky=True, fail_count=1)
            self.assertEqual((s1["retried"], s1["backoff_delays_s"]), (1, [2.0]))
            # Too early -> claimed 0
            self.assertEqual(pipe.dispatch_outbox(now=101.0)["claimed"], 0)
            # Fail 2 -> retry at 102 + 4 = 106
            s2 = pipe.dispatch_outbox(now=102.0, base_backoff=2.0, simulate_flaky=True, fail_count=1)
            self.assertEqual((s2["retried"], s2["backoff_delays_s"]), (1, [4.0]))
            # Fail 3 -> DEAD_LETTER
            s3 = pipe.dispatch_outbox(now=106.0, base_backoff=2.0, simulate_flaky=True, fail_count=1)
            self.assertEqual(s3["dead_lettered"], 1)
            self.assertEqual(pipe.get_outbox_metrics()["dead_letter"], 1)

            # Manual DLQ replay moves back to PENDING & increments replay_count
            rep = pipe.replay_dead_letter(event_id=enq["event_id"], tenant_id="tenant-a", actor="operator", now=110.0)
            self.assertEqual(rep["replayed"], 1)
            s4 = pipe.dispatch_outbox(now=110.0)
            self.assertEqual(s4["delivered"], 1)
            metrics = pipe.get_outbox_metrics()
            self.assertEqual((metrics["dead_letter"], metrics["delivered"], metrics["applied_total"], metrics["total_replays"]), (0, 1, 1, 1))
            self.assertEqual(len(db.list_audit_logs(event_type="outbox.dlq_replayed")), 1)

    def test_shipment_scd2_time_travel_and_tamper_detection(self) -> None:
        with OpsDatabase(":memory:") as db:
            pipe = OpsPipelineService(db)
            seeded = pipe.seed_sample_shipments(tenant_id="tenant-a")
            self.assertTrue(seeded["seeded"])
            self.assertTrue(pipe.audit_scd2(tenant_id="tenant-a")["is_valid"])
            # Day 3 SHP-1006 visible; Day 4 deleted-closed invisible
            self.assertEqual(len(pipe.lookup_shipment_as_of("2026-12-03", tenant_id="tenant-a", shipment_id="SHP-1006")), 1)
            self.assertEqual(len(pipe.lookup_shipment_as_of("2026-12-04", tenant_id="tenant-a", shipment_id="SHP-1006")), 0)
            self.assertEqual(len(pipe.get_shipment_history("SHP-1001", tenant_id="tenant-a")), 3)

            # Inject an overlapping row manually and confirm auditor catches it!
            db.conn.execute(
                """
                INSERT INTO dim_shipment_scd2
                    (tenant_id, shipment_id, truck_id, status, hub_city, cargo_weight_kg,
                     route_id, row_hash, valid_from, valid_to, is_current, created_at_batch, updated_at_batch)
                VALUES ('tenant-a', 'SHP-1001', 'TRUCK-001', 'BAD', 'X', 1.0, 'R', 'h', '2026-12-01', '2026-12-05', 0, 'x', 'x')
                """
            )
            bad_audit = pipe.audit_scd2(tenant_id="tenant-a")
            self.assertFalse(bad_audit["is_valid"])
            self.assertGreater(bad_audit["dim_shipment_scd2"]["overlapping_intervals"], 0)


class TestRecommenderZeroLeakage(unittest.TestCase):
    def test_math_primitives(self) -> None:
        vec = TfidfVectorizerLite()
        mat = vec.fit_transform(["kafka flink spark 数仓", "react typescript 前端"])
        self.assertEqual(mat.shape[0], 2)
        self.assertAlmostEqual(compute_roc_auc([0, 0, 1, 1], [0.1, 0.2, 0.8, 0.9]), 1.0)
        self.assertAlmostEqual(precision_at_k([1, 0, 1, 0], 2), 0.5)
        self.assertAlmostEqual(recall_at_k([1, 0, 1, 0], 4, 2), 0.25)
        self.assertAlmostEqual(ndcg_at_k([1, 0, 1], 3), (1.0 + 1.0 / 2.0) / (1.0 + 1.0 / 1.5849625007), places=4)
        lr = LogisticRegressionL2(epochs=20)
        import numpy as np
        lr.fit(np.array([[0.0], [1.0], [2.0], [3.0]]), np.array([0, 0, 1, 1]))
        self.assertLess(lr.loss_history[-1], lr.loss_history[0])

    def test_recommender_auc_above_070_and_zero_leakage_popularity_weight(self) -> None:
        with OpsDatabase(":memory:") as db:
            rec = RecommenderService(db)
            ev = rec.train_and_evaluate(top_k=5)
            lr_m = ev["metrics"]["lr_ranker"]
            self.assertGreater(lr_m["auc"], 0.70)
            self.assertGreater(lr_m["ndcg@5"], 0.65)
            self.assertLess(ev["lr_training"]["final_loss"], ev["lr_training"]["initial_loss"])
            # With LOO self-label subtraction, popularity prior weight stays near zero (no self-leakage!)
            self.assertLess(abs(ev["lr_training"]["weights"]["popularity"]), 0.25)

            ad_hoc = rec.recommend(skills=["kafka", "flink", "spark", "scd2"], city="上海", top_k=5)
            self.assertEqual(len(ad_hoc["recommendations"]), 5)
            self.assertEqual(ad_hoc["recommendations"][0]["domain"], "data_eng")


class TestLiveHTTPGatewayAndDashboard(unittest.TestCase):
    def test_full_http_gateway_rbac_across_all_5_domains(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            server, ctx = create_platform_server(
                host="127.0.0.1",
                port=0,
                db_path=Path(tmp) / "gw.db",
                seed_demo=True,
                quiet=True,
                pbkdf2_iterations=20_000,
            )
            th = threading.Thread(target=server.serve_forever, daemon=True)
            th.start()
            base = f"http://127.0.0.1:{server.server_address[1]}"
            try:
                # Dashboard HTML served with zero external CDN links
                code, html = _http_call("GET", f"{base}/")
                self.assertEqual(code, 200)
                self.assertIn("ops-lakehouse-platform", html)
                self.assertNotIn("https://cdn.", html)
                self.assertNotIn("http://cdn.", html)
                self.assertNotIn("fonts.googleapis.com", html)

                # Public /health reports WAL mode
                code, health = _http_call("GET", f"{base}/health")
                self.assertEqual(code, 200)
                self.assertEqual(health["db_journal_mode"], "wal")

                # 401 unauthenticated across all 5 domains
                for ep in ("/api/alerts", "/api/orders", "/api/outbox", "/api/scd2/audit", "/api/recommend", "/api/audit-logs", "/api/nasa/apod"):
                    c, _ = _http_call("GET", f"{base}{ep}")
                    self.assertEqual(c, 401, f"Expected 401 for {ep}")

                # Login multiple roles
                _, op_tok = _http_call("POST", f"{base}/auth/login", body={"username": "operator", "password": DEMO_PW["operator"]})
                _, ext_tok = _http_call("POST", f"{base}/auth/login", body={"username": "external", "password": DEMO_PW["external"]})
                _, an_tok = _http_call("POST", f"{base}/auth/login", body={"username": "analyst", "password": DEMO_PW["analyst"]})
                _, adm_tok = _http_call("POST", f"{base}/auth/login", body={"username": "platform_admin", "password": DEMO_PW["platform_admin"]})
                _, vw_tok = _http_call("POST", f"{base}/auth/login", body={"username": "viewer", "password": DEMO_PW["viewer"]})

                # 403 wrong role & cross-tenant isolation
                self.assertEqual(_http_call("GET", f"{base}/api/orders", token=ext_tok["access_token"])[0], 403)
                self.assertEqual(_http_call("POST", f"{base}/api/telemetry/simulate", token=vw_tok["access_token"], body={})[0], 403)
                self.assertEqual(_http_call("POST", f"{base}/api/outbox/replay-dlq", token=vw_tok["access_token"], body={})[0], 403)
                self.assertEqual(_http_call("GET", f"{base}/api/orders?tenant_id=tenant-b", token=op_tok["access_token"])[0], 403)
                self.assertEqual(_http_call("GET", f"{base}/api/audit-logs", token=op_tok["access_token"])[0], 403)

                # 200 authorized: 知远 APOD contract
                c_apod, b_apod = _http_call("GET", f"{base}/api/nasa/apod?count=2", token=ext_tok["access_token"])
                self.assertEqual(c_apod, 200)
                self.assertEqual(b_apod["_meta"]["client_contract"], "zhiyuan-apod-v1")

                # 201 order creation + 200 idempotent replay
                c1, o1 = _http_call(
                    "POST", f"{base}/api/orders", token=op_tok["access_token"],
                    headers={"Idempotency-Key": "http-ord-t2"},
                    body={"customer_name": "上海物流", "item_code": "BOX-1", "quantity": 1, "amount_cents": 1000, "truck_id": "TRUCK-002"},
                )
                c2, o2 = _http_call(
                    "POST", f"{base}/api/orders", token=op_tok["access_token"],
                    headers={"Idempotency-Key": "http-ord-t2"},
                    body={"customer_name": "上海物流", "item_code": "BOX-1", "quantity": 1, "amount_cents": 1000, "truck_id": "TRUCK-002"},
                )
                self.assertEqual((c1, c2, o2["deduplicated"]), (201, 200, True))
                oid = o1["order"]["order_id"]

                # Move to PROCESSING -> simulate telemetry -> auto-escalate to DELAYED!
                self.assertEqual(
                    _http_call("PATCH", f"{base}/api/orders/{oid}/status", token=op_tok["access_token"], body={"status": "PROCESSING", "expected_version": 1})[0],
                    200,
                )
                c_sim, b_sim = _http_call(
                    "POST", f"{base}/api/telemetry/simulate", token=op_tok["access_token"],
                    body={"num_trucks": 6, "steps": 60, "seed": 42, "escalate_orders": True},
                )
                self.assertEqual(c_sim, 200)
                self.assertGreaterEqual(b_sim["alerts_triggered"], 14)
                self.assertGreaterEqual(b_sim["geo_fence_violations"], 1)
                _, ord_after = _http_call("GET", f"{base}/api/orders/{oid}", token=op_tok["access_token"])
                self.assertEqual(ord_after["order"]["status"], "DELAYED")

                # Ack first alert + verify SCD2 seed/time-travel/audit + Outbox flaky -> DLQ -> replay
                _, al_body = _http_call("GET", f"{base}/api/alerts", token=op_tok["access_token"])
                aid = al_body["alerts"][0]["alert_id"]
                self.assertEqual(_http_call("POST", f"{base}/api/alerts/{aid}/ack", token=op_tok["access_token"])[0], 200)
                self.assertEqual(_http_call("POST", f"{base}/api/scd2/seed-shipments", token=op_tok["access_token"])[0], 200)
                c_aud, b_aud = _http_call("GET", f"{base}/api/scd2/audit", token=an_tok["access_token"])
                self.assertEqual(c_aud, 200)
                self.assertTrue(b_aud["is_valid"])
                self.assertEqual(_http_call("GET", f"{base}/api/scd2/as-of?ts=2026-12-01T00:20:00Z&table=truck", token=vw_tok["access_token"])[0], 200)

                # Recommender & audit logs
                c_rec, b_rec = _http_call("GET", f"{base}/api/recommend?skills=flink,kafka,spark&k=5", token=vw_tok["access_token"])
                self.assertEqual((c_rec, len(b_rec["recommendations"])), (200, 5))
                c_eval, b_eval = _http_call("GET", f"{base}/api/recommend/eval?k=5", token=an_tok["access_token"])
                self.assertEqual(c_eval, 200)
                self.assertGreater(b_eval["metrics"]["lr_ranker"]["auc"], 0.70)
                c_log, b_log = _http_call("GET", f"{base}/api/audit-logs?limit=50", token=adm_tok["access_token"])
                self.assertEqual(c_log, 200)
                self.assertGreater(b_log["count"], 5)

                # Refresh rotation + logout revocation over HTTP
                _, ref_new = _http_call("POST", f"{base}/auth/refresh", body={"refresh_token": vw_tok["refresh_token"]})
                self.assertEqual(
                    _http_call("POST", f"{base}/auth/refresh", body={"refresh_token": vw_tok["refresh_token"]})[0],
                    401,
                )
                self.assertEqual(
                    _http_call("POST", f"{base}/auth/logout", token=ref_new["access_token"], body={"refresh_token": ref_new["refresh_token"]})[0],
                    200,
                )
                self.assertEqual(_http_call("GET", f"{base}/auth/me", token=ref_new["access_token"])[0], 401)
            finally:
                server.shutdown()
                server.server_close()
                ctx.close()


class TestInfraAndBlueprintValidation(unittest.TestCase):
    def test_k8s_helm_pxc_lakehouse_yaml_json_ast_and_ci(self) -> None:
        # 6 K8s manifests
        k8s_files = sorted((REPO_ROOT / "infra" / "k8s").glob("*.yaml"))
        self.assertEqual(len(k8s_files), 6)
        for path in k8s_files:
            docs = list(yaml.safe_load_all(path.read_text(encoding="utf-8")))
            self.assertTrue(docs and all(isinstance(d, dict) and "kind" in d for d in docs), f"Invalid K8s YAML: {path}")

        # Helm v2 Chart + Go template balance + smoke render check
        chart_dir = REPO_ROOT / "infra" / "helm" / "ops-platform-chart"
        chart = yaml.safe_load((chart_dir / "Chart.yaml").read_text(encoding="utf-8"))
        self.assertEqual(chart["apiVersion"], "v2")
        self.assertEqual(chart["name"], "ops-platform-chart")
        values = yaml.safe_load((chart_dir / "values.yaml").read_text(encoding="utf-8"))
        self.assertIn("image", values)
        for tpl in (chart_dir / "templates").glob("*"):
            text = tpl.read_text(encoding="utf-8")
            self.assertEqual(text.count("{{"), text.count("}}"), f"Unbalanced braces in {tpl}")
            self.assertNotIn("platform_core", text)
            self.assertNotIn("app-chart", text)

        # PXC Compose, Lakehouse Compose, CI YAML
        for ypath in (
            REPO_ROOT / "infra" / "pxc" / "docker-compose.pxc.yml",
            REPO_ROOT / "infra" / "lakehouse" / "docker-compose.yml",
            REPO_ROOT / ".github" / "workflows" / "ci.yml",
        ):
            parsed = yaml.safe_load(ypath.read_text(encoding="utf-8"))
            self.assertIsInstance(parsed, dict, f"Invalid YAML: {ypath}")

        # Jenkinsfile contains all 5 stages
        jf = (REPO_ROOT / "infra" / "jenkins" / "Jenkinsfile").read_text(encoding="utf-8")
        for stage in ("Build", "Test", "Harbor Push", "Helm Rollout", "Rollback"):
            self.assertIn(f"stage('{stage}')", jf)

        # PySpark AST & DataX JSON & SQL blueprints
        spark_src = (REPO_ROOT / "infra" / "lakehouse" / "spark_streaming_job.py").read_text(encoding="utf-8")
        ast.parse(spark_src)
        datax = json.loads((REPO_ROOT / "infra" / "lakehouse" / "datax_job_example.json").read_text(encoding="utf-8"))
        self.assertIn("job", datax)
        for sql_name in ("clickhouse_ddl.sql", "flink_cdc_pipeline.sql", "hive_scd2_example.sql"):
            content = (REPO_ROOT / "infra" / "lakehouse" / "sql" / sql_name).read_text(encoding="utf-8")
            self.assertTrue(len(content.strip()) > 200 and re.search(r"CREATE TABLE", content, re.I))

    def test_cli_demo_end_to_end(self) -> None:
        summary = run_demo(use_temp=True)
        self.assertEqual(summary["journal_mode"], "wal")
        self.assertGreaterEqual(summary["ingest"]["alerts_triggered"], 14)
        self.assertGreaterEqual(summary["ingest"]["geo_fence_violations"], 1)
        self.assertEqual(summary["replay"]["alerts_triggered"], 0)
        self.assertEqual(summary["outbox_metrics"]["dead_letter"], 0)
        self.assertEqual(summary["dlq_replayed"], 1)
        self.assertTrue(summary["scd2_audit"]["is_valid"])
        self.assertGreater(summary["recommender"]["lr_ranker"]["auc"], 0.70)
        self.assertEqual(summary["saga_race_completed"], 5)
        self.assertEqual(summary["saga_race_final_qty"], 0)
        self.assertGreaterEqual(summary["openapi_paths"], 25)


class TestV2GISAndSagaAndObservability(unittest.TestCase):
    def test_geofence_ray_casting_haversine_spatial_index_and_geojson(self) -> None:
        square = ((30.0, 114.0), (30.0, 115.0), (31.0, 115.0), (31.0, 114.0))
        self.assertTrue(point_in_polygon(30.5, 114.5, square))
        self.assertFalse(point_in_polygon(32.0, 114.5, square))
        self.assertTrue(point_in_polygon(30.0, 114.5, square))  # boundary

        # ~1 degree latitude ≈ 111.19 km
        d_lat = haversine_m(30.0, 114.0, 31.0, 114.0)
        self.assertAlmostEqual(d_lat / 1000.0, 111.19, delta=0.5)

        # Uniform-grid k-nearest MUST match exact brute-force ranking
        import random
        rng = random.Random(123)
        idx = UniformGridSpatialIndex(cell_deg=0.5)
        pts = []
        for i in range(60):
            lat = 29.0 + rng.uniform(0.0, 4.0)
            lon = 113.0 + rng.uniform(0.0, 4.0)
            pts.append((f"P-{i:02d}", lat, lon))
            idx.insert(f"P-{i:02d}", lat, lon)
        q_lat, q_lon = 30.8, 114.9
        grid_res = [r["id"] for r in idx.k_nearest(q_lat, q_lon, k=5)]
        brute_res = [
            pid for pid, _, _ in sorted(pts, key=lambda x: (haversine_m(q_lat, q_lon, x[1], x[2]), x[0]))[:5]
        ]
        self.assertEqual(grid_res, brute_res)

        fc = build_geojson_feature_collection(
            [{"fence_id": "F1", "name": "Z", "fence_type": "restricted", "tenant_id": "tenant-a", "polygon": [[30.0, 114.0], [30.0, 115.0], [31.0, 115.0], [31.0, 114.0]]}],
            [{"truck_id": "T1", "lat": 30.5, "lon": 114.5, "health_state": "ALERTING"}],
        )
        self.assertEqual(fc["type"], "FeatureCollection")
        poly_coords = fc["features"][0]["geometry"]["coordinates"][0]
        self.assertEqual(poly_coords[0], poly_coords[-1])  # closed RFC 7946 ring
        self.assertEqual(poly_coords[0], [114.0, 30.0])  # [lon, lat] order

    def test_inventory_saga_compensation_and_20_thread_zero_oversell(self) -> None:
        with OpsDatabase(":memory:") as db:
            pipe = OpsPipelineService(db)
            saga = InventorySagaService(db, pipe)
            saga.set_stock(tenant_id="tenant-a", sku="RACE-5", name="Race SKU", available_qty=5, price_cents=2500)

            # Payment failure triggers automatic RELEASE_STOCK compensation
            comp = saga.execute_order_saga(
                idempotency_key="saga-comp-1",
                tenant_id="tenant-a",
                sku="RACE-5",
                qty=2,
                simulate_payment_fail=True,
                actor="tester",
            )
            self.assertEqual(comp["saga"]["status"], "COMPENSATED")
            self.assertEqual([s["step"] for s in comp["saga"]["steps"]], ["RESERVE_STOCK", "CREATE_PAYMENT_INTENT", "COMPENSATE_RELEASE_STOCK"])
            inv_mid = saga.list_inventory(tenant_id="tenant-a")[0]
            self.assertEqual((inv_mid["available_qty"], inv_mid["reserved_qty"]), (5, 0))

            # 20 concurrent threads vying for 5 items -> EXACTLY 5 COMPLETED, 15 FAILED_OUT_OF_STOCK, 0 negative!
            outcomes: list[str] = []
            lock = threading.Lock()
            barrier = threading.Barrier(20)

            def _worker(i: int) -> None:
                barrier.wait()
                r = saga.execute_order_saga(
                    idempotency_key=f"race-ord-{i}",
                    tenant_id="tenant-a",
                    sku="RACE-5",
                    qty=1,
                    actor=f"buyer-{i}",
                )
                with lock:
                    outcomes.append(r["saga"]["status"])

            threads = [threading.Thread(target=_worker, args=(i,)) for i in range(20)]
            for th in threads:
                th.start()
            for th in threads:
                th.join()

            self.assertEqual(outcomes.count("COMPLETED"), 5)
            self.assertEqual(outcomes.count("FAILED_OUT_OF_STOCK"), 15)
            inv_end = saga.list_inventory(tenant_id="tenant-a")[0]
            self.assertEqual((inv_end["available_qty"], inv_end["reserved_qty"]), (0, 0))

    def test_circuit_breaker_traceparent_metrics_openapi_and_rate_limit_429(self) -> None:
        # Circuit breaker state machine: CLOSED -> OPEN -> HALF_OPEN -> CLOSED
        fake_now = [100.0]
        cb = CircuitBreaker("test-pay", failure_threshold=2, recovery_timeout_s=10.0, clock=lambda: fake_now[0])
        self.assertEqual(cb.state, "CLOSED")
        for _ in range(2):
            with self.assertRaises(RuntimeError):
                cb.call(lambda: (_ for _ in ()).throw(RuntimeError("boom")))
        self.assertEqual(cb.state, "OPEN")
        with self.assertRaises(CircuitBreakerOpenError):
            cb.call(lambda: "nope")
        fake_now[0] = 111.0
        self.assertEqual(cb.state, "HALF_OPEN")
        self.assertEqual(cb.call(lambda: "ok"), "ok")
        self.assertEqual(cb.state, "CLOSED")

        # Token-bucket rate limiter
        rl = TokenBucketRateLimiter(rate_per_sec=1.0, burst=2, clock=lambda: fake_now[0])
        self.assertTrue(rl.allow("ip")[0])
        self.assertTrue(rl.allow("ip")[0])
        allowed, retry = rl.allow("ip")
        self.assertFalse(allowed)
        self.assertGreater(retry, 0.0)

        # W3C traceparent parsing
        tid, sid = parse_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        self.assertEqual(tid, "4bf92f3577b34da6a3ce929d0e0e4736")
        self.assertEqual(sid, "00f067aa0ba902b7")

        # OpenAPI 3.1.0 validation
        spec = build_openapi_spec()
        self.assertEqual(spec["openapi"], "3.1.0")
        self.assertIn("BearerAuth", spec["components"]["securitySchemes"])
        for req_path in ("/health", "/metrics", "/openapi.json", "/api/gis/geojson", "/api/saga/orders", "/api/recommend/eval"):
            self.assertIn(req_path, spec["paths"])

        # Live HTTP server: 429 rate limiting, traceparent header, /metrics exposition, /openapi.json
        with tempfile.TemporaryDirectory() as tmp:
            server, ctx = create_platform_server(
                host="127.0.0.1",
                port=0,
                db_path=Path(tmp) / "v2.db",
                seed_demo=True,
                quiet=True,
                pbkdf2_iterations=20_000,
                rate_limit_rps=0.1,
                rate_limit_burst=3,
            )
            th = threading.Thread(target=server.serve_forever, daemon=True)
            th.start()
            base = f"http://127.0.0.1:{server.server_address[1]}"
            try:
                # 1st..3rd allowed, 4th returns 429!
                statuses = []
                for _ in range(4):
                    c, _ = _http_call(
                        "GET",
                        f"{base}/api/alerts",
                        headers={"traceparent": "00-11112222333344445555666677778888-aaaabbbbccccdddd-01"},
                    )
                    statuses.append(c)
                self.assertEqual(statuses, [401, 401, 401, 429])

                # Trace ID persisted in audit_logs for unauthorized call
                logs = ctx.db.list_audit_logs(event_type="auth.unauthorized")
                self.assertTrue(any(l["trace_id"] == "11112222333344445555666677778888" for l in logs))

                # Prometheus /metrics endpoint (exempt from tight API limiter)
                with urlopen(f"{base}/metrics", timeout=10) as resp:
                    text = resp.read().decode("utf-8")
                    self.assertEqual(resp.status, 200)
                self.assertIn("# TYPE ops_http_requests_total counter", text)
                self.assertIn("# TYPE ops_http_request_duration_seconds histogram", text)
                self.assertIn('le="+Inf"', text)
                self.assertIn("ops_http_rate_limited_total", text)
                self.assertIn("ops_circuit_breaker_state", text)

                # Dashboard HTML includes inline SVG map & zero external CDN
                c_html, html = _http_call("GET", f"{base}/")
                self.assertEqual(c_html, 200)
                self.assertIn('id="gisMap"', html)
                self.assertNotIn("https://cdn.", html)
            finally:
                server.shutdown()
                server.server_close()
                ctx.close()


if __name__ == "__main__":
    unittest.main()
