"""Unified CLI for ops-lakehouse-platform (`demo`, `serve`, `audit-scd2`)."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from .auth import (
    DEMO_ACCOUNTS,
    InvalidTokenError,
    OpsAuthService,
    TokenRevokedError,
    b64url_encode,
    decode_jwt,
)
from .db import OpsDatabase
from .pipeline import (
    ConflictError,
    InvalidStateTransitionError,
    OpsPipelineService,
    generate_truck_telemetry,
)
from .recommender import RecommenderService
from .server import create_platform_server


def _http_json(
    method: str,
    url: str,
    *,
    body: dict[str, Any] | None = None,
    token: str | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, Any]]:
    req_headers: dict[str, str] = {"Accept": "application/json"}
    if token:
        req_headers["Authorization"] = f"Bearer {token}"
    if headers:
        req_headers.update(headers)
    data: bytes | None = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        req_headers["Content-Type"] = "application/json"
    req = Request(url, data=data, headers=req_headers, method=method)
    try:
        with urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


def run_demo(*, db_path: str | Path | None = None, use_temp: bool = True) -> dict[str, Any]:
    """Run FULL authenticated closed-loop verification across ALL 5 domains."""
    tmp_ctx = tempfile.TemporaryDirectory(prefix="ops_platform_demo_") if use_temp or not db_path else None
    actual_db = Path(tmp_ctx.name) / "ops_platform.db" if tmp_ctx is not None else Path(db_path)  # type: ignore[arg-type]

    try:
        server, ctx = create_platform_server(
            host="127.0.0.1",
            port=0,
            db_path=actual_db,
            seed_demo=True,
            quiet=True,
            pbkdf2_iterations=30_000,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base_url = f"http://127.0.0.1:{server.server_address[1]}"

        try:
            print("=== [1/6] Unified SQLite WAL + SSO/JWT/Tamper/Replay/RBAC ===")
            assert ctx.db.journal_mode == "wal", f"Expected WAL, got {ctx.db.journal_mode}"
            demo_pw = {u: pw for u, pw, *_ in DEMO_ACCOUNTS}
            op_pair = ctx.auth.authenticate("operator", demo_pw["operator"])
            admin_pair = ctx.auth.authenticate("platform_admin", demo_pw["platform_admin"])
            analyst_pair = ctx.auth.authenticate("analyst", demo_pw["analyst"])
            ext_pair = ctx.auth.authenticate("external", demo_pw["external"])

            # Verify JWT tampering & alg=none rejection
            parts = op_pair.access_token.split(".")
            bad_payload = b64url_encode(b'{"sub":"evil","exp":9999999999}')
            tampered = f"{parts[0]}.{bad_payload}.{parts[2]}"
            tamper_blocked = False
            try:
                ctx.auth.verify_access_token(tampered)
            except InvalidTokenError:
                tamper_blocked = True
            assert tamper_blocked

            alg_none_hdr = b64url_encode(b'{"alg":"none","typ":"JWT"}')
            alg_none = f"{alg_none_hdr}.{parts[1]}."
            alg_none_blocked = False
            try:
                decode_jwt(alg_none, ctx.auth.jwt_secret)
            except InvalidTokenError:
                alg_none_blocked = True
            assert alg_none_blocked

            # Verify refresh rotation & replay-triggered family revocation
            replay_pair = ctx.auth.authenticate("viewer", demo_pw["viewer"])
            rotated = ctx.auth.refresh_tokens(replay_pair.refresh_token)
            replay_blocked = False
            try:
                ctx.auth.refresh_tokens(replay_pair.refresh_token)
            except TokenRevokedError:
                replay_blocked = True
            assert replay_blocked
            sibling_blocked = False
            try:
                ctx.auth.refresh_tokens(rotated.refresh_token)
            except TokenRevokedError:
                sibling_blocked = True
            assert sibling_blocked
            print(f"  db=WAL ok | tamper_blocked={tamper_blocked} | alg_none_blocked={alg_none_blocked} | refresh_replay_revoked_family={replay_blocked and sibling_blocked}")

            print("=== [2/6] Orders Setup + Telemetry -> Alert -> Outbox -> SCD2 -> Order Escalation ===")
            ord_t2 = ctx.pipeline.create_order(
                idempotency_key="demo-ord-truck-002",
                tenant_id="tenant-a",
                department="logistics-ops",
                customer_name="华东冷链医药",
                item_code="COLD-VAX-500",
                quantity=10,
                amount_cents=258000,
                truck_id="TRUCK-002",
                actor="operator",
            )["order"]
            ctx.pipeline.transition_order(
                ord_t2["order_id"], "PROCESSING", actor="operator", expected_version=1, reason="dispatched"
            )
            ord_t6 = ctx.pipeline.create_order(
                idempotency_key="demo-ord-truck-006",
                tenant_id="tenant-a",
                department="logistics-ops",
                customer_name="西南精密电子",
                item_code="CHIP-BOX-200",
                quantity=4,
                amount_cents=192000,
                truck_id="TRUCK-006",
                actor="operator",
            )["order"]
            ctx.pipeline.transition_order(
                ord_t6["order_id"], "PROCESSING", actor="operator", expected_version=1, reason="dispatched"
            )

            events = generate_truck_telemetry(seed=42, num_trucks=6, steps=60)
            ing1 = ctx.pipeline.ingest_telemetry(events, tenant_id="tenant-a", escalate_orders=True, actor="operator")
            # Replay identical telemetry batch to verify zero double-alerts / zero double-outbox!
            ing_replay = ctx.pipeline.ingest_telemetry(events, tenant_id="tenant-a", escalate_orders=True, actor="operator")
            assert ing_replay["alerts_triggered"] == 0 and ing_replay["outbox_created"] == 0
            assert ing_replay["duplicate_events_skipped"] == len(events)

            ord_t2_after = ctx.pipeline.get_order(ord_t2["order_id"])
            ord_t6_after = ctx.pipeline.get_order(ord_t6["order_id"])
            print(
                f"  events={ing1['ingested']} alerts={ing1['alerts_triggered']} "
                f"(by_rule={ing1['alerts_by_rule']}) suppressed_cd={ing1['suppressed_cooldown']} "
                f"outbox_created={ing1['outbox_created']} scd2_transitions={ing1['scd2_transitions']} "
                f"recoveries={ing1['truck_recoveries']}"
            )
            print(
                f"  replay_idempotency: dup_skipped={ing_replay['duplicate_events_skipped']} "
                f"double_alerts={ing_replay['alerts_triggered']} double_outbox={ing_replay['outbox_created']}"
            )
            print(
                f"  auto_order_escalation: TRUCK-002->{ord_t2_after['status']}(v{ord_t2_after['version']}), "
                f"TRUCK-006->{ord_t6_after['status']}(v{ord_t6_after['version']}) "
                f"latency_ms={ing1['latency_ms']}"
            )

            print("=== [3/6] Order Optimistic Lock + Outbox Backoff + DLQ Isolation & Replay ===")
            stale_blocked = False
            try:
                ctx.pipeline.transition_order(
                    ord_t2["order_id"], "COMPLETED", actor="operator", expected_version=1, reason="stale"
                )
            except ConflictError:
                stale_blocked = True
            assert stale_blocked

            # Enqueue a flaky webhook (max_attempts=2) -> fail twice -> DEAD_LETTER -> manual replay -> DELIVERED!
            wh = ctx.pipeline.enqueue_webhook(
                source="erp-sync",
                idempotency_key="demo-flaky-webhook-1",
                event_type="erp.dispatch_confirm",
                aggregate_id=ord_t2["order_id"],
                tenant_id="tenant-a",
                payload={"order_id": ord_t2["order_id"]},
                max_attempts=2,
                now=1000.0,
            )
            assert wh["accepted"] is True
            flaky_t0 = ctx.pipeline.dispatch_outbox(
                limit=100, now=1000.0, base_backoff=2.0, simulate_flaky=True, fail_count=100
            )
            flaky_t2 = ctx.pipeline.dispatch_outbox(
                limit=100, now=1002.0, base_backoff=2.0, simulate_flaky=True, fail_count=100
            )
            dlq_before = ctx.pipeline.get_outbox_metrics(tenant_id="tenant-a")["dead_letter"]
            replay_res = ctx.pipeline.replay_dead_letter(
                tenant_id="tenant-a", actor="operator", reset_attempts=True, now=1010.0
            )
            # Deliver ALL ready events cleanly now (alert + recovery + order + webhook)
            drain_res = ctx.pipeline.dispatch_outbox(limit=200, now=time.time() + 10.0)
            metrics_final = ctx.pipeline.get_outbox_metrics(tenant_id="tenant-a")
            assert metrics_final["dead_letter"] == 0
            assert metrics_final["pending"] == 0
            print(
                f"  stale_lock_blocked={stale_blocked} | flaky_retried={flaky_t0['retried']} "
                f"dead_lettered={flaky_t2['dead_lettered']} (dlq_before={dlq_before}) "
                f"replayed={replay_res['replayed']} drained={drain_res['delivered']} "
                f"final_metrics={metrics_final}"
            )

            print("=== [4/6] Dual SCD2 Time-Travel & Invariant Auditor ===")
            seed_shp = ctx.pipeline.seed_sample_shipments(tenant_id="tenant-a", actor="analyst")
            audit = ctx.pipeline.audit_scd2(tenant_id="tenant-a")
            assert audit["is_valid"] is True
            t2_mid = ctx.pipeline.lookup_truck_as_of("2026-12-01T00:20:00Z", tenant_id="tenant-a", truck_id="TRUCK-002")
            t2_end = ctx.pipeline.lookup_truck_as_of("2026-12-01T00:55:00Z", tenant_id="tenant-a", truck_id="TRUCK-002")
            print(
                f"  shipments_seeded={seed_shp['seeded']} | audit_valid={audit['is_valid']} | "
                f"dim_truck_scd2(rows={audit['dim_truck_scd2']['total_rows']}, overlaps={audit['dim_truck_scd2']['overlapping_intervals']}, "
                f"multi_cur={audit['dim_truck_scd2']['multiple_current_keys']}) | "
                f"dim_shipment_scd2(rows={audit['dim_shipment_scd2']['total_rows']}, overlaps={audit['dim_shipment_scd2']['overlapping_intervals']}, "
                f"multi_cur={audit['dim_shipment_scd2']['multiple_current_keys']})"
            )
            print(
                f"  time_travel TRUCK-002: 00:20Z={t2_mid[0]['health_state']} -> 00:55Z={t2_end[0]['health_state']}"
            )

            print("=== [5/6] Multi-Way Recall + NumPy L2 LR Recommender (Zero Leakage) ===")
            rec_eval = ctx.recommender.train_and_evaluate(top_k=5)
            lr_m = rec_eval["metrics"]["lr_ranker"]
            tf_m = rec_eval["metrics"]["tfidf_baseline"]
            pop_m = rec_eval["metrics"]["popularity_baseline"]
            assert lr_m["auc"] > 0.70
            print(
                f"  loss={rec_eval['lr_training']['initial_loss']}->{rec_eval['lr_training']['final_loss']} "
                f"| LR(AUC={lr_m['auc']}, P@5={lr_m['precision@5']}, R@5={lr_m['recall@5']}, NDCG@5={lr_m['ndcg@5']}) "
                f"| TFIDF(AUC={tf_m['auc']}, NDCG@5={tf_m['ndcg@5']}) | POP(AUC={pop_m['auc']})"
            )
            print(f"  weights={rec_eval['lr_training']['weights']}")

            print("=== [6/7] GIS Geo-Fencing, Inventory Saga (20-Thread Race), Metrics & OpenAPI ===")
            gis_fc = ctx.gis.build_geojson(tenant_id="tenant-a")
            nearest = ctx.gis.find_nearest_trucks(30.5928, 114.3055, k=2, tenant_id="tenant-a")
            ctx.saga.set_stock(tenant_id="tenant-a", sku="DEMO-FLASH", name="Flash Demo SKU", available_qty=5, price_cents=1000)
            comp_res = ctx.saga.execute_order_saga(
                idempotency_key="demo-saga-comp",
                tenant_id="tenant-a",
                sku="DEMO-FLASH",
                qty=2,
                simulate_payment_fail=True,
                actor="operator",
            )
            assert comp_res["saga"]["status"] == "COMPENSATED"
            race_outcomes = []
            barrier = threading.Barrier(20)
            def _race(i: int) -> None:
                barrier.wait()
                r = ctx.saga.execute_order_saga(
                    idempotency_key=f"demo-race-{i}",
                    tenant_id="tenant-a",
                    sku="DEMO-FLASH",
                    qty=1,
                    actor=f"buyer-{i}",
                )
                race_outcomes.append(r["saga"]["status"])
            threads = [threading.Thread(target=_race, args=(i,)) for i in range(20)]
            for th in threads:
                th.start()
            for th in threads:
                th.join()
            flash_after = next(x for x in ctx.saga.list_inventory(tenant_id="tenant-a") if x["sku"] == "DEMO-FLASH")
            assert race_outcomes.count("COMPLETED") == 5 and flash_after["available_qty"] == 0
            print(
                f"  gis: features={len(gis_fc['features'])} fence_violations={ing1['geo_fence_violations']} "
                f"nearest={nearest[0]['truck_id']}({nearest[0]['distance_m']}m)"
            )
            print(
                f"  saga: compensated={comp_res['saga']['status']} | race(20t/5stock): "
                f"completed={race_outcomes.count('COMPLETED')} oos={race_outcomes.count('FAILED_OUT_OF_STOCK')} "
                f"final_qty={flash_after['available_qty']}"
            )

            print("=== [7/7] Live HTTP Gateway RBAC + /metrics + /openapi.json Smoke ===")
            c_unauth, _ = _http_json("GET", f"{base_url}/api/alerts")
            c_ext_ord, _ = _http_json("GET", f"{base_url}/api/orders", token=ext_pair.access_token)
            c_ext_apod, b_apod = _http_json("GET", f"{base_url}/api/nasa/apod?count=2", token=ext_pair.access_token)
            c_op_cross, _ = _http_json("GET", f"{base_url}/api/orders?tenant_id=tenant-b", token=op_pair.access_token)
            c_admin_audit, b_audit = _http_json("GET", f"{base_url}/api/audit-logs?limit=20", token=admin_pair.access_token)
            c_analyst_rec, _ = _http_json("GET", f"{base_url}/api/recommend/eval?k=5", token=analyst_pair.access_token)
            c_op_scd2, _ = _http_json("GET", f"{base_url}/api/scd2/audit", token=op_pair.access_token)
            c_op_alerts, _ = _http_json("GET", f"{base_url}/api/alerts", token=op_pair.access_token)
            c_gis, _ = _http_json("GET", f"{base_url}/api/gis/geojson", token=op_pair.access_token)
            c_inv, _ = _http_json("GET", f"{base_url}/api/inventory", token=op_pair.access_token)
            c_oa, b_oa = _http_json("GET", f"{base_url}/openapi.json")
            with urlopen(f"{base_url}/metrics", timeout=10) as mresp:
                metrics_txt = mresp.read().decode("utf-8")
                c_met = mresp.status
            assert "ops_http_requests_total" in metrics_txt and b_oa["openapi"] == "3.1.0"
            assert (c_unauth, c_ext_ord, c_ext_apod, c_op_cross, c_admin_audit, c_analyst_rec, c_op_scd2, c_op_alerts, c_gis, c_inv, c_oa, c_met) == (
                401, 403, 200, 403, 200, 200, 200, 200, 200, 200, 200, 200
            )
            print(
                f"  http: unauth={c_unauth}, ext_orders={c_ext_ord}, ext_apod={c_ext_apod} "
                f"({b_apod['_meta']['client_contract']}), cross_tenant={c_op_cross}, "
                f"alerts={c_op_alerts}, gis={c_gis}, inventory={c_inv}, scd2_audit={c_op_scd2}, "
                f"rec_eval={c_analyst_rec}, audit_logs={c_admin_audit} (rows={b_audit['count']}), "
                f"openapi={b_oa['openapi']}(paths={len(b_oa['paths'])}), metrics={c_met}"
            )
            print("=== DEMO COMPLETE: ALL v2.0 CLOSED-LOOP CHECKS PASSED ===")
            return {
                "journal_mode": ctx.db.journal_mode,
                "ingest": ing1,
                "replay": ing_replay,
                "outbox_metrics": metrics_final,
                "dlq_replayed": replay_res["replayed"],
                "scd2_audit": audit,
                "recommender": rec_eval["metrics"],
                "weights": rec_eval["lr_training"]["weights"],
                "gis_features": len(gis_fc["features"]),
                "saga_race_completed": race_outcomes.count("COMPLETED"),
                "saga_race_final_qty": int(flash_after["available_qty"]),
                "openapi_paths": len(b_oa["paths"]),
                "audit_log_count": ctx.db.table_counts()["audit_logs"],
            }
        finally:
            server.shutdown()
            server.server_close()
            ctx.close()
    finally:
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


def cmd_serve(args: argparse.Namespace) -> None:
    secret = os.environ.get("OPS_JWT_SECRET") or os.environ.get("SSO_JWT_SECRET")
    if secret is None:
        print("[warn] OPS_JWT_SECRET not set; using ephemeral in-process JWT secret for local dev.")
    server, ctx = create_platform_server(
        host=args.host,
        port=args.port,
        db_path=args.db,
        jwt_secret=secret,
        seed_demo=not args.no_seed_demo,
        quiet=False,
    )
    print(f"ops-lakehouse-platform listening on http://{args.host}:{args.port} (db={args.db}, mode={ctx.db.journal_mode})")
    if not args.no_seed_demo:
        print("Sandbox demo accounts enabled (disable with --no-seed-demo outside local testing).")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        server.shutdown()
        server.server_close()
        ctx.close()


def cmd_audit_scd2(args: argparse.Namespace) -> None:
    with OpsDatabase(args.db) as db:
        pipeline = OpsPipelineService(db)
        report = pipeline.audit_scd2(tenant_id=args.tenant)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    if not report["is_valid"]:
        sys.exit(1)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="python -m ops_platform.cli",
        description="Unified real-time observability, SCD2 lakehouse, outbox, SSO/RBAC, and recommender control plane.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run full closed-loop end-to-end demo across all 5 domains")
    p_demo.add_argument("--db", default=None, help="Optional SQLite DB file path (defaults to temp dir)")
    p_demo.add_argument("--keep-db", action="store_true", help="Persist demo DB when --db is provided")

    p_serve = sub.add_parser("serve", help="Start unified HTTP API gateway and 5-tab Ops Dashboard")
    p_serve.add_argument("--host", default="127.0.0.1")
    p_serve.add_argument("--port", type=int, default=8080)
    p_serve.add_argument("--db", default="ops_platform.db")
    p_serve.add_argument("--no-seed-demo", action="store_true")

    p_audit = sub.add_parser("audit-scd2", help="Run automated SCD2 integrity auditor on a DB file")
    p_audit.add_argument("--db", default="ops_platform.db")
    p_audit.add_argument("--tenant", default=None)

    args = parser.parse_args(argv)
    if args.command == "demo":
        run_demo(db_path=args.db, use_temp=not (args.db and args.keep_db))
    elif args.command == "serve":
        cmd_serve(args)
    elif args.command == "audit-scd2":
        cmd_audit_scd2(args)


if __name__ == "__main__":
    main()
