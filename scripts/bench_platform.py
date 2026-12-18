"""Honest single-host throughput & latency benchmark for ops-lakehouse-platform.

Measures ONLY single-process Python 3.11 + SQLite WAL + localhost ThreadingHTTPServer
performance on deterministic synthetic data. Does NOT represent distributed Kafka/Spark,
multi-node MySQL PXC, or production K8s cluster SLAs.

Usage:
    PYTHONDONTWRITEBYTECODE=1 python scripts/bench_platform.py --out docs/bench_results.json
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import platform
import sys
import tempfile
import threading
import time
from typing import Any
from urllib.request import Request, urlopen

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from ops_platform.auth import DEMO_ACCOUNTS
from ops_platform.db import OpsDatabase
from ops_platform.pipeline import OpsPipelineService, generate_truck_telemetry
from ops_platform.saga import InventorySagaService
from ops_platform.server import create_platform_server


def _pct(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    pos = (len(ordered) - 1) * (pct / 100.0)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return round(ordered[lo], 4)
    return round(ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo), 4)


def _http_get(url: str, token: str | None = None) -> tuple[int, float]:
    hdrs = {"Accept": "application/json"}
    if token:
        hdrs["Authorization"] = f"Bearer {token}"
    req = Request(url, headers=hdrs, method="GET")
    t0 = time.perf_counter()
    with urlopen(req, timeout=15) as resp:
        resp.read()
        code = resp.status
    return code, (time.perf_counter() - t0) * 1000.0


def run_benchmark(
    *,
    num_trucks: int = 12,
    steps: int = 60,
    http_requests: int = 240,
    http_workers: int = 8,
    saga_threads: int = 20,
    saga_stock: int = 5,
) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="olp_bench_") as tmp:
        db_path = Path(tmp) / "bench.db"
        server, ctx = create_platform_server(
            host="127.0.0.1",
            port=0,
            db_path=db_path,
            seed_demo=True,
            quiet=True,
            pbkdf2_iterations=20_000,
            rate_limit_rps=50_000.0,
            rate_limit_burst=100_000,
        )
        th = threading.Thread(target=server.serve_forever, daemon=True)
        th.start()
        base = f"http://127.0.0.1:{server.server_address[1]}"
        demo_pw = {u: pw for u, pw, *_ in DEMO_ACCOUNTS}

        try:
            # 1. Pipeline telemetry + GIS geo-fence + Outbox + SCD2 ingest throughput
            events = generate_truck_telemetry(seed=42, num_trucks=num_trucks, steps=steps)
            t0 = time.perf_counter()
            ing = ctx.pipeline.ingest_telemetry(events, tenant_id="tenant-a", escalate_orders=True, check_geofences=True)
            ingest_s = time.perf_counter() - t0
            ingest_eps = round(len(events) / max(1e-9, ingest_s), 1)

            # 2. Multi-threaded HTTP gateway benchmark across core routes
            admin_token = ctx.auth.authenticate("platform_admin", demo_pw["platform_admin"]).access_token
            routes = [
                ("/health", None),
                ("/api/alerts?limit=50", admin_token),
                ("/api/gis/geojson?trails=0", admin_token),
                ("/api/gis/nearest?lat=30.5928&lon=114.3055&k=3", admin_token),
                ("/api/scd2/as-of?ts=2026-12-01T00:20:00Z&table=truck", admin_token),
                ("/api/recommend?skills=kafka,flink,spark&k=5", admin_token),
            ]
            # Warmup recommender cache once
            _http_get(f"{base}/api/recommend?skills=kafka,flink,spark&k=5", admin_token)

            latencies_ms: dict[str, list[float]] = {r[0]: [] for r in routes}
            errors = 0
            all_tasks = [routes[i % len(routes)] for i in range(http_requests)]

            def _worker(item: tuple[str, str | None]) -> tuple[str, int, float]:
                path, tok = item
                code, dt = _http_get(f"{base}{path}", tok)
                return path, code, dt

            t_http = time.perf_counter()
            with ThreadPoolExecutor(max_workers=http_workers) as pool:
                for path, code, dt in pool.map(_worker, all_tasks):
                    if code != 200:
                        errors += 1
                    latencies_ms[path].append(dt)
            http_total_s = time.perf_counter() - t_http
            all_lats = [v for vals in latencies_ms.values() for v in vals]

            # 3. Concurrent inventory saga flash-sale stress test
            ctx.saga.set_stock(
                tenant_id="tenant-a", sku="BENCH-FLASH", name="Benchmark Flash SKU", available_qty=saga_stock, price_cents=1000
            )
            barrier = threading.Barrier(saga_threads)

            def _race(idx: int) -> str:
                barrier.wait()
                res = ctx.saga.execute_order_saga(
                    idempotency_key=f"bench-race-{idx}",
                    tenant_id="tenant-a",
                    sku="BENCH-FLASH",
                    qty=1,
                    actor=f"bench-{idx}",
                )
                return str(res["saga"]["status"])

            t_saga = time.perf_counter()
            with ThreadPoolExecutor(max_workers=saga_threads) as pool:
                outcomes = list(pool.map(_race, range(saga_threads)))
            saga_s = time.perf_counter() - t_saga
            stock_after = next(
                it for it in ctx.saga.list_inventory(tenant_id="tenant-a") if it["sku"] == "BENCH-FLASH"
            )

            report: dict[str, Any] = {
                "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "environment": {
                    "os": platform.platform(),
                    "python": platform.python_version(),
                    "db_mode": ctx.db.journal_mode,
                    "scope_note": "Single-host localhost SQLite WAL benchmark; NOT a distributed cluster SLA.",
                },
                "pipeline_ingest": {
                    "events": len(events),
                    "elapsed_ms": round(ingest_s * 1000.0, 2),
                    "events_per_sec_end_to_end_wal": ingest_eps,
                    "alerts_triggered": ing["alerts_triggered"],
                    "geo_fence_violations": ing["geo_fence_violations"],
                    "outbox_created": ing["outbox_created"],
                    "scd2_transitions": ing["scd2_transitions"],
                    "detector_latency_ms": ing["latency_ms"],
                },
                "http_gateway": {
                    "workers": http_workers,
                    "requests": http_requests,
                    "errors": errors,
                    "elapsed_s": round(http_total_s, 3),
                    "req_per_sec": round(http_requests / max(1e-9, http_total_s), 1),
                    "overall_latency_ms": {
                        "mean": round(sum(all_lats) / max(1, len(all_lats)), 3),
                        "p50": _pct(all_lats, 50),
                        "p95": _pct(all_lats, 95),
                        "p99": _pct(all_lats, 99),
                        "max": round(max(all_lats), 3) if all_lats else 0.0,
                    },
                    "by_route_ms": {
                        path: {
                            "count": len(vals),
                            "p50": _pct(vals, 50),
                            "p95": _pct(vals, 95),
                            "p99": _pct(vals, 99),
                        }
                        for path, vals in latencies_ms.items()
                    },
                },
                "saga_concurrency": {
                    "threads": saga_threads,
                    "initial_stock": saga_stock,
                    "completed": outcomes.count("COMPLETED"),
                    "out_of_stock": outcomes.count("FAILED_OUT_OF_STOCK"),
                    "final_available_qty": int(stock_after["available_qty"]),
                    "final_reserved_qty": int(stock_after["reserved_qty"]),
                    "oversold": int(stock_after["available_qty"]) < 0 or outcomes.count("COMPLETED") != saga_stock,
                    "elapsed_ms": round(saga_s * 1000.0, 2),
                },
            }
            return report
        finally:
            server.shutdown()
            server.server_close()
            ctx.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Single-host benchmark for ops-lakehouse-platform")
    parser.add_argument("--out", default=None, help="Optional JSON output file path")
    parser.add_argument("--http-requests", type=int, default=240)
    parser.add_argument("--http-workers", type=int, default=8)
    args = parser.parse_args()

    report = run_benchmark(http_requests=args.http_requests, http_workers=args.http_workers)
    text = json.dumps(report, ensure_ascii=False, indent=2)
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(text + "\n", encoding="utf-8")
        print(f"Wrote benchmark report to {out_path}")
    print(text)


if __name__ == "__main__":
    main()
