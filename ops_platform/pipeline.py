"""Unified closed-loop pipeline engine for ops-lakehouse-platform.

Wires together into ONE atomic SQLite WAL database (`ops_platform.db`):
1. Sliding-window truck telemetry anomaly detection (`low_fuel`, `prolonged_stop`, `off_route`)
   with cooldown deduplication, late-event dropping, single-sample noise suppression, and
   latency percentiles (`mean/p50/p95/p99/max`).
2. Atomic Closed-Loop Bridge: EVERY newly triggered alert atomically writes:
   (a) a `PENDING` row in `outbox_events` (deterministic `idempotency_key = "alert:<alert_id>"`),
   (b) a real-time SCD2拉链表 transition in `dim_truck_scd2` (`HEALTHY -> ALERTING -> RECOVERED`),
   (c) optional linked Order escalation (`PROCESSING -> DELAYED`) with optimistic-lock `version`.
3. Transactional Outbox Dispatcher with idempotent `inbox_applied` guard, exponential backoff
   retry, simulated flaky consumer failure, `DEAD_LETTER` isolation, and manual DLQ replay.
4. Dual SCD2 Time-Travel (`as_of`) & Automated Integrity Auditor across BOTH
   `dim_shipment_scd2` (daily ISO date `[valid_from, valid_to)`) and
   `dim_truck_scd2` (real-time UTC timestamp `[valid_from, valid_to)`).
"""

from __future__ import annotations

from collections import Counter, defaultdict, deque
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
import hashlib
import json
import math
import random
import secrets
import sqlite3
import threading
import time
from typing import Any, Callable, Sequence

from .db import OpsDatabase
from .geo_gis import GeoGISService

OPEN_END_DATE = "9999-12-31"
OPEN_END_TS = "9999-12-31T23:59:59Z"

ORDER_STATES: frozenset[str] = frozenset(
    {"PENDING", "PROCESSING", "DELAYED", "COMPLETED", "CANCELLED", "FAILED"}
)

ORDER_TRANSITIONS: dict[str, frozenset[str]] = {
    "PENDING": frozenset({"PROCESSING", "CANCELLED"}),
    "PROCESSING": frozenset({"DELAYED", "COMPLETED", "FAILED", "CANCELLED"}),
    "DELAYED": frozenset({"PROCESSING", "COMPLETED", "FAILED", "CANCELLED"}),
    "FAILED": frozenset({"PROCESSING", "CANCELLED"}),
    "COMPLETED": frozenset(),
    "CANCELLED": frozenset(),
}


class PipelineError(Exception):
    """Base error for pipeline, outbox, order, and SCD2 operations."""


class OrderNotFoundError(PipelineError):
    """Order ID does not exist or is outside tenant scope."""


class AlertNotFoundError(PipelineError):
    """Alert ID does not exist or is outside tenant scope."""


class InvalidStateTransitionError(PipelineError):
    """Requested order transition violates the state machine."""


class ConflictError(PipelineError):
    """Optimistic-lock version conflict or invalid SCD2 batch transition."""


@dataclass(frozen=True)
class TruckEvent:
    event_id: str
    truck_id: str
    event_time: float  # epoch seconds
    speed_kmh: float
    fuel_pct: float
    corridor_deviation_m: float
    lat: float
    lon: float
    route_id: str


@dataclass(frozen=True)
class AlertRecord:
    alert_id: str
    tenant_id: str
    truck_id: str
    rule_name: str
    severity: str
    event_time: float
    event_ts_iso: str
    detected_at_ns: int
    processing_latency_ms: float
    metric_value: float
    threshold: float
    window_size: int
    message: str
    details_json: str


@dataclass(frozen=True)
class DetectorConfig:
    window_seconds: float = 600.0
    max_window_events: int = 30
    low_fuel_threshold_pct: float = 20.0
    low_fuel_critical_pct: float = 10.0
    low_fuel_min_samples: int = 2
    stop_speed_threshold_kmh: float = 3.0
    prolonged_stop_seconds: float = 300.0
    prolonged_stop_min_samples: int = 3
    off_route_threshold_m: float = 500.0
    off_route_critical_m: float = 1000.0
    off_route_min_samples: int = 2
    cooldown_seconds: float = 300.0
    recovery_clean_samples: int = 2

    def __post_init__(self) -> None:
        if self.window_seconds < self.prolonged_stop_seconds:
            raise ValueError("window_seconds must be >= prolonged_stop_seconds")
        if self.max_window_events < max(
            self.low_fuel_min_samples,
            self.prolonged_stop_min_samples,
            self.off_route_min_samples,
        ):
            raise ValueError("max_window_events must be >= all min_samples thresholds")


@dataclass(frozen=True)
class ShipmentSnapshot:
    shipment_id: str
    truck_id: str
    status: str
    hub_city: str
    cargo_weight_kg: float
    route_id: str


def epoch_to_iso(epoch_seconds: float) -> str:
    return datetime.fromtimestamp(float(epoch_seconds), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _validate_iso_date(value: str) -> str:
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError as exc:
        raise ValueError(f"Expected ISO date YYYY-MM-DD, got {value!r}") from exc


def _validate_iso_ts(value: str) -> str:
    raw = value.strip()
    if raw.endswith("Z"):
        normalized = raw[:-1] + "+00:00"
    else:
        normalized = raw
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError(f"Expected ISO-8601 timestamp, got {value!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def compute_backoff_seconds(
    attempts: int,
    *,
    base_seconds: float = 1.0,
    max_seconds: float = 60.0,
) -> float:
    if attempts < 1:
        return 0.0
    return min(float(max_seconds), float(base_seconds) * (2 ** (attempts - 1)))


def _percentile(values: Sequence[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    pos = (len(ordered) - 1) * (pct / 100.0)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return ordered[lo]
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo)


def _make_alert_id(tenant_id: str, truck_id: str, rule_name: str, event_time: float) -> str:
    digest = hashlib.sha256(
        f"{tenant_id}|{truck_id}|{rule_name}|{event_time:.3f}".encode("utf-8")
    ).hexdigest()
    return f"alr_{digest[:16]}"


def _shipment_row_hash(rec: ShipmentSnapshot) -> str:
    payload = {
        "truck_id": rec.truck_id,
        "status": rec.status,
        "hub_city": rec.hub_city,
        "cargo_weight_kg": round(float(rec.cargo_weight_kg), 3),
        "route_id": rec.route_id,
    }
    return hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _truck_state_hash(
    route_id: str,
    health_state: str,
    severity: str,
    active_rules: Sequence[str],
) -> str:
    payload = {
        "route_id": route_id,
        "health_state": health_state,
        "severity": severity,
        "active_rules": sorted(set(active_rules)),
    }
    return hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _max_severity(a: str, b: str) -> str:
    order = {"none": 0, "info": 1, "warning": 2, "critical": 3}
    return a if order.get(a, 0) >= order.get(b, 0) else b


def generate_truck_telemetry(
    seed: int = 42,
    num_trucks: int = 6,
    steps: int = 60,
    interval_seconds: float = 60.0,
    start_epoch: float = 1796083200.0,  # 2026-12-01T00:00:00Z
    event_id_prefix: str = "",
) -> list[TruckEvent]:
    """Generate deterministic logistics truck telemetry with realistic anomaly + recovery scenarios.

    - TRUCK-001: healthy highway cruise baseline (0 alerts)
    - TRUCK-002: sustained fuel drain -> warning -> critical -> refuel (recovers!)
    - TRUCK-003: prolonged unscheduled stop (> 8 minutes) -> resumes driving (recovers!)
    - TRUCK-004: sustained off-route detour (> 500m, escalating > 1000m) -> returns (recovers!)
    - TRUCK-005: isolated single-sample glitches (suppressed by sliding window: 0 alerts)
    - TRUCK-006: late-trip low fuel + off-route combined incident -> recovers!
    """
    if num_trucks < 1 or steps < 1:
        raise ValueError("num_trucks and steps must be positive integers")

    rng = random.Random(seed)
    routes = [
        ("R-WH-SH", 30.5928, 114.3055),
        ("R-SH-NJ", 31.2304, 121.4737),
        ("R-BJ-TJ", 39.9042, 116.4074),
        ("R-SZ-GZ", 22.5431, 114.0579),
        ("R-HZ-NB", 30.2741, 120.1551),
        ("R-CD-CQ", 30.5728, 104.0668),
    ]

    events: list[TruckEvent] = []
    for step in range(steps):
        ts = start_epoch + step * interval_seconds
        for idx in range(num_trucks):
            truck_id = f"TRUCK-{idx + 1:03d}"
            route_id, base_lat, base_lon = routes[idx % len(routes)]

            speed = 72.0 + rng.uniform(-6.0, 8.0)
            fuel = max(35.0, 88.0 - step * 0.45 + rng.uniform(-0.8, 0.8))
            deviation = abs(rng.gauss(35.0, 20.0))

            if idx == 1:  # TRUCK-002: low fuel -> critical -> refuel
                if step < 12:
                    fuel = 42.0 - step * 1.9
                elif step < 26:
                    fuel = max(5.5, 19.0 - (step - 12) * 1.1)
                else:
                    fuel = max(40.0, 92.0 - (step - 26) * 0.4)
            elif idx == 2:  # TRUCK-003: prolonged stop -> resumes
                if 15 <= step <= 26:
                    speed = rng.uniform(0.0, 1.8)
            elif idx == 3:  # TRUCK-004: off-route detour -> recovery -> second critical detour -> recovery
                if 20 <= step <= 28:
                    deviation = 680.0 + (step - 20) * 65.0
                elif 42 <= step <= 48:
                    deviation = 1120.0 + rng.uniform(0.0, 90.0)
            elif idx == 4:  # TRUCK-005: isolated single-sample glitches (no sustained anomaly)
                if step == 10:
                    fuel = 11.5
                elif step == 25:
                    deviation = 920.0
                elif step == 40:
                    speed = 0.0
            elif idx == 5:  # TRUCK-006: combined low fuel + off-route -> recovery
                if 30 <= step <= 45:
                    fuel = max(8.0, 18.5 - (step - 30) * 0.8)
                if 35 <= step <= 43:
                    deviation = 780.0 + rng.uniform(-20.0, 80.0)

            lat = round(base_lat + step * 0.006 + (deviation / 111_000.0), 6)
            lon = round(base_lon + step * 0.007, 6)
            event_id = f"{event_id_prefix}{truck_id}-{step:05d}"

            events.append(
                TruckEvent(
                    event_id=event_id,
                    truck_id=truck_id,
                    event_time=round(ts, 3),
                    speed_kmh=round(max(0.0, speed), 2),
                    fuel_pct=round(min(100.0, max(0.0, fuel)), 2),
                    corridor_deviation_m=round(max(0.0, deviation), 2),
                    lat=lat,
                    lon=lon,
                    route_id=route_id,
                )
            )
    return events


def build_sample_shipment_batches() -> list[tuple[str, list[ShipmentSnapshot], bool]]:
    """5 deterministic daily shipment batches covering insert, no-op, update, and delete-close."""
    day1 = [
        ShipmentSnapshot("SHP-1001", "TRUCK-001", "CREATED", "武汉", 1200.0, "R-WH-SH"),
        ShipmentSnapshot("SHP-1002", "TRUCK-002", "CREATED", "上海", 850.5, "R-SH-NJ"),
        ShipmentSnapshot("SHP-1003", "TRUCK-003", "IN_TRANSIT", "北京", 2100.0, "R-BJ-TJ"),
        ShipmentSnapshot("SHP-1004", "TRUCK-004", "IN_TRANSIT", "深圳", 640.0, "R-SZ-GZ"),
    ]
    day2 = [
        ShipmentSnapshot("SHP-1001", "TRUCK-001", "IN_TRANSIT", "合肥", 1200.0, "R-WH-SH"),
        ShipmentSnapshot("SHP-1002", "TRUCK-002", "DELAYED", "上海", 850.5, "R-SH-NJ"),
        ShipmentSnapshot("SHP-1003", "TRUCK-003", "DELAYED", "廊坊", 2100.0, "R-BJ-TJ"),
        ShipmentSnapshot("SHP-1004", "TRUCK-004", "IN_TRANSIT", "深圳", 640.0, "R-SZ-GZ"),
        ShipmentSnapshot("SHP-1005", "TRUCK-005", "CREATED", "杭州", 980.0, "R-HZ-NB"),
    ]
    day3 = [
        ShipmentSnapshot("SHP-1001", "TRUCK-001", "DELIVERED", "上海", 1200.0, "R-WH-SH"),
        ShipmentSnapshot("SHP-1002", "TRUCK-002", "IN_TRANSIT", "无锡", 865.0, "R-SH-NJ"),
        ShipmentSnapshot("SHP-1003", "TRUCK-003", "IN_TRANSIT", "天津", 2100.0, "R-BJ-TJ"),
        ShipmentSnapshot("SHP-1004", "TRUCK-004", "DELIVERED", "广州", 640.0, "R-SZ-GZ"),
        ShipmentSnapshot("SHP-1005", "TRUCK-005", "IN_TRANSIT", "绍兴", 980.0, "R-HZ-NB"),
        ShipmentSnapshot("SHP-1006", "TRUCK-006", "CREATED", "成都", 1500.0, "R-CD-CQ"),
    ]
    day4 = [
        ShipmentSnapshot("SHP-1001", "TRUCK-001", "DELIVERED", "上海", 1200.0, "R-WH-SH"),
        ShipmentSnapshot("SHP-1002", "TRUCK-002", "DELIVERED", "南京", 865.0, "R-SH-NJ"),
        ShipmentSnapshot("SHP-1003", "TRUCK-003", "DELIVERED", "天津", 2100.0, "R-BJ-TJ"),
        ShipmentSnapshot("SHP-1004", "TRUCK-004", "DELIVERED", "广州", 640.0, "R-SZ-GZ"),
        ShipmentSnapshot("SHP-1005", "TRUCK-005", "IN_TRANSIT", "宁波", 980.0, "R-HZ-NB"),
    ]
    day5 = [
        ShipmentSnapshot("SHP-1001", "TRUCK-001", "DELIVERED", "上海", 1200.0, "R-WH-SH"),
        ShipmentSnapshot("SHP-1002", "TRUCK-002", "DELIVERED", "南京", 865.0, "R-SH-NJ"),
        ShipmentSnapshot("SHP-1003", "TRUCK-003", "DELIVERED", "天津", 2100.0, "R-BJ-TJ"),
        ShipmentSnapshot("SHP-1004", "TRUCK-004", "DELIVERED", "广州", 640.0, "R-SZ-GZ"),
        ShipmentSnapshot("SHP-1005", "TRUCK-005", "DELIVERED", "宁波", 980.0, "R-HZ-NB"),
    ]
    return [
        ("2026-12-01", day1, False),
        ("2026-12-02", day2, False),
        ("2026-12-03", day3, False),
        ("2026-12-04", day4, True),
        ("2026-12-05", day5, False),
    ]


class SlidingWindowAlertDetector:
    """Stateful per-(tenant, truck) event-time sliding-window anomaly detector."""

    def __init__(self, config: DetectorConfig | None = None) -> None:
        self.config = config or DetectorConfig()
        self._windows: dict[tuple[str, str], deque[TruckEvent]] = defaultdict(deque)
        self._latest_ts: dict[tuple[str, str], float] = {}
        self._last_alert_ts: dict[tuple[str, str, str], float] = {}
        self.events_processed: int = 0
        self.late_events_dropped: int = 0
        self.suppressed_duplicates: int = 0
        self.alerts_emitted: int = 0
        self.latencies_ms: list[float] = []

    def process_event(
        self,
        event: TruckEvent,
        *,
        tenant_id: str = "tenant-a",
        record_stats: bool = True,
    ) -> tuple[list[AlertRecord], list[str], bool]:
        """Process one event; return (emitted_alerts, active_rule_names, dropped_as_late)."""
        start_ns = time.perf_counter_ns()
        key_truck = (tenant_id, event.truck_id)
        latest = self._latest_ts.get(key_truck)
        if latest is not None and event.event_time < latest - self.config.window_seconds:
            if record_stats:
                self.late_events_dropped += 1
            return [], [], True

        window = self._windows[key_truck]
        if latest is None or event.event_time >= latest:
            window.append(event)
            self._latest_ts[key_truck] = event.event_time
        else:
            ordered = sorted([*window, event], key=lambda item: item.event_time)
            window.clear()
            window.extend(ordered)

        cutoff = self._latest_ts[key_truck] - self.config.window_seconds
        while window and window[0].event_time < cutoff:
            window.popleft()
        while len(window) > self.config.max_window_events:
            window.popleft()

        candidates = self._evaluate_rules(event, list(window))
        end_ns = time.perf_counter_ns()
        latency_ms = (end_ns - start_ns) / 1_000_000.0
        if record_stats:
            self.events_processed += 1
            self.latencies_ms.append(latency_ms)

        active_rules = sorted({rule_name for rule_name, *_ in candidates})
        emitted: list[AlertRecord] = []
        ts_iso = epoch_to_iso(event.event_time)

        for rule_name, severity, metric_value, threshold, message, details in candidates:
            cd_key = (tenant_id, event.truck_id, rule_name)
            last_ts = self._last_alert_ts.get(cd_key)
            if last_ts is not None and (event.event_time - last_ts) < self.config.cooldown_seconds:
                if record_stats:
                    self.suppressed_duplicates += 1
                continue
            self._last_alert_ts[cd_key] = event.event_time
            if record_stats:
                self.alerts_emitted += 1
            emitted.append(
                AlertRecord(
                    alert_id=_make_alert_id(tenant_id, event.truck_id, rule_name, event.event_time),
                    tenant_id=tenant_id,
                    truck_id=event.truck_id,
                    rule_name=rule_name,
                    severity=severity,
                    event_time=event.event_time,
                    event_ts_iso=ts_iso,
                    detected_at_ns=end_ns,
                    processing_latency_ms=round(latency_ms, 4),
                    metric_value=round(metric_value, 3),
                    threshold=round(threshold, 3),
                    window_size=len(window),
                    message=message,
                    details_json=json.dumps(details, ensure_ascii=False, sort_keys=True),
                )
            )
        return emitted, active_rules, False

    def _evaluate_rules(
        self,
        latest: TruckEvent,
        window: Sequence[TruckEvent],
    ) -> list[tuple[str, str, float, float, str, dict[str, Any]]]:
        cfg = self.config
        triggers: list[tuple[str, str, float, float, str, dict[str, Any]]] = []

        fuel_tail = window[-cfg.low_fuel_min_samples :]
        if len(fuel_tail) >= cfg.low_fuel_min_samples and all(
            e.fuel_pct <= cfg.low_fuel_threshold_pct for e in fuel_tail
        ):
            avg_fuel = sum(e.fuel_pct for e in fuel_tail) / len(fuel_tail)
            severity = "critical" if latest.fuel_pct <= cfg.low_fuel_critical_pct else "warning"
            triggers.append(
                (
                    "low_fuel",
                    severity,
                    latest.fuel_pct,
                    cfg.low_fuel_threshold_pct,
                    f"{latest.truck_id} sustained low fuel: {latest.fuel_pct:.1f}% (avg={avg_fuel:.1f}%)",
                    {"avg_fuel_pct": round(avg_fuel, 2), "samples": len(fuel_tail), "route_id": latest.route_id},
                )
            )

        stop_suffix: list[TruckEvent] = []
        for ev in reversed(window):
            if ev.speed_kmh <= cfg.stop_speed_threshold_kmh:
                stop_suffix.append(ev)
            else:
                break
        if len(stop_suffix) >= cfg.prolonged_stop_min_samples:
            duration_s = stop_suffix[0].event_time - stop_suffix[-1].event_time
            if duration_s >= cfg.prolonged_stop_seconds:
                severity = "critical" if duration_s >= cfg.prolonged_stop_seconds * 2 else "warning"
                triggers.append(
                    (
                        "prolonged_stop",
                        severity,
                        duration_s,
                        cfg.prolonged_stop_seconds,
                        f"{latest.truck_id} prolonged stop for {duration_s:.0f}s (speed={latest.speed_kmh:.1f} km/h)",
                        {"stop_duration_s": round(duration_s, 1), "samples": len(stop_suffix), "route_id": latest.route_id},
                    )
                )

        route_tail = window[-cfg.off_route_min_samples :]
        if len(route_tail) >= cfg.off_route_min_samples and all(
            e.corridor_deviation_m >= cfg.off_route_threshold_m for e in route_tail
        ):
            max_dev = max(e.corridor_deviation_m for e in route_tail)
            severity = "critical" if latest.corridor_deviation_m >= cfg.off_route_critical_m else "warning"
            triggers.append(
                (
                    "off_route",
                    severity,
                    latest.corridor_deviation_m,
                    cfg.off_route_threshold_m,
                    f"{latest.truck_id} off-route deviation: {latest.corridor_deviation_m:.1f}m (max={max_dev:.1f}m)",
                    {"max_deviation_m": round(max_dev, 2), "samples": len(route_tail), "route_id": latest.route_id},
                )
            )

        return triggers

    def latency_stats_ms(self) -> dict[str, float]:
        if not self.latencies_ms:
            return {"mean": 0.0, "p50": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0}
        return {
            "mean": round(sum(self.latencies_ms) / len(self.latencies_ms), 4),
            "p50": round(_percentile(self.latencies_ms, 50), 4),
            "p95": round(_percentile(self.latencies_ms, 95), 4),
            "p99": round(_percentile(self.latencies_ms, 99), 4),
            "max": round(max(self.latencies_ms), 4),
        }


class OpsPipelineService:
    """Closed-loop observability + outbox + order workflow + dual SCD2 engine."""

    def __init__(
        self,
        db: OpsDatabase,
        *,
        detector_config: DetectorConfig | None = None,
        gis: GeoGISService | None = None,
    ) -> None:
        self.db = db
        self.config = detector_config or DetectorConfig()
        self.gis = gis or GeoGISService(db)
        self.detector = SlidingWindowAlertDetector(config=self.config)
        self._lock = threading.RLock()
        self._hydrated_tenants: set[str] = set()
        self._clean_streak: dict[tuple[str, str], int] = defaultdict(int)
        self._last_fence_alert_ts: dict[tuple[str, str, str], float] = {}
        self._flaky_failures_remaining = 0

    def _hydrate_tenant_locked(self, tenant_id: str) -> None:
        if tenant_id in self._hydrated_tenants:
            return
        rows = self.db.conn.execute(
            """
            SELECT event_id, truck_id, event_time, speed_kmh, fuel_pct,
                   corridor_deviation_m, lat, lon, route_id
            FROM telemetry_events
            WHERE tenant_id = ?
            ORDER BY event_time ASC, event_id ASC
            """,
            (tenant_id,),
        ).fetchall()
        for r in rows:
            ev = TruckEvent(
                event_id=r["event_id"],
                truck_id=r["truck_id"],
                event_time=float(r["event_time"]),
                speed_kmh=float(r["speed_kmh"]),
                fuel_pct=float(r["fuel_pct"]),
                corridor_deviation_m=float(r["corridor_deviation_m"]),
                lat=float(r["lat"]),
                lon=float(r["lon"]),
                route_id=r["route_id"],
            )
            self.detector.process_event(ev, tenant_id=tenant_id, record_stats=False)
        self._hydrated_tenants.add(tenant_id)

    # ------------------------------------------------------------------
    # Orders state machine & optimistic locking
    # ------------------------------------------------------------------
    @staticmethod
    def _order_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "order_id": row["order_id"],
            "idempotency_key": row["idempotency_key"],
            "tenant_id": row["tenant_id"],
            "department": row["department"],
            "customer_name": row["customer_name"],
            "item_code": row["item_code"],
            "quantity": int(row["quantity"]),
            "amount_cents": int(row["amount_cents"]),
            "truck_id": row["truck_id"],
            "status": row["status"],
            "version": int(row["version"]),
            "created_by": row["created_by"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    @staticmethod
    def _event_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "event_id": row["event_id"],
            "aggregate_type": row["aggregate_type"],
            "aggregate_id": row["aggregate_id"],
            "event_type": row["event_type"],
            "idempotency_key": row["idempotency_key"],
            "source": row["source"],
            "tenant_id": row["tenant_id"],
            "payload": json.loads(row["payload_json"]),
            "status": row["status"],
            "attempts": int(row["attempts"]),
            "max_attempts": int(row["max_attempts"]),
            "replay_count": int(row["replay_count"]),
            "next_retry_at": row["next_retry_at"],
            "last_error": row["last_error"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "delivered_at": row["delivered_at"],
        }

    def _insert_outbox_locked(
        self,
        conn: sqlite3.Connection,
        *,
        aggregate_type: str,
        aggregate_id: str,
        event_type: str,
        idempotency_key: str,
        source: str,
        tenant_id: str,
        payload: dict[str, Any],
        max_attempts: int = 3,
        trace_id: str | None = None,
        now: float,
    ) -> tuple[str | None, bool]:
        event_id = f"evt_{secrets.token_hex(8)}"
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO outbox_events
                (event_id, aggregate_type, aggregate_id, event_type, idempotency_key,
                 source, tenant_id, payload_json, status, attempts, max_attempts,
                 replay_count, next_retry_at, last_error, trace_id, created_at, updated_at, delivered_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, ?, 0, ?, NULL, ?, ?, ?, NULL)
            """,
            (
                event_id,
                aggregate_type,
                aggregate_id,
                event_type,
                idempotency_key,
                source,
                tenant_id,
                json.dumps(payload, ensure_ascii=False, sort_keys=True),
                int(max_attempts),
                now,
                trace_id,
                now,
                now,
            ),
        )
        if cur.rowcount == 1:
            return event_id, True
        row = conn.execute(
            "SELECT event_id FROM outbox_events WHERE idempotency_key = ?", (idempotency_key,)
        ).fetchone()
        return (str(row["event_id"]) if row else None), False

    def create_order(
        self,
        *,
        idempotency_key: str,
        tenant_id: str,
        department: str,
        customer_name: str,
        item_code: str,
        quantity: int,
        amount_cents: int,
        actor: str,
        truck_id: str | None = None,
        max_attempts: int = 3,
        now: float | None = None,
    ) -> dict[str, Any]:
        key = idempotency_key.strip()
        if not key:
            raise ValueError("idempotency_key is required")
        if int(quantity) <= 0:
            raise ValueError("quantity must be > 0")
        if int(amount_cents) < 0:
            raise ValueError("amount_cents must be >= 0")

        ts = time.time() if now is None else float(now)
        order_id = f"ord_{secrets.token_hex(8)}"
        clean_truck = truck_id.strip() if isinstance(truck_id, str) and truck_id.strip() else None

        with self.db.transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM orders WHERE idempotency_key = ?", (key,)
            ).fetchone()
            if existing is not None:
                return {"order": self._order_dict(existing), "deduplicated": True, "event_id": None}

            conn.execute(
                """
                INSERT INTO orders
                    (order_id, idempotency_key, tenant_id, department, customer_name,
                     item_code, quantity, amount_cents, truck_id, status, version,
                     created_by, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 1, ?, ?, ?)
                """,
                (
                    order_id,
                    key,
                    tenant_id,
                    department,
                    customer_name,
                    item_code,
                    int(quantity),
                    int(amount_cents),
                    clean_truck,
                    actor,
                    ts,
                    ts,
                ),
            )
            conn.execute(
                """
                INSERT INTO order_history
                    (order_id, from_state, to_state, actor, reason, version, created_at)
                VALUES (?, NULL, 'PENDING', ?, 'order_created', 1, ?)
                """,
                (order_id, actor, ts),
            )
            event_id, _ = self._insert_outbox_locked(
                conn,
                aggregate_type="order",
                aggregate_id=order_id,
                event_type="order.created",
                idempotency_key=f"outbox:{key}:v1",
                source="order-service",
                tenant_id=tenant_id,
                payload={
                    "order_id": order_id,
                    "tenant_id": tenant_id,
                    "department": department,
                    "customer_name": customer_name,
                    "item_code": item_code,
                    "quantity": int(quantity),
                    "amount_cents": int(amount_cents),
                    "truck_id": clean_truck,
                    "status": "PENDING",
                    "version": 1,
                },
                max_attempts=max_attempts,
                now=ts,
            )
            self.db.write_audit_log(
                "order.created",
                actor=actor,
                tenant_id=tenant_id,
                resource_type="order",
                resource_id=order_id,
                detail={"truck_id": clean_truck, "amount_cents": int(amount_cents)},
                now=ts,
                conn=conn,
            )
            row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        return {"order": self._order_dict(row), "deduplicated": False, "event_id": event_id}

    def get_order(self, order_id: str, *, tenant_id: str | None = None) -> dict[str, Any]:
        with self.db.lock:
            row = self.db.conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
            if row is None or (tenant_id is not None and row["tenant_id"] != tenant_id):
                raise OrderNotFoundError(f"Order '{order_id}' not found")
            hist = self.db.conn.execute(
                """
                SELECT from_state, to_state, actor, reason, version, created_at
                FROM order_history WHERE order_id = ? ORDER BY id ASC
                """,
                (order_id,),
            ).fetchall()
        order = self._order_dict(row)
        order["history"] = [dict(h) for h in hist]
        return order

    def list_orders(self, *, tenant_id: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        with self.db.lock:
            if tenant_id is not None:
                rows = self.db.conn.execute(
                    "SELECT * FROM orders WHERE tenant_id = ? ORDER BY created_at DESC LIMIT ?",
                    (tenant_id, limit),
                ).fetchall()
            else:
                rows = self.db.conn.execute(
                    "SELECT * FROM orders ORDER BY created_at DESC LIMIT ?",
                    (limit,),
                ).fetchall()
        return [self._order_dict(r) for r in rows]

    def _transition_order_locked(
        self,
        conn: sqlite3.Connection,
        order_id: str,
        target_state: str,
        *,
        actor: str,
        tenant_id: str | None = None,
        expected_version: int | None = None,
        reason: str = "",
        idempotency_key: str | None = None,
        source: str = "order-service",
        max_attempts: int = 3,
        trace_id: str | None = None,
        now: float,
    ) -> dict[str, Any]:
        target = target_state.strip().upper()
        if target not in ORDER_STATES:
            raise InvalidStateTransitionError(f"Unknown target order state: {target}")
        row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        if row is None or (tenant_id is not None and row["tenant_id"] != tenant_id):
            raise OrderNotFoundError(f"Order '{order_id}' not found")

        cur_state = str(row["status"])
        cur_version = int(row["version"])
        if expected_version is not None and cur_version != int(expected_version):
            raise ConflictError(
                f"Version conflict: expected {expected_version}, actual {cur_version}"
            )
        if target not in ORDER_TRANSITIONS[cur_state]:
            raise InvalidStateTransitionError(
                f"Cannot transition order from {cur_state} to {target}"
            )

        new_version = cur_version + 1
        upd = conn.execute(
            """
            UPDATE orders SET status = ?, version = ?, updated_at = ?
            WHERE order_id = ? AND version = ?
            """,
            (target, new_version, now, order_id, cur_version),
        )
        if upd.rowcount != 1:
            raise ConflictError(f"Concurrent update conflict on order '{order_id}'")

        conn.execute(
            """
            INSERT INTO order_history
                (order_id, from_state, to_state, actor, reason, version, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                order_id,
                cur_state,
                target,
                actor,
                reason or f"transition_to_{target.lower()}",
                new_version,
                now,
            ),
        )
        idem = idempotency_key or f"outbox:{order_id}:v{new_version}:{target}"
        event_id, _ = self._insert_outbox_locked(
            conn,
            aggregate_type="order",
            aggregate_id=order_id,
            event_type=f"order.{target.lower()}",
            idempotency_key=idem,
            source=source,
            tenant_id=str(row["tenant_id"]),
            payload={
                "order_id": order_id,
                "tenant_id": str(row["tenant_id"]),
                "truck_id": row["truck_id"],
                "from_state": cur_state,
                "to_state": target,
                "version": new_version,
                "actor": actor,
                "reason": reason,
            },
            max_attempts=max_attempts,
            trace_id=trace_id,
            now=now,
        )
        updated = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        return {"order": self._order_dict(updated), "event_id": event_id}

    def transition_order(
        self,
        order_id: str,
        to_state: str,
        *,
        actor: str,
        tenant_id: str | None = None,
        expected_version: int | None = None,
        reason: str = "",
        max_attempts: int = 3,
        now: float | None = None,
    ) -> dict[str, Any]:
        ts = time.time() if now is None else float(now)
        with self.db.transaction() as conn:
            result = self._transition_order_locked(
                conn,
                order_id,
                to_state,
                actor=actor,
                tenant_id=tenant_id,
                expected_version=expected_version,
                reason=reason,
                max_attempts=max_attempts,
                now=ts,
            )
            self.db.write_audit_log(
                f"order.{to_state.strip().lower()}",
                actor=actor,
                tenant_id=result["order"]["tenant_id"],
                resource_type="order",
                resource_id=order_id,
                detail={
                    "to_state": result["order"]["status"],
                    "version": result["order"]["version"],
                    "reason": reason,
                },
                now=ts,
                conn=conn,
            )
        return result

    # ------------------------------------------------------------------
    # Real-time truck telemetry -> alert -> outbox -> SCD2 -> order bridge
    # ------------------------------------------------------------------
    def _ensure_truck_scd2_initialized_locked(
        self,
        conn: sqlite3.Connection,
        tenant_id: str,
        event: TruckEvent,
        ts_iso: str,
    ) -> sqlite3.Row:
        cur = conn.execute(
            """
            SELECT * FROM dim_truck_scd2
            WHERE tenant_id = ? AND truck_id = ? AND is_current = 1
            """,
            (tenant_id, event.truck_id),
        ).fetchone()
        if cur is not None:
            return cur
        row_hash = _truck_state_hash(event.route_id, "HEALTHY", "none", [])
        conn.execute(
            """
            INSERT INTO dim_truck_scd2
                (tenant_id, truck_id, route_id, health_state, severity, active_rules_json,
                 last_alert_id, last_fuel_pct, last_speed_kmh, last_deviation_m,
                 row_hash, valid_from, valid_to, is_current, updated_reason)
            VALUES (?, ?, ?, 'HEALTHY', 'none', '[]', NULL, ?, ?, ?, ?, ?, ?, 1, 'initial_telemetry')
            """,
            (
                tenant_id,
                event.truck_id,
                event.route_id,
                event.fuel_pct,
                event.speed_kmh,
                event.corridor_deviation_m,
                row_hash,
                ts_iso,
                OPEN_END_TS,
            ),
        )
        return conn.execute(
            """
            SELECT * FROM dim_truck_scd2
            WHERE tenant_id = ? AND truck_id = ? AND is_current = 1
            """,
            (tenant_id, event.truck_id),
        ).fetchone()

    def _transition_truck_scd2_locked(
        self,
        conn: sqlite3.Connection,
        *,
        tenant_id: str,
        event: TruckEvent,
        ts_iso: str,
        health_state: str,
        severity: str,
        active_rules: Sequence[str],
        last_alert_id: str | None,
        reason: str,
    ) -> bool:
        cur = self._ensure_truck_scd2_initialized_locked(conn, tenant_id, event, ts_iso)
        sorted_rules = sorted(set(active_rules))
        new_hash = _truck_state_hash(event.route_id, health_state, severity, sorted_rules)
        if cur["row_hash"] == new_hash:
            return False

        # Preserve strict half-open interval invariant [valid_from, valid_to): valid_from < valid_to.
        if ts_iso <= str(cur["valid_from"]):
            # Same-tick or slightly out-of-order transition: merge safely in place without zero-width row.
            existing_rules = json.loads(cur["active_rules_json"])
            if cur["health_state"] == "ALERTING" and health_state == "ALERTING":
                merged_rules = sorted(set(existing_rules) | set(sorted_rules))
                merged_sev = _max_severity(str(cur["severity"]), severity)
                merged_hash = _truck_state_hash(event.route_id, "ALERTING", merged_sev, merged_rules)
                conn.execute(
                    """
                    UPDATE dim_truck_scd2
                    SET severity = ?, active_rules_json = ?, last_alert_id = ?,
                        last_fuel_pct = ?, last_speed_kmh = ?, last_deviation_m = ?,
                        row_hash = ?, updated_reason = ?
                    WHERE sk = ?
                    """,
                    (
                        merged_sev,
                        json.dumps(merged_rules, ensure_ascii=False),
                        last_alert_id or cur["last_alert_id"],
                        event.fuel_pct,
                        event.speed_kmh,
                        event.corridor_deviation_m,
                        merged_hash,
                        reason,
                        cur["sk"],
                    ),
                )
                return True
            if str(cur["valid_from"]) == ts_iso and cur["health_state"] == "HEALTHY" and health_state == "ALERTING":
                conn.execute(
                    """
                    UPDATE dim_truck_scd2
                    SET health_state = ?, severity = ?, active_rules_json = ?, last_alert_id = ?,
                        last_fuel_pct = ?, last_speed_kmh = ?, last_deviation_m = ?,
                        row_hash = ?, updated_reason = ?
                    WHERE sk = ?
                    """,
                    (
                        health_state,
                        severity,
                        json.dumps(sorted_rules, ensure_ascii=False),
                        last_alert_id,
                        event.fuel_pct,
                        event.speed_kmh,
                        event.corridor_deviation_m,
                        new_hash,
                        reason,
                        cur["sk"],
                    ),
                )
                return True
            return False

        conn.execute(
            """
            UPDATE dim_truck_scd2
            SET valid_to = ?, is_current = 0
            WHERE sk = ?
            """,
            (ts_iso, cur["sk"]),
        )
        conn.execute(
            """
            INSERT INTO dim_truck_scd2
                (tenant_id, truck_id, route_id, health_state, severity, active_rules_json,
                 last_alert_id, last_fuel_pct, last_speed_kmh, last_deviation_m,
                 row_hash, valid_from, valid_to, is_current, updated_reason)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
            """,
            (
                tenant_id,
                event.truck_id,
                event.route_id,
                health_state,
                severity,
                json.dumps(sorted_rules, ensure_ascii=False),
                last_alert_id,
                event.fuel_pct,
                event.speed_kmh,
                event.corridor_deviation_m,
                new_hash,
                ts_iso,
                OPEN_END_TS,
                reason,
            ),
        )
        return True

    def ingest_telemetry(
        self,
        events: Sequence[TruckEvent],
        *,
        tenant_id: str = "tenant-a",
        escalate_orders: bool = True,
        check_geofences: bool = True,
        actor: str = "telemetry-ingestor",
        trace_id: str | None = None,
        max_attempts: int = 3,
    ) -> dict[str, Any]:
        """Atomically ingest telemetry -> detect alerts & geo-fences -> outbox -> SCD2 -> escalate orders."""
        now_ts = time.time()
        ingested = 0
        duplicate_events_skipped = 0
        late_dropped = 0
        new_alerts: list[dict[str, Any]] = []
        duplicate_alerts_suppressed = 0
        outbox_created = 0
        scd2_transitions = 0
        recoveries = 0
        geo_fence_violations = 0
        orders_escalated: list[dict[str, Any]] = []

        if check_geofences:
            self.gis.ensure_seeded(tenant_id)

        with self._lock, self.db.transaction() as conn:
            self._hydrate_tenant_locked(tenant_id)
            for event in events:
                ts_iso = epoch_to_iso(event.event_time)
                # Store event idempotently first (replaying identical event_id is a strict no-op).
                ins_ev = conn.execute(
                    """
                    INSERT OR IGNORE INTO telemetry_events
                        (event_id, tenant_id, truck_id, event_time, event_ts_iso,
                         speed_kmh, fuel_pct, corridor_deviation_m, lat, lon, route_id, ingested_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event.event_id,
                        tenant_id,
                        event.truck_id,
                        float(event.event_time),
                        ts_iso,
                        float(event.speed_kmh),
                        float(event.fuel_pct),
                        float(event.corridor_deviation_m),
                        float(event.lat),
                        float(event.lon),
                        event.route_id,
                        now_ts,
                    ),
                )
                if ins_ev.rowcount == 0:
                    duplicate_events_skipped += 1
                    continue

                ingested += 1
                self._ensure_truck_scd2_initialized_locked(conn, tenant_id, event, ts_iso)
                emitted, active_rules, dropped = self.detector.process_event(event, tenant_id=tenant_id)
                if dropped:
                    late_dropped += 1
                    continue

                # Municipal GIS restricted geo-fence check (wired into same alert/outbox/SCD2 loop)
                if check_geofences:
                    hits = self.gis.check_restricted_violations(event.lat, event.lon, tenant_id=tenant_id)
                    if hits:
                        active_rules = sorted({*active_rules, "geo_fence_violation"})
                        for hit in hits:
                            cd_key = (tenant_id, event.truck_id, hit["fence_id"])
                            last_ts = self._last_fence_alert_ts.get(cd_key)
                            if last_ts is not None and (event.event_time - last_ts) < self.config.cooldown_seconds:
                                self.detector.suppressed_duplicates += 1
                                continue
                            self._last_fence_alert_ts[cd_key] = event.event_time
                            geo_fence_violations += 1
                            emitted.append(
                                AlertRecord(
                                    alert_id=_make_alert_id(
                                        tenant_id,
                                        event.truck_id,
                                        f"geo_fence_violation:{hit['fence_id']}",
                                        event.event_time,
                                    ),
                                    tenant_id=tenant_id,
                                    truck_id=event.truck_id,
                                    rule_name="geo_fence_violation",
                                    severity="critical",
                                    event_time=event.event_time,
                                    event_ts_iso=ts_iso,
                                    detected_at_ns=time.perf_counter_ns(),
                                    processing_latency_ms=0.05,
                                    metric_value=1.0,
                                    threshold=0.0,
                                    window_size=1,
                                    message=f"{event.truck_id} entered restricted geo-fence {hit['fence_id']} ({hit['name']})",
                                    details_json=json.dumps(
                                        {"fence_id": hit["fence_id"], "fence_name": hit["name"], "lat": event.lat, "lon": event.lon, "route_id": event.route_id},
                                        ensure_ascii=False,
                                        sort_keys=True,
                                    ),
                                )
                            )

                streak_key = (tenant_id, event.truck_id)
                if active_rules:
                    self._clean_streak[streak_key] = 0
                else:
                    self._clean_streak[streak_key] += 1

                for alert in emitted:
                    ins_alr = conn.execute(
                        """
                        INSERT OR IGNORE INTO alerts
                            (alert_id, tenant_id, truck_id, rule_name, severity,
                             event_time, event_ts_iso, detected_at_ns, processing_latency_ms,
                             metric_value, threshold, window_size, status, trace_id, message, details_json)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', ?, ?, ?)
                        """,
                        (
                            alert.alert_id,
                            tenant_id,
                            alert.truck_id,
                            alert.rule_name,
                            alert.severity,
                            alert.event_time,
                            alert.event_ts_iso,
                            alert.detected_at_ns,
                            alert.processing_latency_ms,
                            alert.metric_value,
                            alert.threshold,
                            alert.window_size,
                            trace_id,
                            alert.message,
                            alert.details_json,
                        ),
                    )
                    if ins_alr.rowcount == 0:
                        duplicate_alerts_suppressed += 1
                        continue

                    new_alerts.append(asdict(alert))

                    # (a) Atomic Transactional Outbox event with deterministic alert idempotency key.
                    _, created_evt = self._insert_outbox_locked(
                        conn,
                        aggregate_type="truck",
                        aggregate_id=alert.truck_id,
                        event_type="truck.alert.triggered",
                        idempotency_key=f"alert:{alert.alert_id}",
                        source="stream-alert-engine",
                        tenant_id=tenant_id,
                        payload={
                            "alert_id": alert.alert_id,
                            "truck_id": alert.truck_id,
                            "rule_name": alert.rule_name,
                            "severity": alert.severity,
                            "event_ts_iso": alert.event_ts_iso,
                            "metric_value": alert.metric_value,
                            "threshold": alert.threshold,
                            "message": alert.message,
                        },
                        max_attempts=max_attempts,
                        trace_id=trace_id,
                        now=now_ts,
                    )
                    if created_evt:
                        outbox_created += 1

                    # (b) Atomic SCD2拉链表 transition in dim_truck_scd2 (HEALTHY/RECOVERED -> ALERTING).
                    changed = self._transition_truck_scd2_locked(
                        conn,
                        tenant_id=tenant_id,
                        event=event,
                        ts_iso=ts_iso,
                        health_state="ALERTING",
                        severity=alert.severity,
                        active_rules=active_rules or [alert.rule_name],
                        last_alert_id=alert.alert_id,
                        reason=f"alert:{alert.rule_name}:{alert.severity}",
                    )
                    if changed:
                        scd2_transitions += 1

                    # (c) Optional automatic Order escalation on critical alerts (optimistic-lock guarded!).
                    if escalate_orders and alert.severity == "critical":
                        active_orders = conn.execute(
                            """
                            SELECT order_id, version FROM orders
                            WHERE tenant_id = ? AND truck_id = ? AND status = 'PROCESSING'
                            ORDER BY created_at ASC
                            """,
                            (tenant_id, alert.truck_id),
                        ).fetchall()
                        for ord_row in active_orders:
                            esc = self._transition_order_locked(
                                conn,
                                str(ord_row["order_id"]),
                                "DELAYED",
                                actor="alert-bridge",
                                tenant_id=tenant_id,
                                expected_version=int(ord_row["version"]),
                                reason=f"critical_{alert.rule_name}:{alert.alert_id}",
                                idempotency_key=f"order_escalation:{ord_row['order_id']}:v{int(ord_row['version']) + 1}:{alert.alert_id}",
                                source="alert-bridge",
                                max_attempts=max_attempts,
                                trace_id=trace_id,
                                now=now_ts,
                            )
                            orders_escalated.append(
                                {
                                    "order_id": esc["order"]["order_id"],
                                    "truck_id": alert.truck_id,
                                    "alert_id": alert.alert_id,
                                    "status": esc["order"]["status"],
                                    "version": esc["order"]["version"],
                                }
                            )
                            outbox_created += 1
                            self.db.write_audit_log(
                                "order.escalated_by_alert",
                                actor="alert-bridge",
                                tenant_id=tenant_id,
                                resource_type="order",
                                resource_id=esc["order"]["order_id"],
                                trace_id=trace_id,
                                detail={
                                    "truck_id": alert.truck_id,
                                    "alert_id": alert.alert_id,
                                    "rule_name": alert.rule_name,
                                    "new_version": esc["order"]["version"],
                                },
                                now=now_ts,
                                conn=conn,
                            )

                # Transition ALERTING -> RECOVERED after consecutive clean telemetry pings.
                if not active_rules and self._clean_streak[streak_key] >= self.config.recovery_clean_samples:
                    cur_truck = conn.execute(
                        "SELECT health_state FROM dim_truck_scd2 WHERE tenant_id = ? AND truck_id = ? AND is_current = 1",
                        (tenant_id, event.truck_id),
                    ).fetchone()
                    if cur_truck is not None and cur_truck["health_state"] == "ALERTING":
                        if self._transition_truck_scd2_locked(
                            conn,
                            tenant_id=tenant_id,
                            event=event,
                            ts_iso=ts_iso,
                            health_state="RECOVERED",
                            severity="none",
                            active_rules=[],
                            last_alert_id=None,
                            reason="telemetry_recovered",
                        ):
                            scd2_transitions += 1
                            recoveries += 1
                            _, rec_evt = self._insert_outbox_locked(
                                conn,
                                aggregate_type="truck",
                                aggregate_id=event.truck_id,
                                event_type="truck.recovered",
                                idempotency_key=f"recovery:{tenant_id}:{event.truck_id}:{ts_iso}",
                                source="stream-alert-engine",
                                tenant_id=tenant_id,
                                payload={
                                    "truck_id": event.truck_id,
                                    "event_ts_iso": ts_iso,
                                    "fuel_pct": event.fuel_pct,
                                    "speed_kmh": event.speed_kmh,
                                    "corridor_deviation_m": event.corridor_deviation_m,
                                },
                                max_attempts=max_attempts,
                                trace_id=trace_id,
                                now=now_ts,
                            )
                            if rec_evt:
                                outbox_created += 1

            if ingested > 0 or duplicate_events_skipped > 0:
                self.db.write_audit_log(
                    "telemetry.batch_ingested",
                    actor=actor,
                    tenant_id=tenant_id,
                    resource_type="telemetry",
                    trace_id=trace_id,
                    detail={
                        "received": len(events),
                        "ingested": ingested,
                        "duplicate_events_skipped": duplicate_events_skipped,
                        "alerts_triggered": len(new_alerts),
                        "geo_fence_violations": geo_fence_violations,
                        "outbox_created": outbox_created,
                        "scd2_transitions": scd2_transitions,
                        "orders_escalated": len(orders_escalated),
                    },
                    now=now_ts,
                    conn=conn,
                )

        by_rule = Counter(a["rule_name"] for a in new_alerts)
        by_sev = Counter(a["severity"] for a in new_alerts)
        return {
            "received": len(events),
            "ingested": ingested,
            "duplicate_events_skipped": duplicate_events_skipped,
            "late_events_dropped": late_dropped,
            "alerts_triggered": len(new_alerts),
            "geo_fence_violations": geo_fence_violations,
            "duplicate_alerts_suppressed": duplicate_alerts_suppressed,
            "suppressed_cooldown": self.detector.suppressed_duplicates,
            "alerts_by_rule": dict(sorted(by_rule.items())),
            "alerts_by_severity": dict(sorted(by_sev.items())),
            "outbox_created": outbox_created,
            "scd2_transitions": scd2_transitions,
            "truck_recoveries": recoveries,
            "orders_escalated": orders_escalated,
            "latency_ms": self.detector.latency_stats_ms(),
        }

    def list_telemetry(
        self,
        *,
        tenant_id: str | None = None,
        truck_id: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if tenant_id is not None:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        if truck_id is not None:
            clauses.append("truck_id = ?")
            params.append(truck_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(int(limit), 500)))
        with self.db.lock:
            rows = self.db.conn.execute(
                f"SELECT * FROM telemetry_events {where} ORDER BY event_time DESC, event_id DESC LIMIT ?",
                params,
            ).fetchall()
        return [dict(r) for r in rows]

    def list_alerts(
        self,
        *,
        tenant_id: str | None = None,
        severity: str | None = None,
        truck_id: str | None = None,
        limit: int = 100,
    ) -> dict[str, Any]:
        clauses: list[str] = []
        params: list[Any] = []
        if tenant_id is not None:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        if severity is not None:
            clauses.append("severity = ?")
            params.append(severity)
        if truck_id is not None:
            clauses.append("truck_id = ?")
            params.append(truck_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.db.lock:
            rows = self.db.conn.execute(
                f"SELECT * FROM alerts {where} ORDER BY event_time DESC, alert_id LIMIT ?",
                [*params, max(1, min(int(limit), 500))],
            ).fetchall()
            agg_rows = self.db.conn.execute(
                f"SELECT rule_name, severity, truck_id, processing_latency_ms FROM alerts {where}",
                params,
            ).fetchall()
            ev_count = int(
                self.db.conn.execute(
                    "SELECT COUNT(*) FROM telemetry_events" + (" WHERE tenant_id = ?" if tenant_id else ""),
                    ((tenant_id,) if tenant_id else ()),
                ).fetchone()[0]
            )

        items: list[dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            d["details"] = json.loads(d.pop("details_json"))
            items.append(d)

        by_rule = Counter(r["rule_name"] for r in agg_rows)
        by_sev = Counter(r["severity"] for r in agg_rows)
        by_truck = Counter(r["truck_id"] for r in agg_rows)
        latencies = self.detector.latencies_ms or [float(r["processing_latency_ms"]) for r in agg_rows]
        return {
            "alerts": items,
            "summary": {
                "total_events": ev_count,
                "total_alerts": len(agg_rows),
                "by_rule": dict(sorted(by_rule.items())),
                "by_severity": dict(sorted(by_sev.items())),
                "by_truck": dict(sorted(by_truck.items())),
                "suppressed_cooldown": self.detector.suppressed_duplicates,
                "late_events_dropped": self.detector.late_events_dropped,
                "latency_ms": (
                    self.detector.latency_stats_ms()
                    if self.detector.latencies_ms
                    else {
                        "mean": round(sum(latencies) / len(latencies), 4) if latencies else 0.0,
                        "p50": round(_percentile(latencies, 50), 4),
                        "p95": round(_percentile(latencies, 95), 4),
                        "p99": round(_percentile(latencies, 99), 4),
                        "max": round(max(latencies), 4) if latencies else 0.0,
                    }
                ),
            },
        }

    def ack_alert(self, alert_id: str, *, actor: str, tenant_id: str | None = None) -> dict[str, Any]:
        ts = time.time()
        with self.db.transaction() as conn:
            row = conn.execute("SELECT * FROM alerts WHERE alert_id = ?", (alert_id,)).fetchone()
            if row is None or (tenant_id is not None and row["tenant_id"] != tenant_id):
                raise AlertNotFoundError(f"Alert '{alert_id}' not found")
            conn.execute(
                "UPDATE alerts SET status = 'ACK', acknowledged_by = ?, acknowledged_at = ? WHERE alert_id = ?",
                (actor, ts, alert_id),
            )
            self.db.write_audit_log(
                "alert.acknowledged",
                actor=actor,
                tenant_id=str(row["tenant_id"]),
                resource_type="alert",
                resource_id=alert_id,
                detail={"truck_id": row["truck_id"], "rule_name": row["rule_name"]},
                now=ts,
                conn=conn,
            )
            updated = conn.execute("SELECT * FROM alerts WHERE alert_id = ?", (alert_id,)).fetchone()
        out = dict(updated)
        out["details"] = json.loads(out.pop("details_json"))
        return out

    # ------------------------------------------------------------------
    # Transactional Outbox, Idempotent Inbox, Backoff Retry & DLQ Replay
    # ------------------------------------------------------------------
    def enqueue_webhook(
        self,
        *,
        source: str,
        idempotency_key: str,
        event_type: str,
        aggregate_id: str,
        tenant_id: str,
        payload: dict[str, Any],
        max_attempts: int = 3,
        now: float | None = None,
    ) -> dict[str, Any]:
        key = idempotency_key.strip()
        if not key:
            raise ValueError("idempotency_key is required")
        ts = time.time() if now is None else float(now)
        with self.db.transaction() as conn:
            existing_inbox = conn.execute(
                "SELECT event_id FROM inbox_applied WHERE idempotency_key = ?", (key,)
            ).fetchone()
            if existing_inbox is not None:
                return {
                    "accepted": False,
                    "deduplicated": True,
                    "event_id": existing_inbox["event_id"],
                    "status": "DELIVERED",
                }
            event_id, created = self._insert_outbox_locked(
                conn,
                aggregate_type="external_sync",
                aggregate_id=aggregate_id,
                event_type=event_type,
                idempotency_key=key,
                source=source,
                tenant_id=tenant_id,
                payload=payload,
                max_attempts=max_attempts,
                now=ts,
            )
            if not created:
                row = conn.execute(
                    "SELECT status FROM outbox_events WHERE event_id = ?", (event_id,)
                ).fetchone()
                return {
                    "accepted": False,
                    "deduplicated": True,
                    "event_id": event_id,
                    "status": row["status"] if row else "PENDING",
                }
        return {"accepted": True, "deduplicated": False, "event_id": event_id, "status": "PENDING"}

    def dispatch_outbox(
        self,
        handler: Callable[[dict[str, Any]], Any] | None = None,
        *,
        tenant_id: str | None = None,
        now: float | None = None,
        limit: int = 50,
        base_backoff: float = 1.0,
        max_backoff: float = 60.0,
        simulate_flaky: bool = False,
        fail_count: int = 0,
    ) -> dict[str, Any]:
        """Claim ready PENDING outbox events, apply idempotently, retry with backoff, or DLQ."""
        ts = time.time() if now is None else float(now)
        stats: dict[str, Any] = {
            "claimed": 0,
            "delivered": 0,
            "skipped_duplicate": 0,
            "retried": 0,
            "dead_lettered": 0,
            "backoff_delays_s": [],
        }

        clauses = ["status = 'PENDING'", "next_retry_at <= ?"]
        params: list[Any] = [ts]
        if tenant_id is not None:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        params.append(max(1, min(int(limit), 200)))

        with self.db.transaction() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM outbox_events
                WHERE {' AND '.join(clauses)}
                ORDER BY created_at ASC, event_id ASC
                LIMIT ?
                """,
                params,
            ).fetchall()
            claimed: list[dict[str, Any]] = []
            for row in rows:
                new_attempts = int(row["attempts"]) + 1
                conn.execute(
                    """
                    UPDATE outbox_events
                    SET status = 'PROCESSING', attempts = ?, updated_at = ?
                    WHERE event_id = ?
                    """,
                    (new_attempts, ts, row["event_id"]),
                )
                ev = self._event_dict(row)
                ev["attempts"] = new_attempts
                ev["status"] = "PROCESSING"
                claimed.append(ev)

        stats["claimed"] = len(claimed)
        remaining_sim_failures = int(fail_count) if simulate_flaky else 0

        for ev in claimed:
            with self.db.lock:
                already_done = self.db.conn.execute(
                    "SELECT 1 FROM inbox_applied WHERE idempotency_key = ?",
                    (ev["idempotency_key"],),
                ).fetchone()
            if already_done is not None:
                with self.db.transaction() as conn:
                    conn.execute(
                        """
                        UPDATE outbox_events
                        SET status = 'DELIVERED', delivered_at = ?, updated_at = ?, last_error = NULL
                        WHERE event_id = ?
                        """,
                        (ts, ts, ev["event_id"]),
                    )
                stats["skipped_duplicate"] += 1
                continue

            try:
                if remaining_sim_failures > 0:
                    remaining_sim_failures -= 1
                    raise RuntimeError("simulated downstream timeout (503)")
                result = handler(ev) if handler is not None else {"ack": True}
                result_str = json.dumps(result, ensure_ascii=False) if result is not None else "ok"
            except Exception as exc:
                err_msg = f"{type(exc).__name__}: {exc}"
                with self.db.transaction() as conn:
                    if ev["attempts"] >= ev["max_attempts"]:
                        conn.execute(
                            """
                            UPDATE outbox_events
                            SET status = 'DEAD_LETTER', last_error = ?, updated_at = ?
                            WHERE event_id = ?
                            """,
                            (err_msg, ts, ev["event_id"]),
                        )
                        stats["dead_lettered"] += 1
                        self.db.write_audit_log(
                            "outbox.dead_lettered",
                            actor="outbox-dispatcher",
                            tenant_id=ev["tenant_id"],
                            resource_type="outbox_event",
                            resource_id=ev["event_id"],
                            outcome="error",
                            detail={"attempts": ev["attempts"], "error": err_msg},
                            now=ts,
                            conn=conn,
                        )
                    else:
                        delay = compute_backoff_seconds(
                            ev["attempts"],
                            base_seconds=base_backoff,
                            max_seconds=max_backoff,
                        )
                        conn.execute(
                            """
                            UPDATE outbox_events
                            SET status = 'PENDING', next_retry_at = ?, last_error = ?, updated_at = ?
                            WHERE event_id = ?
                            """,
                            (ts + delay, err_msg, ts, ev["event_id"]),
                        )
                        stats["retried"] += 1
                        stats["backoff_delays_s"].append(delay)
                continue

            with self.db.transaction() as conn:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO inbox_applied
                        (idempotency_key, event_id, source, event_type, aggregate_id,
                         tenant_id, payload_json, handler_result, applied_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        ev["idempotency_key"],
                        ev["event_id"],
                        ev["source"],
                        ev["event_type"],
                        ev["aggregate_id"],
                        ev["tenant_id"],
                        json.dumps(ev["payload"], ensure_ascii=False, sort_keys=True),
                        result_str,
                        ts,
                    ),
                )
                if cur.rowcount == 1:
                    stats["delivered"] += 1
                else:
                    stats["skipped_duplicate"] += 1
                conn.execute(
                    """
                    UPDATE outbox_events
                    SET status = 'DELIVERED', delivered_at = ?, updated_at = ?, last_error = NULL
                    WHERE event_id = ?
                    """,
                    (ts, ts, ev["event_id"]),
                )

        return stats

    def replay_dead_letter(
        self,
        *,
        event_id: str | None = None,
        tenant_id: str | None = None,
        actor: str,
        reset_attempts: bool = True,
        now: float | None = None,
    ) -> dict[str, Any]:
        ts = time.time() if now is None else float(now)
        clauses = ["status = 'DEAD_LETTER'"]
        params: list[Any] = []
        if event_id is not None:
            clauses.append("event_id = ?")
            params.append(event_id)
        if tenant_id is not None:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)

        with self.db.transaction() as conn:
            targets = conn.execute(
                f"SELECT event_id, tenant_id FROM outbox_events WHERE {' AND '.join(clauses)}",
                params,
            ).fetchall()
            replayed_ids = [str(r["event_id"]) for r in targets]
            if replayed_ids:
                placeholders = ",".join("?" for _ in replayed_ids)
                if reset_attempts:
                    conn.execute(
                        f"""
                        UPDATE outbox_events
                        SET status = 'PENDING', attempts = 0, replay_count = replay_count + 1,
                            next_retry_at = ?, last_error = NULL, updated_at = ?
                        WHERE event_id IN ({placeholders})
                        """,
                        [ts, ts, *replayed_ids],
                    )
                else:
                    conn.execute(
                        f"""
                        UPDATE outbox_events
                        SET status = 'PENDING', replay_count = replay_count + 1,
                            next_retry_at = ?, last_error = NULL, updated_at = ?
                        WHERE event_id IN ({placeholders})
                        """,
                        [ts, ts, *replayed_ids],
                    )
                self.db.write_audit_log(
                    "outbox.dlq_replayed",
                    actor=actor,
                    tenant_id=tenant_id or (str(targets[0]["tenant_id"]) if len(targets) == 1 else "ALL"),
                    resource_type="outbox_dlq",
                    resource_id=event_id or "batch",
                    detail={"replayed_count": len(replayed_ids), "event_ids": replayed_ids},
                    now=ts,
                    conn=conn,
                )
        return {"replayed": len(replayed_ids), "event_ids": replayed_ids}

    def list_outbox(
        self,
        *,
        tenant_id: str | None = None,
        status: str | None = None,
        limit: int = 100,
    ) -> dict[str, Any]:
        clauses: list[str] = []
        params: list[Any] = []
        if tenant_id is not None:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        if status is not None and status.strip():
            clauses.append("status = ?")
            params.append(status.strip().upper())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.db.lock:
            rows = self.db.conn.execute(
                f"SELECT * FROM outbox_events {where} ORDER BY created_at DESC, event_id DESC LIMIT ?",
                [*params, max(1, min(int(limit), 300))],
            ).fetchall()
        return {
            "events": [self._event_dict(r) for r in rows],
            "metrics": self.get_outbox_metrics(tenant_id=tenant_id),
        }

    def get_outbox_metrics(self, *, tenant_id: str | None = None) -> dict[str, int]:
        with self.db.lock:
            if tenant_id is not None:
                applied = int(
                    self.db.conn.execute(
                        "SELECT COUNT(*) FROM inbox_applied WHERE tenant_id = ?", (tenant_id,)
                    ).fetchone()[0]
                )
                rows = self.db.conn.execute(
                    "SELECT status, COUNT(*) AS cnt FROM outbox_events WHERE tenant_id = ? GROUP BY status",
                    (tenant_id,),
                ).fetchall()
                replayed = int(
                    self.db.conn.execute(
                        "SELECT COALESCE(SUM(replay_count), 0) FROM outbox_events WHERE tenant_id = ?",
                        (tenant_id,),
                    ).fetchone()[0]
                )
            else:
                applied = int(self.db.conn.execute("SELECT COUNT(*) FROM inbox_applied").fetchone()[0])
                rows = self.db.conn.execute(
                    "SELECT status, COUNT(*) AS cnt FROM outbox_events GROUP BY status"
                ).fetchall()
                replayed = int(
                    self.db.conn.execute(
                        "SELECT COALESCE(SUM(replay_count), 0) FROM outbox_events"
                    ).fetchone()[0]
                )
        by_status = {str(r["status"]): int(r["cnt"]) for r in rows}
        return {
            "applied_total": applied,
            "pending": by_status.get("PENDING", 0),
            "processing": by_status.get("PROCESSING", 0),
            "delivered": by_status.get("DELIVERED", 0),
            "dead_letter": by_status.get("DEAD_LETTER", 0),
            "total_replays": replayed,
        }

    # ------------------------------------------------------------------
    # Dual SCD2 Warehouse (dim_shipment_scd2 + dim_truck_scd2) & Auditor
    # ------------------------------------------------------------------
    def apply_shipment_batch(
        self,
        batch_date: str,
        records: Sequence[ShipmentSnapshot],
        *,
        tenant_id: str = "tenant-a",
        track_deletes: bool = False,
        actor: str = "scd2-etl",
    ) -> dict[str, Any]:
        bdate = _validate_iso_date(batch_date)
        if bdate >= OPEN_END_DATE:
            raise ValueError(f"batch_date must be earlier than {OPEN_END_DATE}")
        incoming: dict[str, ShipmentSnapshot] = {}
        for rec in records:
            if rec.shipment_id in incoming:
                raise ValueError(f"Duplicate shipment_id {rec.shipment_id!r} in batch {bdate}")
            incoming[rec.shipment_id] = rec

        inserted = closed = opened = unchanged = deleted_closed = 0
        now_ts = time.time()
        with self.db.transaction() as conn:
            max_row = conn.execute(
                "SELECT MAX(valid_from) AS max_vf FROM dim_shipment_scd2 WHERE tenant_id = ?",
                (tenant_id,),
            ).fetchone()
            max_vf = max_row["max_vf"] if max_row else None
            if max_vf is not None and bdate < str(max_vf):
                raise ConflictError(f"Out-of-order batch_date {bdate} < max valid_from {max_vf}")

            cur_rows = conn.execute(
                "SELECT * FROM dim_shipment_scd2 WHERE tenant_id = ? AND is_current = 1",
                (tenant_id,),
            ).fetchall()
            cur_map = {str(r["shipment_id"]): r for r in cur_rows}

            for sid in sorted(incoming):
                rec = incoming[sid]
                new_hash = _shipment_row_hash(rec)
                cur = cur_map.get(sid)
                if cur is None:
                    conn.execute(
                        """
                        INSERT INTO dim_shipment_scd2
                            (tenant_id, shipment_id, truck_id, status, hub_city, cargo_weight_kg,
                             route_id, row_hash, valid_from, valid_to, is_current,
                             created_at_batch, updated_at_batch)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
                        """,
                        (
                            tenant_id,
                            rec.shipment_id,
                            rec.truck_id,
                            rec.status,
                            rec.hub_city,
                            round(float(rec.cargo_weight_kg), 3),
                            rec.route_id,
                            new_hash,
                            bdate,
                            OPEN_END_DATE,
                            bdate,
                            bdate,
                        ),
                    )
                    inserted += 1
                elif cur["row_hash"] == new_hash:
                    unchanged += 1
                else:
                    if str(cur["valid_from"]) == bdate:
                        raise ConflictError(
                            f"Conflicting same-day update for {sid!r} on {bdate}"
                        )
                    conn.execute(
                        """
                        UPDATE dim_shipment_scd2
                        SET valid_to = ?, is_current = 0, updated_at_batch = ?
                        WHERE sk = ?
                        """,
                        (bdate, bdate, cur["sk"]),
                    )
                    closed += 1
                    conn.execute(
                        """
                        INSERT INTO dim_shipment_scd2
                            (tenant_id, shipment_id, truck_id, status, hub_city, cargo_weight_kg,
                             route_id, row_hash, valid_from, valid_to, is_current,
                             created_at_batch, updated_at_batch)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
                        """,
                        (
                            tenant_id,
                            rec.shipment_id,
                            rec.truck_id,
                            rec.status,
                            rec.hub_city,
                            round(float(rec.cargo_weight_kg), 3),
                            rec.route_id,
                            new_hash,
                            bdate,
                            OPEN_END_DATE,
                            bdate,
                            bdate,
                        ),
                    )
                    opened += 1

            if track_deletes:
                for sid, cur in sorted(cur_map.items()):
                    if sid not in incoming:
                        if str(cur["valid_from"]) == bdate:
                            raise ConflictError(f"Cannot close {sid!r} on its creation date {bdate}")
                        conn.execute(
                            """
                            UPDATE dim_shipment_scd2
                            SET valid_to = ?, is_current = 0, updated_at_batch = ?
                            WHERE sk = ?
                            """,
                            (bdate, bdate, cur["sk"]),
                        )
                        deleted_closed += 1

            conn.execute(
                """
                INSERT INTO scd2_batch_log
                    (tenant_id, target_table, batch_label, inserted, closed, opened,
                     unchanged, deleted_closed, created_at)
                VALUES (?, 'dim_shipment_scd2', ?, ?, ?, ?, ?, ?, ?)
                """,
                (tenant_id, bdate, inserted, closed, opened, unchanged, deleted_closed, now_ts),
            )
            self.db.write_audit_log(
                "scd2.shipment_batch_applied",
                actor=actor,
                tenant_id=tenant_id,
                resource_type="dim_shipment_scd2",
                resource_id=bdate,
                detail={
                    "inserted": inserted,
                    "closed": closed,
                    "opened": opened,
                    "unchanged": unchanged,
                    "deleted_closed": deleted_closed,
                },
                now=now_ts,
                conn=conn,
            )

        return {
            "batch_date": bdate,
            "inserted": inserted,
            "closed": closed,
            "opened": opened,
            "unchanged": unchanged,
            "deleted_closed": deleted_closed,
        }

    def seed_sample_shipments(self, *, tenant_id: str = "tenant-a", actor: str = "scd2-etl") -> dict[str, Any]:
        with self.db.lock:
            existing = int(
                self.db.conn.execute(
                    "SELECT COUNT(*) FROM dim_shipment_scd2 WHERE tenant_id = ?", (tenant_id,)
                ).fetchone()[0]
            )
        if existing > 0:
            return {"seeded": False, "reason": "already_loaded", "batches": [], "audit": self.audit_scd2(tenant_id=tenant_id)["dim_shipment_scd2"]}
        results = [
            self.apply_shipment_batch(bdate, recs, tenant_id=tenant_id, track_deletes=del_flag, actor=actor)
            for bdate, recs, del_flag in build_sample_shipment_batches()
        ]
        return {"seeded": True, "batches": results, "audit": self.audit_scd2(tenant_id=tenant_id)["dim_shipment_scd2"]}

    def lookup_shipment_as_of(
        self,
        as_of_date: str,
        *,
        tenant_id: str | None = None,
        shipment_id: str | None = None,
    ) -> list[dict[str, Any]]:
        target = _validate_iso_date(as_of_date[:10])
        clauses = ["valid_from <= ?", "? < valid_to"]
        params: list[Any] = [target, target]
        if tenant_id is not None:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        if shipment_id is not None:
            clauses.append("shipment_id = ?")
            params.append(shipment_id)
        with self.db.lock:
            rows = self.db.conn.execute(
                f"SELECT * FROM dim_shipment_scd2 WHERE {' AND '.join(clauses)} ORDER BY shipment_id, valid_from",
                params,
            ).fetchall()
        return [dict(r) for r in rows]

    def lookup_truck_as_of(
        self,
        as_of_ts: str,
        *,
        tenant_id: str | None = None,
        truck_id: str | None = None,
    ) -> list[dict[str, Any]]:
        raw = as_of_ts.strip()
        target = _validate_iso_ts(raw if "T" in raw else f"{raw}T23:59:59Z")
        clauses = ["valid_from <= ?", "? < valid_to"]
        params: list[Any] = [target, target]
        if tenant_id is not None:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        if truck_id is not None:
            clauses.append("truck_id = ?")
            params.append(truck_id)
        with self.db.lock:
            rows = self.db.conn.execute(
                f"SELECT * FROM dim_truck_scd2 WHERE {' AND '.join(clauses)} ORDER BY truck_id, valid_from",
                params,
            ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["active_rules"] = json.loads(item.pop("active_rules_json"))
            out.append(item)
        return out

    def get_shipment_history(self, shipment_id: str, *, tenant_id: str | None = None) -> list[dict[str, Any]]:
        clauses = ["shipment_id = ?"]
        params: list[Any] = [shipment_id]
        if tenant_id is not None:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        with self.db.lock:
            rows = self.db.conn.execute(
                f"SELECT * FROM dim_shipment_scd2 WHERE {' AND '.join(clauses)} ORDER BY valid_from, sk",
                params,
            ).fetchall()
        return [dict(r) for r in rows]

    def get_truck_history(self, truck_id: str | None = None, *, tenant_id: str | None = None) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if tenant_id is not None:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        if truck_id is not None:
            clauses.append("truck_id = ?")
            params.append(truck_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.db.lock:
            rows = self.db.conn.execute(
                f"SELECT * FROM dim_truck_scd2 {where} ORDER BY truck_id, valid_from, sk",
                params,
            ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["active_rules"] = json.loads(item.pop("active_rules_json"))
            out.append(item)
        return out

    def list_current_trucks(self, *, tenant_id: str | None = None) -> list[dict[str, Any]]:
        clauses = ["is_current = 1"]
        params: list[Any] = []
        if tenant_id is not None:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        with self.db.lock:
            rows = self.db.conn.execute(
                f"SELECT * FROM dim_truck_scd2 WHERE {' AND '.join(clauses)} ORDER BY truck_id",
                params,
            ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            item["active_rules"] = json.loads(item.pop("active_rules_json"))
            out.append(item)
        return out

    def _audit_single_table(
        self,
        table: str,
        key_col: str,
        open_sentinel: str,
        tenant_id: str | None = None,
    ) -> dict[str, Any]:
        where_t = "WHERE tenant_id = ?" if tenant_id is not None else ""
        t_params = (tenant_id,) if tenant_id is not None else ()
        and_t = "AND tenant_id = ?" if tenant_id is not None else ""

        with self.db.lock:
            stats = self.db.conn.execute(
                f"""
                SELECT COUNT(*) AS total_rows,
                       COALESCE(SUM(is_current), 0) AS current_rows,
                       COUNT(DISTINCT tenant_id || '|' || {key_col}) AS distinct_keys
                FROM {table} {where_t}
                """,
                t_params,
            ).fetchone()
            multi_cur = int(
                self.db.conn.execute(
                    f"""
                    SELECT COUNT(*) FROM (
                        SELECT tenant_id, {key_col} FROM {table}
                        WHERE is_current = 1 {and_t}
                        GROUP BY tenant_id, {key_col}
                        HAVING COUNT(*) > 1
                    )
                    """,
                    t_params,
                ).fetchone()[0]
            )
            invalid_iv = int(
                self.db.conn.execute(
                    f"SELECT COUNT(*) FROM {table} WHERE valid_from >= valid_to {and_t}",
                    t_params,
                ).fetchone()[0]
            )
            open_mismatch = int(
                self.db.conn.execute(
                    f"""
                    SELECT COUNT(*) FROM {table}
                    WHERE ((is_current = 1 AND valid_to != ?)
                        OR (is_current = 0 AND valid_to = ?)) {and_t}
                    """,
                    (open_sentinel, open_sentinel, *t_params),
                ).fetchone()[0]
            )
            overlap_where = (
                "AND a.tenant_id = ?" if tenant_id is not None else ""
            )
            overlaps = int(
                self.db.conn.execute(
                    f"""
                    SELECT COUNT(*) FROM {table} a
                    JOIN {table} b
                      ON a.tenant_id = b.tenant_id
                     AND a.{key_col} = b.{key_col}
                     AND a.sk < b.sk
                     AND a.valid_from < b.valid_to
                     AND b.valid_from < a.valid_to
                    WHERE 1=1 {overlap_where}
                    """,
                    t_params,
                ).fetchone()[0]
            )
            rows = self.db.conn.execute(
                f"SELECT tenant_id, {key_col} AS bk, valid_from, valid_to FROM {table} {where_t} ORDER BY tenant_id, {key_col}, valid_from, sk",
                t_params,
            ).fetchall()

        gaps = 0
        prev_key: tuple[str, str] | None = None
        prev_to: str | None = None
        for row in rows:
            cur_key = (str(row["tenant_id"]), str(row["bk"]))
            if cur_key == prev_key and prev_to is not None and prev_to < str(row["valid_from"]):
                gaps += 1
            prev_key = cur_key
            prev_to = str(row["valid_to"])

        is_valid = multi_cur == 0 and invalid_iv == 0 and open_mismatch == 0 and overlaps == 0
        return {
            "table": table,
            "is_valid": is_valid,
            "total_rows": int(stats["total_rows"]),
            "current_rows": int(stats["current_rows"]),
            "distinct_keys": int(stats["distinct_keys"]),
            "multiple_current_keys": multi_cur,
            "invalid_intervals": invalid_iv,
            "open_flag_mismatches": open_mismatch,
            "overlapping_intervals": overlaps,
            "history_gaps": gaps,
        }

    def audit_scd2(self, *, tenant_id: str | None = None) -> dict[str, Any]:
        shipment_report = self._audit_single_table(
            "dim_shipment_scd2", "shipment_id", OPEN_END_DATE, tenant_id=tenant_id
        )
        truck_report = self._audit_single_table(
            "dim_truck_scd2", "truck_id", OPEN_END_TS, tenant_id=tenant_id
        )
        return {
            "is_valid": bool(shipment_report["is_valid"] and truck_report["is_valid"]),
            "dim_shipment_scd2": shipment_report,
            "dim_truck_scd2": truck_report,
        }
