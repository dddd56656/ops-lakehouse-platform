"""Municipal GIS & Geo-Fencing Engine (zero external dependencies).

Provides:
- Haversine great-circle distance (meters)
- Ray-casting point-in-polygon check (handles interior, exterior, and boundary edges)
- Uniform-grid spatial index for exact k-nearest-truck lookup
- RFC 7946 GeoJSON FeatureCollection builder (longitude-first `[lon, lat]`)
- SQLite-backed `GeoGISService` wired into the telemetry closed-loop pipeline
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
import heapq
import json
import math
import time
from typing import Any, Sequence

from .db import OpsDatabase

EARTH_RADIUS_M = 6_371_000.0


@dataclass(frozen=True)
class GeoFence:
    fence_id: str
    tenant_id: str
    name: str
    fence_type: str  # "depot" | "delivery_zone" | "restricted"
    polygon: tuple[tuple[float, float], ...]  # ((lat, lon), ...)
    active: bool = True

    @property
    def bbox(self) -> tuple[float, float, float, float]:
        lats = [p[0] for p in self.polygon]
        lons = [p[1] for p in self.polygon]
        return min(lats), max(lats), min(lons), max(lons)

    def to_dict(self) -> dict[str, Any]:
        min_lat, max_lat, min_lon, max_lon = self.bbox
        return {
            "fence_id": self.fence_id,
            "tenant_id": self.tenant_id,
            "name": self.name,
            "fence_type": self.fence_type,
            "polygon": [[lat, lon] for lat, lon in self.polygon],
            "bbox": {
                "min_lat": min_lat,
                "max_lat": max_lat,
                "min_lon": min_lon,
                "max_lon": max_lon,
            },
            "active": self.active,
        }


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance between two WGS-84 coordinates in meters."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlam = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlam / 2.0) ** 2
    return 2.0 * EARTH_RADIUS_M * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))


def _point_on_segment(
    px: float, py: float, x1: float, y1: float, x2: float, y2: float, eps: float = 1e-10
) -> bool:
    cross = abs((py - y1) * (x2 - x1) - (px - x1) * (y2 - y1))
    if cross > eps * max(1.0, abs(x2 - x1) + abs(y2 - y1)):
        return False
    return (
        min(x1, x2) - eps <= px <= max(x1, x2) + eps
        and min(y1, y2) - eps <= py <= max(y1, y2) + eps
    )


def point_in_polygon(
    lat: float,
    lon: float,
    polygon: Sequence[tuple[float, float] | Sequence[float]],
) -> bool:
    """Ray-casting point-in-polygon test on `(lat, lon)` vertices (boundary counts as inside)."""
    n = len(polygon)
    if n < 3:
        return False
    pts = [(float(p[0]), float(p[1])) for p in polygon]
    # Close ring automatically if caller omitted repeated start vertex
    if pts[0] == pts[-1]:
        pts = pts[:-1]
        n = len(pts)
        if n < 3:
            return False

    inside = False
    for i in range(n):
        y1, x1 = pts[i]
        y2, x2 = pts[(i + 1) % n]
        if _point_on_segment(lon, lat, x1, y1, x2, y2):
            return True
        if (y1 > lat) != (y2 > lat):
            x_intersect = (x2 - x1) * (lat - y1) / (y2 - y1) + x1
            if lon < x_intersect:
                inside = not inside
    return inside


class UniformGridSpatialIndex:
    """Uniform lat/lon grid spatial index supporting exact k-nearest Haversine queries."""

    def __init__(self, cell_deg: float = 0.25) -> None:
        if cell_deg <= 0:
            raise ValueError("cell_deg must be positive")
        self.cell_deg = float(cell_deg)
        self._buckets: dict[tuple[int, int], list[dict[str, Any]]] = defaultdict(list)
        self._all: list[dict[str, Any]] = []

    def _cell(self, lat: float, lon: float) -> tuple[int, int]:
        return math.floor(lat / self.cell_deg), math.floor(lon / self.cell_deg)

    def insert(self, item_id: str, lat: float, lon: float, payload: dict[str, Any] | None = None) -> None:
        rec = {"id": item_id, "lat": float(lat), "lon": float(lon), "payload": payload or {}}
        self._buckets[self._cell(rec["lat"], rec["lon"])].append(rec)
        self._all.append(rec)

    def _min_distance_to_outside_ring_m(self, lat: float, lon: float, ring: int) -> float:
        # Conservative lower bound distance to any point beyond `ring` cells from center cell.
        ci, cj = self._cell(lat, lon)
        min_lat_b = (ci - ring) * self.cell_deg
        max_lat_b = (ci + ring + 1) * self.cell_deg
        min_lon_b = (cj - ring) * self.cell_deg
        max_lon_b = (cj + ring + 1) * self.cell_deg
        d_north = haversine_m(lat, lon, min(89.999, max_lat_b), lon)
        d_south = haversine_m(lat, lon, max(-89.999, min_lat_b), lon)
        ref_lat = max(abs(min_lat_b), abs(max_lat_b))
        d_west = haversine_m(min(89.999, ref_lat), lon, min(89.999, ref_lat), min_lon_b)
        d_east = haversine_m(min(89.999, ref_lat), lon, min(89.999, ref_lat), max_lon_b)
        return min(d_north, d_south, d_west, d_east)

    def k_nearest(self, lat: float, lon: float, k: int = 3) -> list[dict[str, Any]]:
        if k <= 0 or not self._all:
            return []
        target_k = min(int(k), len(self._all))
        ci, cj = self._cell(lat, lon)
        # Fallback cleanly if grid span is huge relative to sparse points
        max_ring = 200
        seen = 0
        best_heap: list[tuple[float, str, dict[str, Any]]] = []

        for ring in range(0, max_ring + 1):
            if ring == 0:
                cells = [(ci, cj)]
            else:
                cells = []
                for di in range(-ring, ring + 1):
                    cells.append((ci + di, cj - ring))
                    cells.append((ci + di, cj + ring))
                for dj in range(-ring + 1, ring):
                    cells.append((ci - ring, cj + dj))
                    cells.append((ci + ring, cj + dj))
            for cell in cells:
                bucket = self._buckets.get(cell)
                if not bucket:
                    continue
                for rec in bucket:
                    dist = haversine_m(lat, lon, rec["lat"], rec["lon"])
                    seen += 1
                    entry = (-dist, rec["id"], {**rec, "distance_m": round(dist, 2)})
                    if len(best_heap) < target_k:
                        heapq.heappush(best_heap, entry)
                    elif dist < -best_heap[0][0]:
                        heapq.heapreplace(best_heap, entry)

            if seen == len(self._all):
                break
            if len(best_heap) == target_k:
                worst_m = -best_heap[0][0]
                if self._min_distance_to_outside_ring_m(lat, lon, ring) >= worst_m:
                    break

        if seen < len(self._all) and len(best_heap) < target_k:
            # Rare ultra-long global span: exact scan guarantees completeness
            best_heap = [
                (-haversine_m(lat, lon, r["lat"], r["lon"]), r["id"], {**r, "distance_m": round(haversine_m(lat, lon, r["lat"], r["lon"]), 2)})
                for r in self._all
            ]

        ordered = sorted(best_heap, key=lambda x: (-x[0], x[1]))[:target_k]
        return [item[2] for item in ordered]


def default_municipal_fences(tenant_id: str = "tenant-a") -> list[GeoFence]:
    """Deterministic municipal depots, delivery corridors, and restricted exclusion zones."""
    return [
        GeoFence(
            fence_id="GF-WH-DEPOT",
            tenant_id=tenant_id,
            name="武汉集散中心电子围栏",
            fence_type="depot",
            polygon=(
                (30.56, 114.27),
                (30.56, 114.37),
                (30.66, 114.37),
                (30.66, 114.27),
            ),
        ),
        GeoFence(
            fence_id="GF-SH-DELIVERY",
            tenant_id=tenant_id,
            name="沪宁高速配送走廊",
            fence_type="delivery_zone",
            polygon=(
                (31.20, 121.44),
                (31.20, 121.92),
                (31.62, 121.92),
                (31.62, 121.44),
            ),
        ),
        GeoFence(
            fence_id="GF-BJ-DEPOT",
            tenant_id=tenant_id,
            name="北京冷链调度枢纽",
            fence_type="depot",
            polygon=(
                (39.87, 116.37),
                (39.87, 116.47),
                (39.97, 116.47),
                (39.97, 116.37),
            ),
        ),
        GeoFence(
            fence_id="GF-SZ-RESTRICTED",
            tenant_id=tenant_id,
            name="广深危化禁行管控区",
            fence_type="restricted",
            polygon=(
                (22.798, 114.340),
                (22.798, 114.405),
                (22.848, 114.405),
                (22.848, 114.340),
            ),
        ),
        GeoFence(
            fence_id="GF-HZ-DELIVERY",
            tenant_id=tenant_id,
            name="杭甬城配保障区",
            fence_type="delivery_zone",
            polygon=(
                (30.24, 120.12),
                (30.24, 120.60),
                (30.66, 120.60),
                (30.66, 120.12),
            ),
        ),
        GeoFence(
            fence_id="GF-CD-RESTRICTED",
            tenant_id=tenant_id,
            name="成都三环重卡限行区",
            fence_type="restricted",
            polygon=(
                (30.785, 104.305),
                (30.785, 104.375),
                (30.842, 104.375),
                (30.842, 104.305),
            ),
        ),
    ]


def build_geojson_feature_collection(
    fences: Sequence[dict[str, Any]],
    trucks: Sequence[dict[str, Any]],
    trails: dict[str, list[list[float]]] | None = None,
) -> dict[str, Any]:
    """Build RFC 7946 GeoJSON FeatureCollection with `[lon, lat]` coordinate order."""
    features: list[dict[str, Any]] = []
    for f in fences:
        ring = [[float(lon), float(lat)] for lat, lon in f["polygon"]]
        if ring and ring[0] != ring[-1]:
            ring.append(ring[0])
        features.append(
            {
                "type": "Feature",
                "id": f["fence_id"],
                "geometry": {"type": "Polygon", "coordinates": [ring]},
                "properties": {
                    "kind": "geo_fence",
                    "fence_id": f["fence_id"],
                    "name": f["name"],
                    "fence_type": f["fence_type"],
                    "tenant_id": f["tenant_id"],
                },
            }
        )

    for tid, coords in sorted((trails or {}).items()):
        if len(coords) >= 2:
            features.append(
                {
                    "type": "Feature",
                    "id": f"trail:{tid}",
                    "geometry": {"type": "LineString", "coordinates": coords},
                    "properties": {"kind": "truck_trail", "truck_id": tid},
                }
            )

    for t in trucks:
        features.append(
            {
                "type": "Feature",
                "id": f"truck:{t['truck_id']}",
                "geometry": {"type": "Point", "coordinates": [float(t["lon"]), float(t["lat"])]},
                "properties": {
                    "kind": "truck",
                    "truck_id": t["truck_id"],
                    "route_id": t.get("route_id"),
                    "health_state": t.get("health_state", "HEALTHY"),
                    "severity": t.get("severity", "none"),
                    "speed_kmh": t.get("speed_kmh"),
                    "fuel_pct": t.get("fuel_pct"),
                    "corridor_deviation_m": t.get("corridor_deviation_m"),
                    "event_ts_iso": t.get("event_ts_iso"),
                },
            }
        )

    return {"type": "FeatureCollection", "features": features}


class GeoGISService:
    """SQLite-backed Municipal GIS & Geo-Fence service."""

    def __init__(self, db: OpsDatabase) -> None:
        self.db = db

    def ensure_seeded(self, tenant_id: str = "tenant-a") -> int:
        with self.db.lock:
            cnt = int(
                self.db.conn.execute(
                    "SELECT COUNT(*) FROM geo_fences WHERE tenant_id = ?", (tenant_id,)
                ).fetchone()[0]
            )
        if cnt > 0:
            return cnt
        ts = time.time()
        fences = default_municipal_fences(tenant_id)
        with self.db.transaction() as conn:
            for f in fences:
                min_lat, max_lat, min_lon, max_lon = f.bbox
                conn.execute(
                    """
                    INSERT OR IGNORE INTO geo_fences
                        (fence_id, tenant_id, name, fence_type, polygon_json,
                         min_lat, max_lat, min_lon, max_lon, active, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f.fence_id,
                        f.tenant_id,
                        f.name,
                        f.fence_type,
                        json.dumps([[lat, lon] for lat, lon in f.polygon]),
                        min_lat,
                        max_lat,
                        min_lon,
                        max_lon,
                        1 if f.active else 0,
                        ts,
                    ),
                )
        return len(fences)

    def upsert_fence(
        self,
        *,
        fence_id: str,
        tenant_id: str,
        name: str,
        fence_type: str,
        polygon: Sequence[Sequence[float]],
    ) -> dict[str, Any]:
        if fence_type not in {"depot", "delivery_zone", "restricted"}:
            raise ValueError("fence_type must be depot, delivery_zone, or restricted")
        pts = tuple((float(p[0]), float(p[1])) for p in polygon)
        if len(pts) < 3:
            raise ValueError("polygon must have at least 3 vertices")
        fence = GeoFence(fence_id=fence_id, tenant_id=tenant_id, name=name, fence_type=fence_type, polygon=pts)
        min_lat, max_lat, min_lon, max_lon = fence.bbox
        with self.db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO geo_fences
                    (fence_id, tenant_id, name, fence_type, polygon_json,
                     min_lat, max_lat, min_lon, max_lon, active, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                ON CONFLICT(fence_id) DO UPDATE SET
                    name = excluded.name,
                    fence_type = excluded.fence_type,
                    polygon_json = excluded.polygon_json,
                    min_lat = excluded.min_lat,
                    max_lat = excluded.max_lat,
                    min_lon = excluded.min_lon,
                    max_lon = excluded.max_lon,
                    active = 1
                """,
                (
                    fence_id,
                    tenant_id,
                    name,
                    fence_type,
                    json.dumps([[lat, lon] for lat, lon in pts]),
                    min_lat,
                    max_lat,
                    min_lon,
                    max_lon,
                    time.time(),
                ),
            )
        return fence.to_dict()

    def list_fences(self, *, tenant_id: str | None = None, active_only: bool = True) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if tenant_id is not None:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        if active_only:
            clauses.append("active = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.db.lock:
            rows = self.db.conn.execute(
                f"SELECT * FROM geo_fences {where} ORDER BY fence_id", params
            ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            poly = json.loads(r["polygon_json"])
            out.append(
                {
                    "fence_id": r["fence_id"],
                    "tenant_id": r["tenant_id"],
                    "name": r["name"],
                    "fence_type": r["fence_type"],
                    "polygon": poly,
                    "bbox": {
                        "min_lat": r["min_lat"],
                        "max_lat": r["max_lat"],
                        "min_lon": r["min_lon"],
                        "max_lon": r["max_lon"],
                    },
                    "active": bool(r["active"]),
                }
            )
        return out

    def check_restricted_violations(
        self, lat: float, lon: float, *, tenant_id: str
    ) -> list[dict[str, Any]]:
        """Fast bbox filter followed by exact ray-casting against active restricted fences."""
        with self.db.lock:
            rows = self.db.conn.execute(
                """
                SELECT fence_id, name, fence_type, polygon_json
                FROM geo_fences
                WHERE tenant_id = ? AND active = 1 AND fence_type = 'restricted'
                  AND ? BETWEEN min_lat AND max_lat
                  AND ? BETWEEN min_lon AND max_lon
                """,
                (tenant_id, float(lat), float(lon)),
            ).fetchall()
        hits: list[dict[str, Any]] = []
        for r in rows:
            poly = json.loads(r["polygon_json"])
            if point_in_polygon(lat, lon, poly):
                hits.append({"fence_id": r["fence_id"], "name": r["name"], "fence_type": r["fence_type"]})
        return hits

    def _latest_trucks(self, *, tenant_id: str | None = None) -> list[dict[str, Any]]:
        t_filter = "WHERE t.tenant_id = ?" if tenant_id is not None else ""
        t_params = (tenant_id,) if tenant_id is not None else ()
        with self.db.lock:
            rows = self.db.conn.execute(
                f"""
                SELECT t.tenant_id, t.truck_id, t.route_id, t.lat, t.lon, t.speed_kmh,
                       t.fuel_pct, t.corridor_deviation_m, t.event_ts_iso,
                       COALESCE(d.health_state, 'HEALTHY') AS health_state,
                       COALESCE(d.severity, 'none') AS severity
                FROM telemetry_events t
                JOIN (
                    SELECT tenant_id, truck_id, MAX(event_time) AS max_et
                    FROM telemetry_events
                    GROUP BY tenant_id, truck_id
                ) latest
                  ON t.tenant_id = latest.tenant_id
                 AND t.truck_id = latest.truck_id
                 AND t.event_time = latest.max_et
                LEFT JOIN dim_truck_scd2 d
                  ON t.tenant_id = d.tenant_id
                 AND t.truck_id = d.truck_id
                 AND d.is_current = 1
                {t_filter}
                ORDER BY t.truck_id
                """,
                t_params,
            ).fetchall()
        return [dict(r) for r in rows]

    def build_geojson(self, *, tenant_id: str | None = None, include_trails: bool = True) -> dict[str, Any]:
        fences = self.list_fences(tenant_id=tenant_id)
        trucks = self._latest_trucks(tenant_id=tenant_id)
        trails: dict[str, list[list[float]]] = {}
        if include_trails:
            t_filter = "WHERE tenant_id = ?" if tenant_id is not None else ""
            t_params = (tenant_id,) if tenant_id is not None else ()
            with self.db.lock:
                rows = self.db.conn.execute(
                    f"SELECT truck_id, lon, lat FROM telemetry_events {t_filter} ORDER BY truck_id, event_time",
                    t_params,
                ).fetchall()
            for r in rows:
                trails.setdefault(str(r["truck_id"]), []).append([float(r["lon"]), float(r["lat"])])
        return build_geojson_feature_collection(fences, trucks, trails)

    def find_nearest_trucks(
        self, lat: float, lon: float, *, k: int = 3, tenant_id: str | None = None
    ) -> list[dict[str, Any]]:
        trucks = self._latest_trucks(tenant_id=tenant_id)
        idx = UniformGridSpatialIndex(cell_deg=1.0)
        for t in trucks:
            idx.insert(str(t["truck_id"]), float(t["lat"]), float(t["lon"]), t)
        results = idx.k_nearest(lat, lon, k=k)
        return [
            {
                "truck_id": r["id"],
                "distance_m": r["distance_m"],
                "lat": r["lat"],
                "lon": r["lon"],
                "route_id": r["payload"].get("route_id"),
                "health_state": r["payload"].get("health_state"),
                "severity": r["payload"].get("severity"),
                "fuel_pct": r["payload"].get("fuel_pct"),
            }
            for r in results
        ]
