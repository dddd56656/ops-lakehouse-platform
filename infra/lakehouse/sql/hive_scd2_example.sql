-- Reference Hive SQL for daily SCD2 (拉链表) rebuild using half-open [valid_from, valid_to).
-- Mirrors the exact invariants implemented locally in lakehouse/scd2_warehouse.py.
-- Usage: hive -f cluster/sql/hive_scd2_example.sql -hivevar batch_date=2026-12-02

CREATE TABLE IF NOT EXISTS dwd.ods_shipments_daily (
    shipment_id      STRING,
    truck_id         STRING,
    status           STRING,
    hub_city         STRING,
    cargo_weight_kg  DOUBLE,
    route_id         STRING
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS dim.dim_shipment_scd2 (
    shipment_id      STRING,
    truck_id         STRING,
    status           STRING,
    hub_city         STRING,
    cargo_weight_kg  DOUBLE,
    route_id         STRING,
    row_hash         STRING,
    valid_from       STRING,
    valid_to         STRING,
    is_current       INT
)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS dim.dim_shipment_scd2_stage LIKE dim.dim_shipment_scd2;

INSERT OVERWRITE TABLE dim.dim_shipment_scd2_stage
WITH latest_ods AS (
    SELECT
        shipment_id,
        truck_id,
        status,
        hub_city,
        cargo_weight_kg,
        route_id,
        sha2(concat_ws('|', truck_id, status, hub_city, cast(round(cargo_weight_kg, 3) AS STRING), route_id), 256) AS row_hash
    FROM dwd.ods_shipments_daily
    WHERE dt = '${batch_date}'
),
prev_current AS (
    SELECT *
    FROM dim.dim_shipment_scd2
    WHERE is_current = 1
),
prev_history AS (
    SELECT *
    FROM dim.dim_shipment_scd2
    WHERE is_current = 0
)
-- 1. Unchanged historical closed rows
SELECT * FROM prev_history

UNION ALL

-- 2. Existing current rows: keep open if unchanged, close to batch_date if changed or deleted
SELECT
    p.shipment_id,
    p.truck_id,
    p.status,
    p.hub_city,
    p.cargo_weight_kg,
    p.route_id,
    p.row_hash,
    p.valid_from,
    CASE
        WHEN o.shipment_id IS NOT NULL AND o.row_hash = p.row_hash THEN p.valid_to
        ELSE '${batch_date}'
    END AS valid_to,
    CASE
        WHEN o.shipment_id IS NOT NULL AND o.row_hash = p.row_hash THEN 1
        ELSE 0
    END AS is_current
FROM prev_current p
LEFT JOIN latest_ods o
  ON p.shipment_id = o.shipment_id

UNION ALL

-- 3. New keys or changed keys open a new current version starting at batch_date
SELECT
    o.shipment_id,
    o.truck_id,
    o.status,
    o.hub_city,
    o.cargo_weight_kg,
    o.route_id,
    o.row_hash,
    '${batch_date}' AS valid_from,
    '9999-12-31'    AS valid_to,
    1               AS is_current
FROM latest_ods o
LEFT JOIN prev_current p
  ON o.shipment_id = p.shipment_id
WHERE p.shipment_id IS NULL OR p.row_hash <> o.row_hash;

-- Swap stage -> target after running the integrity check below:
-- SELECT shipment_id, COUNT(*) FROM dim.dim_shipment_scd2_stage WHERE is_current = 1 GROUP BY shipment_id HAVING COUNT(*) > 1;
-- Point-in-time historical lookup:
-- SELECT * FROM dim.dim_shipment_scd2 WHERE valid_from <= '2026-12-02' AND '2026-12-02' < valid_to;
