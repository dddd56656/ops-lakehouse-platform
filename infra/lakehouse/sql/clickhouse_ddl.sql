-- Reference ClickHouse DDL for logistics telemetry and real-time alerts.
-- Loaded automatically as init script in cluster/docker-compose.yml.

CREATE DATABASE IF NOT EXISTS lakehouse;

CREATE TABLE IF NOT EXISTS lakehouse.truck_telemetry
(
    event_id             String,
    truck_id             LowCardinality(String),
    event_time           DateTime64(3, 'UTC'),
    speed_kmh            Float32,
    fuel_pct             Float32,
    corridor_deviation_m Float32,
    lat                  Float64,
    lon                  Float64,
    route_id             LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (truck_id, event_time)
TTL toDateTime(event_time) + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS lakehouse.truck_alerts
(
    alert_id              String,
    truck_id              LowCardinality(String),
    rule_name             LowCardinality(String),
    severity              LowCardinality(String),
    event_time            DateTime64(3, 'UTC'),
    processing_latency_ms Float32,
    metric_value          Float32,
    threshold             Float32,
    window_size           UInt16,
    message               String,
    details_json          String,
    ingested_at           DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(event_time)
ORDER BY (truck_id, rule_name, alert_id);

-- Optional Kafka ingestion queue (enable once Kafka producer publishes JSONEachRow payloads)
CREATE TABLE IF NOT EXISTS lakehouse.truck_alerts_kafka_queue
(
    alert_id              String,
    truck_id              String,
    rule_name             String,
    severity              String,
    event_time            DateTime64(3, 'UTC'),
    processing_latency_ms Float32,
    metric_value          Float32,
    threshold             Float32,
    window_size           UInt16,
    message               String,
    details_json          String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'logistics.truck.alerts',
    kafka_group_name = 'clickhouse_alerts_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS lakehouse.mv_truck_alerts_ingest
TO lakehouse.truck_alerts AS
SELECT
    alert_id,
    truck_id,
    rule_name,
    severity,
    event_time,
    processing_latency_ms,
    metric_value,
    threshold,
    window_size,
    message,
    details_json,
    now64(3) AS ingested_at
FROM lakehouse.truck_alerts_kafka_queue;
