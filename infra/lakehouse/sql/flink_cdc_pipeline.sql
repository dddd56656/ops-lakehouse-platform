-- Reference Flink SQL CDC pipeline blueprint (MySQL CDC -> Kafka JSON -> downstream OLAP).
-- Requires Flink 1.18+ with flink-sql-connector-mysql-cdc and flink-sql-connector-kafka JARs.

CREATE TABLE mysql_shipments_cdc (
    shipment_id      STRING,
    truck_id         STRING,
    status           STRING,
    hub_city         STRING,
    cargo_weight_kg  DOUBLE,
    route_id         STRING,
    updated_at       TIMESTAMP(3),
    PRIMARY KEY (shipment_id) NOT ENFORCED
) WITH (
    'connector' = 'mysql-cdc',
    'hostname' = '${MYSQL_HOST}',
    'port' = '3306',
    'username' = '${MYSQL_CDC_USER}',
    'password' = '${MYSQL_CDC_PASSWORD}',
    'database-name' = 'logistics_oltp',
    'table-name' = 'ods_shipments',
    'server-time-zone' = 'UTC'
);

CREATE TABLE kafka_shipments_changelog (
    shipment_id      STRING,
    truck_id         STRING,
    status           STRING,
    hub_city         STRING,
    cargo_weight_kg  DOUBLE,
    route_id         STRING,
    updated_at       TIMESTAMP(3),
    PRIMARY KEY (shipment_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'logistics.shipments.cdc',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'value.format' = 'json'
);

INSERT INTO kafka_shipments_changelog
SELECT
    shipment_id,
    truck_id,
    status,
    hub_city,
    cargo_weight_kg,
    route_id,
    updated_at
FROM mysql_shipments_cdc;
