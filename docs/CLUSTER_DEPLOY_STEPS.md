# 集群部署与参考拓扑步骤（蓝图说明）

> **边界声明**：本仓库严格区分两层内容：
> 1. **单机可运行实验层 (`lakehouse/`)**：只需 Python 3.10+ 与 `numpy`（流告警与 SCD2 模块甚至仅依赖标准库 + `sqlite3`），本机已完整运行并由单元测试验证。
> 2. **多服务集群蓝图层 (`cluster/`)**：面向生产迁移的参考配置（Kafka KRaft、ClickHouse、Redis、Superset、Spark Streaming、Hive SCD2 SQL、Flink CDC SQL、DataX JSON）。这些服务需要 Docker 或多节点集群环境，本仓库已对 YAML / JSON / PySpark AST 做静态校验，**但未在当前单机环境拉起真实分布式集群**。

## 1. 本地 Docker 启动参考拓扑（Kafka + ClickHouse + Redis + Superset）

前置要求：Docker Desktop / Docker Engine >= 24，建议可用内存 >= 8 GB。

```bash
cd cluster
# 务必通过环境变量覆盖默认示例口令
export CLICKHOUSE_USER=lakehouse
export CLICKHOUSE_PASSWORD='replace-with-strong-password'
export SUPERSET_SECRET_KEY="$(python -c 'import secrets; print(secrets.token_hex(32))')"
export SUPERSET_ADMIN_PASSWORD='replace-with-admin-password'

docker compose -f docker-compose.yml config   # 先校验渲染结果
docker compose -f docker-compose.yml up -d
docker compose -f docker-compose.yml ps
```

服务端口说明：
- Kafka KRaft：`localhost:9092`（无 ZooKeeper 依赖的现代模式）
- ClickHouse HTTP / Native：`localhost:8123` / `localhost:9000`（首次启动会自动执行 `cluster/sql/clickhouse_ddl.sql`）
- Redis：`localhost:6379`（可用于告警冷却去重键 `SET alert:{truck}:{rule} 1 NX EX 300`）
- Superset：`localhost:8088`（接入 ClickHouse 后可配置实时告警看板）

## 2. 创建 Kafka Topic 与冒烟检查

```bash
docker exec -it lakehouse-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create \
  --topic logistics.truck.telemetry --partitions 6 --replication-factor 1

docker exec -it lakehouse-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create \
  --topic logistics.truck.alerts --partitions 6 --replication-factor 1
```

## 3. 提交 PySpark Structured Streaming 参考作业

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  cluster/spark_streaming_job.py
```

如需与本地 Python 引擎完全等价的冷却去重（cooldown dedup），可在生产作业中引入 `flatMapGroupsWithState` 或写入 Redis `SET NX EX`。

## 4. 离线全量同步（DataX）与增量 CDC（Flink SQL）

- **全量同步**：将 `cluster/datax_job_example.json` 中的 `${MYSQL_*}` / `${CLICKHOUSE_*}` / `${BATCH_DATE}` 替换为真实参数后执行：
  ```bash
  python datax.py -p"-DBATCH_DATE=2026-12-02" cluster/datax_job_example.json
  ```
- **增量 CDC**：准备好 Flink 1.18+ 与 `mysql-cdc` / `kafka` connector JAR 后，在 Flink SQL Client 中执行 `cluster/sql/flink_cdc_pipeline.sql`。

## 5. Hive SCD2 拉链表重算与校验

```bash
hive -f cluster/sql/hive_scd2_example.sql -hivevar batch_date=2026-12-02
```

切换 `dim_shipment_scd2_stage` 前必须校验：
1. `is_current = 1` 按 `shipment_id` 聚合 `COUNT(*) > 1` 的记录数为 `0`。
2. `valid_from >= valid_to` 的记录数为 `0`。
3. 同一主键不存在区间重叠（`a.valid_from < b.valid_to AND b.valid_from < a.valid_to`）。

## 6. 清理参考容器

```bash
docker compose -f cluster/docker-compose.yml down -v
```
