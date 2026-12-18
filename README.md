# ops-lakehouse-platform

**实时可观测、数据湖仓（双 SCD2 拉链表）、事务外盒 / 死信重放、SSO/RBAC 与多路召回推荐一体化企业控制面**

> 作者：**苏炜炜 (Su Weiwei)** | 许可：[MIT](./LICENSE)
> **融合故事**：将原本分散的 `realtime-lakehouse-lab`（流式告警 + SCD2 数仓 + 推荐算法）与 `cloud-infra-sso-blueprint`（HS256 JWT / RBAC + 事务外盒 + 订单状态机 + 内网 CI/CD 蓝图）**真正打通融合为一个闭环平台**——共享 **1 个 SQLite WAL 数据库（`ops_platform.db`）**、**1 个受 Bearer JWT + 7 角色多租户 RBAC 保护的 REST 网关**、**1 套统一 CLI** 与 **1 个零外部 CDN 依赖的 5-Tab 运维控制台**。

---

## 1. 诚实边界说明：单机可运行闭环 vs 多节点生产蓝图

| 层级 | 包含内容 | 当前验证状态 |
| :--- | :--- | :--- |
| **单机可运行闭环层（`ops_platform/`）** | Python 3.10+ 标准库 + `numpy`（仅 LR 推荐器依赖）；单一 SQLite WAL 库（16 张核心表 + 历史/批日志表）、HS256 JWT / PBKDF2 / Refresh 轮换重放吊销 / 7 角色 RBAC、滑动窗口告警与延迟分位数、**市政 GIS 电子围栏（Haversine / 射线法 / 网格空间索引 / GeoJSON）**、**告警 → Outbox → `dim_truck_scd2` → 订单升级自动闭环**、**库存预留 Saga 与补偿回滚（20 线程抢购零超卖）**、**令牌桶限流（429）/ 熔断器 / W3C `traceparent` / Prometheus `/metrics` / OpenAPI 3.1 `/openapi.json`**、指数退避与 DLQ 重放、双 SCD2 时点回溯与审计、`TF-IDF + LOO 热度 + NumPy L2 LR` 推荐 API、`知远` `/api/nasa/apod` 离线契约、零 CDN 5-Tab 控制台（含内联 SVG 实时车队态势图） | **✅ Windows / Python 3.11.5 / NumPy 2.4.6 实跑通过**（16/16 `unittest` + v2.0 `demo` + 压测基准 `scripts/bench_platform.py`） |
| **多节点集群蓝图层（`infra/`）** | 6 个 K8s 清单、Helm v2 Chart（`ops-platform-chart`）、Jenkinsfile（Build → Test → Harbor Push → Helm Rollout → Rollback）、3 节点 MySQL PXC 8.0 Compose、Harbor 离线手册、Kafka KRaft / ClickHouse / Redis / Superset Compose、PySpark Structured Streaming、Hive SCD2 SQL、Flink SQL CDC 与 DataX 模板 | **✅ PyYAML / JSON / Python AST / Go 模板括号静态校验通过**（未在本机拉起真实 K8s / Kafka / ClickHouse / PXC 集群） |
| **架构文档层（`docs/`）** | 内网 CI/CD 分步手册、PXC/MSSQL 高可用容灾指南、Spring Cloud / Nacos / RocketMQ / GeoScene 麒麟封网 / React+Zustand / Flutter Clean Arch 蓝图、湖仓集群部署手册 | **📄 部署 SOP 与生产迁移参考** |

> **指标说明**：所有遥测、运单与推荐样本均为**可复现确定性合成数据**；告警检测延迟（`p50=0.0214ms`）衡量的是**单进程内存滑动窗口检测耗时**，不代表 Kafka/Spark 分布式端到端 SLA；单容器部署使用 SQLite WAL，多副本生产部署应替换为 MySQL PXC / PostgreSQL 共享存储（见 [docs/PXC_HA_GUIDE.md](./docs/PXC_HA_GUIDE.md)）。

---

## 2. 端到端闭环架构图

```mermaid
flowchart LR
    subgraph Auth["统一鉴权层 (auth.py)"]
        JWT["HS256 JWT + PBKDF2-HMAC-SHA256\nRefresh 轮换 & 重放全家族吊销\n7 角色多租户 RBAC"]
    end

    subgraph GW["REST 网关 & 零 CDN 控制台 (server.py + index.html)"]
        API["Bearer JWT API Gateway\n+ /api/nasa/apod (知远契约)"]
        UI["5-Tab Ops Dashboard\n(零外部 CDN / 内联 SVG)"]
    end

    subgraph Core["闭环业务引擎 (pipeline.py + recommender.py)"]
        TEL["遥测摄入\n滑动窗口 / 冷却去重"]
        ALR["alerts\n(确定性 alert_id)"]
        OUT["outbox_events\n(幂等键 / 指数退避 / DLQ)"]
        INB["inbox_applied\n(精确一次消费)"]
        TRK["dim_truck_scd2\nHEALTHY → ALERTING → RECOVERED"]
        ORD["orders 状态机\n(乐观锁 version 自动升级 DELAYED)"]
        SHP["dim_shipment_scd2\n(每日快照 & 删除关链)"]
        AUD["双表 SCD2 审计器\n+ as_of 时点回溯"]
        REC["TF-IDF + Tag + LOO 热度召回\n+ NumPy L2 LR 排序"]
    end

    DB[("单一 SQLite WAL 数据库\nops_platform.db")]

    UI --> API
    API --> JWT
    JWT -->|Guard EVERY /api/*| TEL
    JWT -->|Commit-safe audit_logs| DB

    TEL -->|"新告警原子事务 (BEGIN IMMEDIATE)"| ALR
    ALR -->|"(a) 确定性 idempotency_key"| OUT
    ALR -->|"(b) 拉链状态流转"| TRK
    ALR -->|"(c) Critical 自动升级"| ORD
    ORD --> OUT
    OUT -->|"退避重试 / 模拟抖动 / 手动 DLQ 重放"| INB

    SHP --> AUD
    TRK --> AUD
    REC --> DB
    Core --- DB
```

---

## 3. 目录结构与统一 Schema

```text
ops-lakehouse-platform/
├── ops_platform/
│   ├── db.py                 # 单库 SQLite WAL (16 核心表，含 geo_fences / inventory_items /
│   │                         #   saga_instances + idempotent trace_id 列迁移) + Commit-Safe 审计
│   ├── auth.py               # HS256 JWT、PBKDF2、Refresh 轮换重放吊销、7 角色多租户 RBAC
│   ├── geo_gis.py            # 市政 GIS：Haversine、射线法电子围栏、网格空间索引、GeoJSON 构建器
│   ├── saga.py               # 库存预留 Saga：RESERVE → PAYMENT → CONFIRM / RELEASE_STOCK 补偿
│   ├── observability.py      # 令牌桶限流 (429)、熔断器、W3C traceparent、Prometheus /metrics
│   ├── openapi.py            # OpenAPI 3.1.0 规范生成器 (/openapi.json，34 条路径)
│   ├── pipeline.py           # 滑动窗口 + 电子围栏告警 → Outbox → dim_truck_scd2 → 订单升级引擎
│   ├── recommender.py        # 轻量 TF-IDF + 三路召回（LOO 热度零泄漏）+ NumPy L2 LR 在线推荐与评估
│   ├── server.py             # ThreadingHTTPServer Bearer-JWT REST 网关 + 限流/追踪/指标中间件
│   ├── cli.py                # 统一入口：demo / serve / audit-scd2
│   └── static/index.html     # 零外部 CDN 5-Tab 控制面看板（含内联 SVG 车队围栏态势图与 Saga 面板）
├── scripts/
│   └── bench_platform.py     # 单机 SQLite WAL / HTTP / Saga 并发基准脚本（输出 docs/bench_results.json）
├── infra/
│   ├── k8s/                  # 6 个清单：namespace / configmap / deployment / service / ingress / hpa
│   ├── helm/ops-platform-chart/ # Helm v2 Chart（Chart.yaml / values.yaml / templates/）
│   ├── jenkins/Jenkinsfile   # Build → Test → Harbor Push → Helm Rollout → Rollback
│   ├── pxc/                  # 3 节点 Percona XtraDB Cluster 8.0 Compose 与热备速查
│   ├── harbor/               # 离线 Harbor 部署与 TLS / Robot Account 指南
│   └── lakehouse/            # Kafka KRaft / ClickHouse / Redis / Superset Compose、PySpark、DataX、SQL
├── docs/                     # 集群部署、CI/CD、PXC 高可用、Spring Cloud / GIS / 多端架构文档
├── tests/test_ops_platform.py # 16 项 unittest/pytest 兼容测试（含 GIS、Saga 并发、429/熔断/指标/OpenAPI）
├── .github/workflows/ci.yml
├── pyproject.toml
└── LICENSE                   # MIT © 2026 苏炜炜
```

---

## 4. 快速开始

环境要求：Python `>=3.10`（实测 `3.11.5`），运行时依赖仅 `numpy>=1.24`（测试 YAML 校验需 `PyYAML`）。

```powershell
# Windows PowerShell 建议开启 UTF-8
$env:PYTHONUTF8 = "1"
$env:PYTHONDONTWRITEBYTECODE = "1"

# 1. 运行全链路闭环演示（使用临时 SQLite WAL 库自动清理）
python -m ops_platform.cli demo

# 2. 启动统一 REST 网关 + 5-Tab 运维控制台（默认启用本地沙箱演示账号）
# 生产环境请注入强随机 OPS_JWT_SECRET 并加 --no-seed-demo
python -m ops_platform.cli serve --host 127.0.0.1 --port 8080 --db ops_platform.db

# 3. 对已有数据库执行双表 SCD2 完整性审计
python -m ops_platform.cli audit-scd2 --db ops_platform.db

# 4. 运行全部测试（含 HTTP 网关、闭环幂等、推荐无泄漏与 infra 静态校验）
python -m unittest discover -s tests -p "test_*.py" -v
```

### 5-Tab 控制面看板

打开 `http://127.0.0.1:8080/` 即可体验（零外部 CDN，全内联 CSS/JS/SVG）：
1. **认证与角色切换**：7 种角色 × 2 租户沙箱快捷登录、JWT Claims 实时解码、权限矩阵展示、Refresh 轮换、登出吊销及 `知远` `/api/nasa/apod` 契约校验。
2. **遥测与实时告警**：一键注入 `6 车 × 60 步` 遥测闭环触发、规则与严重等级分布条图、延迟分位数 KPI、人工 `Ack` 确认与最新遥测流。
3. **订单、外盒与 DLQ 重放**：幂等下单（支持绑定 `truck_id`）、乐观锁状态流转、模拟下游抖动失败触发退避与 `DEAD_LETTER` 隔离、单条/批量 RBAC 死信重放。
4. **SCD2 时点回溯与审计**：一键载入 5 天运单拉链、双表完整性审计卡片、`as_of` 时间旅行（预设 `00:05Z` / `00:20Z` / `00:55Z` 及运单 Day2/Day4）、完整 `HEALTHY → ALERTING → RECOVERED` 状态轨迹。
5. **推荐评估与 RBAC 审计日志**：在线技能/用户推荐查询、LR vs TF-IDF vs Popularity 指标对比、L2 特征权重图（直观呈现 `popularity ≈ 0` 无目标泄漏）、Commit-Safe 安全审计日志检索。

---

## 5. 本机实测结果（v2.0 · Windows / Python 3.11.5 / NumPy 2.4.6）

### 单元测试与静态校验
- `PYTHONDONTWRITEBYTECODE=1 python -m unittest discover -s tests -p "test_*.py" -v` → **16/16 PASS（12.647s）**
- 覆盖：WAL 16 表 Schema、PBKDF2/HS256 JWT/篡改/`alg=none`/Refresh 重放吊销/7 角色 RBAC、遥测→告警→电子围栏→Outbox→SCD2→订单自动升级闭环及重放幂等、指数退避/DLQ 重放、双 SCD2 审计与篡改检出、零泄漏 L2 LR 推荐、射线法电子围栏/Haversine/网格空间索引与暴力搜索 100% 一致/RFC 7946 GeoJSON、**Saga 支付失败补偿回滚 + 20 线程抢 5 件零超卖**、**令牌桶 429 / 熔断器状态机 / W3C `traceparent` 审计落盘 / Prometheus `/metrics` / OpenAPI 3.1.0（34 条路径）**、6 K8s + Helm v2 + PXC + Lakehouse YAML/JSON/AST/CI 校验。

### 端到端闭环 `demo` 实测摘要
- **存储与安全**：`db=WAL`、`tamper_blocked=True`、`alg_none_blocked=True`、`refresh_replay_revoked_family=True`。
- **遥测 + 电子围栏 → 告警 → 外盒 → SCD2 → 订单自动升级**：
  - 处理事件 **360** 条（`6 车 × 60 步`），触发告警 **18** 条（`low_fuel: 6, off_route: 6, geo_fence_violation: 4, prolonged_stop: 2`），冷却去重抑制 **57** 条；`TRUCK-001` 基线与 `TRUCK-005` 毛刺均为 **0 误报**。
  - 原子写入 **25** 条外盒事件（18 告警 + 5 车辆恢复 + 2 Critical 订单升级）、**18** 次 `dim_truck_scd2` 拉链流转、**5** 次恢复；`TRUCK-002 → DELAYED(v3)`、`TRUCK-006 → DELAYED(v3)`；重放 `dup_skipped=360, double_alerts=0, double_outbox=0`。
  - 单进程内存检测耗时（ms）：`mean=0.0256, p50=0.0199, p95=0.045, p99=0.0833, max=0.2742`。
- **事务外盒退避与 DLQ 重放**：`stale_lock_blocked=True`、`flaky_retried=1 → dead_lettered=1 → replayed=1 → delivered=30, applied_total=30, pending=0, dead_letter=0, total_replays=1`。
- **双 SCD2 审计与时间旅行**：`audit_valid=True`；`dim_truck_scd2`（24 行，0 重叠，0 多重当前键）、`dim_shipment_scd2`（18 行，0 重叠，0 多重当前键）；`TRUCK-002` `00:20Z=ALERTING → 00:55Z=RECOVERED`。
- **GIS 与库存 Saga**：GeoJSON `features=18`（含围栏、轨迹与车辆），最近车辆 `TRUCK-001(55763.15m)`；Saga 支付失败自动 `COMPENSATED`，20 线程抢 5 件 `completed=5, oos=15, final_qty=0`。
- **零泄漏推荐评估（用户级 70/30 + 训练集 LOO 热度）**：`loss=0.6931 → 0.4296`，**LR** `AUC=0.8250, P@5=0.7556, R@5=0.2234, NDCG@5=0.7832`（vs TF-IDF `AUC=0.7937, NDCG@5=0.7811`，Popularity `AUC=0.5010`），权重 `popularity=-0.0605`。
- **HTTP 网关与契约**：`unauth=401, ext_orders=403, ext_apod=200 (zhiyuan-apod-v1), cross_tenant=403, alerts=200, gis=200, inventory=200, scd2_audit=200, rec_eval=200, audit_logs=200, openapi=3.1.0 (paths=34), metrics=200`。

### 单机基准测试（`scripts/bench_platform.py`，完整 JSON 见 [docs/bench_results.json](./docs/bench_results.json)）
> 声明：以下为**单机 Windows / Python 3.11.5 / localhost `ThreadingHTTPServer` + SQLite WAL** 实测，不代表分布式 Kafka / Spark / K8s 生产集群吞吐 SLA。

| 基准项 | 参数 | 吞吐 / 结果 | 延迟 (ms) |
| :--- | :--- | :--- | :--- |
| **遥测端到端入库（含 GIS + Outbox + SCD2）** | 720 事件（12 车 × 60 步） | **3838.6 events/s**（187.57 ms，22 告警 / 8 围栏越界） | 检测器 `p50=0.0218 / p95=0.0427 / p99=0.0539` |
| **并发 HTTP 网关（6 路由混合）** | 8 线程 × 240 请求（0 错误） | **164.3 req/s**（1.461 s） | `mean=47.812 / p50=45.168 / p95=77.829 / p99=88.535` |
| **库存 Saga 秒杀并发压测** | 20 线程争抢 5 件库存 | **5 COMPLETED / 15 OOS / `oversold=false`**（106.01 ms） | `final_available_qty=0, final_reserved_qty=0` |

```powershell
# 复现基准报告
python scripts/bench_platform.py --out docs/bench_results.json
```

---

## 6. 进阶参考文档

- [集群部署手册（Kafka / ClickHouse / Spark / Hive / Flink CDC / DataX）](./docs/CLUSTER_DEPLOY_STEPS.md)
- [内网全封闭 CI/CD 手册（GitLab / Jenkins / Harbor / K8s / Helm）](./docs/INFRA_CICD_STEPS.md)
- [3 节点 MySQL PXC / MSSQL 高可用部署与容灾演练指南](./docs/PXC_HA_GUIDE.md)
- [Spring Cloud / GeoScene 麒麟封网 / React+Zustand / Flutter 多端蓝图](./docs/SPRING_CLOUD_AND_GIS_BLUEPRINT.md)
- [Harbor 离线仓库指南](./infra/harbor/offline-install-guide.md) | [PXC 运维速查](./infra/pxc/README.md)

## 许可证

[MIT License](./LICENSE) © 2026 苏炜炜 (Su Weiwei)
