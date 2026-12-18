# ops-lakehouse-platform

**实时可观测、数据湖仓（双 SCD2 拉链表）、事务外盒 / 死信重放、SSO/RBAC 与多路召回推荐一体化企业控制面**

> 作者：**苏炜炜 (Su Weiwei)** | 许可：[MIT](./LICENSE)
> **融合故事**：将原本分散的 `realtime-lakehouse-lab`（流式告警 + SCD2 数仓 + 推荐算法）与 `cloud-infra-sso-blueprint`（HS256 JWT / RBAC + 事务外盒 + 订单状态机 + 内网 CI/CD 蓝图）**真正打通融合为一个闭环平台**——共享 **1 个 SQLite WAL 数据库（`ops_platform.db`）**、**1 个受 Bearer JWT + 7 角色多租户 RBAC 保护的 REST 网关**、**1 套统一 CLI** 与 **1 个零外部 CDN 依赖的 5-Tab 运维控制台**。

---

## 1. 诚实边界说明：单机可运行闭环 vs 多节点生产蓝图

| 层级 | 包含内容 | 当前验证状态 |
| :--- | :--- | :--- |
| **单机可运行闭环层（`ops_platform/`）** | Python 3.10+ 标准库 + `numpy`（仅 LR 推荐器依赖）；单一 SQLite WAL 库（13 张核心表 + 历史/批日志表）、HS256 JWT / PBKDF2 / Refresh 轮换重放吊销 / 7 角色 RBAC、滑动窗口告警与延迟分位数、**告警 → Outbox → `dim_truck_scd2` → 订单升级自动闭环**、指数退避与 DLQ 重放、双 SCD2 时点回溯与完整性审计、`TF-IDF + LOO 热度 + NumPy L2 LR` 推荐 API、`知远` `/api/nasa/apod` 离线契约、零 CDN 5-Tab 控制台 | **✅ Windows / Python 3.11.5 / NumPy 2.4.6 实跑通过**（13/13 `unittest` + `demo` 全链路闭环） |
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
│   ├── db.py                 # 单库 SQLite WAL (13 核心表: users / refresh_tokens / revoked_jtis /
│   │                         #   audit_logs / telemetry_events / alerts / orders / outbox_events /
│   │                         #   inbox_applied / dim_shipment_scd2 / dim_truck_scd2 /
│   │                         #   user_interactions / items) + Commit-Safe 审计日志
│   ├── auth.py               # HS256 JWT、PBKDF2、Refresh 轮换重放吊销、7 角色多租户 RBAC
│   ├── pipeline.py           # 滑动窗口告警 → Outbox → dim_truck_scd2 → 订单自动升级闭环引擎、
│   │                         #   指数退避调度器、DLQ 重放、双 SCD2 时点回溯与审计器
│   ├── recommender.py        # 轻量 TF-IDF + 三路召回（LOO 热度零泄漏）+ NumPy L2 LR 在线推荐与评估
│   ├── server.py             # ThreadingHTTPServer Bearer-JWT REST 网关 + 静态资源服务
│   ├── cli.py                # 统一入口：demo / serve / audit-scd2
│   └── static/index.html     # 零外部 CDN 5-Tab 企业控制面看板
├── infra/
│   ├── k8s/                  # 6 个清单：namespace / configmap / deployment / service / ingress / hpa
│   ├── helm/ops-platform-chart/ # Helm v2 Chart（Chart.yaml / values.yaml / templates/）
│   ├── jenkins/Jenkinsfile   # Build → Test → Harbor Push → Helm Rollout → Rollback
│   ├── pxc/                  # 3 节点 Percona XtraDB Cluster 8.0 Compose 与热备速查
│   ├── harbor/               # 离线 Harbor 部署与 TLS / Robot Account 指南
│   └── lakehouse/            # Kafka KRaft / ClickHouse / Redis / Superset Compose、PySpark、DataX、SQL
├── docs/                     # 集群部署、CI/CD、PXC 高可用、Spring Cloud / GIS / 多端架构文档
├── tests/test_ops_platform.py # 13 项 unittest/pytest 兼容测试（含实时 HTTP 与 infra 校验）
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

## 5. 本机实测结果（Windows / Python 3.11.5 / NumPy 2.4.6）

### 单元测试
`PYTHONDONTWRITEBYTECODE=1 python -m unittest discover -s tests -p "test_*.py" -v` → **13/13 PASS（10.528s）**

### 端到端闭环 `demo` 实测输出摘要
- **存储与安全**：`db=WAL`、`tamper_blocked=True`、`alg_none_blocked=True`、`refresh_replay_revoked_family=True`（重放攻击吊销与失败登录审计均在异常回滚外 Commit-Safe 落盘）。
- **遥测 → 告警 → 外盒 → SCD2 → 订单自动升级**：
  - 处理事件 **360** 条（`6 车 × 60 步`），触发告警 **14** 条（`low_fuel: 6, off_route: 6, prolonged_stop: 2`），冷却去重抑制 **43** 条；基线 `TRUCK-001` 与毛刺 `TRUCK-005` 均为 **0 误报**。
  - 自动原子写入 **21** 条外盒事件（14 告警 + 5 车辆恢复 + 2 Critical 订单升级）、**16** 次 `dim_truck_scd2` 拉链流转、**5** 次 `ALERTING → RECOVERED` 恢复。
  - 关联订单自动升级：`TRUCK-002 → DELAYED(v3)`、`TRUCK-006 → DELAYED(v3)`；陈旧版本乐观锁拒绝 `stale_lock_blocked=True`。
  - **重放幂等性**：重复灌入相同 360 条遥测 → `duplicate_events_skipped=360, double_alerts=0, double_outbox=0`（更换 `event_id` 模拟多 Worker 重放亦为 0 重复告警）。
  - 单进程内存检测耗时（ms）：`mean=0.0261, p50=0.0214, p95=0.0483, p99=0.0675, max=0.3016`。
- **事务外盒退避与 DLQ 重放**：模拟下游抖动 `flaky_retried=1 → dead_lettered=1` → RBAC 保护手动重放 `replayed=1` → 全量消费 `delivered=26, applied_total=26, pending=0, dead_letter=0, total_replays=1`。
- **双 SCD2 时点回溯与审计**：`audit_valid=True`；`dim_truck_scd2`（21 行，0 重叠，0 多重当前键）、`dim_shipment_scd2`（18 行，0 重叠，0 多重当前键）；`TRUCK-002` 回溯 `00:20Z=ALERTING → 00:55Z=RECOVERED`。
- **零泄漏推荐评估（用户级 70/30 切分 + 训练集 LOO 热度）**：
  - 损失收敛：`0.6931 → 0.4296`
  - **LR Ranker (L2)**：`AUC=0.8250`, `Precision@5=0.7556`, `Recall@5=0.2234`, `NDCG@5=0.7832`
  - TF-IDF Baseline：`AUC=0.7937`, `NDCG@5=0.7811` | Popularity Baseline：`AUC=0.5010`
  - 权重：`domain_hit=+0.9475, city_match=+0.3114, seniority_fit=+0.2180, tfidf_cosine=+0.0993, tag_jaccard=+0.0974, popularity=-0.0605`（无热度自泄漏）
- **HTTP 网关 RBAC 冒烟（覆盖全部 5 大域）**：`unauth=401, ext_orders=403, ext_apod=200 (zhiyuan-apod-v1), cross_tenant=403, alerts=200, scd2_audit=200, rec_eval=200, audit_logs=200`。

---

## 6. 进阶参考文档

- [集群部署手册（Kafka / ClickHouse / Spark / Hive / Flink CDC / DataX）](./docs/CLUSTER_DEPLOY_STEPS.md)
- [内网全封闭 CI/CD 手册（GitLab / Jenkins / Harbor / K8s / Helm）](./docs/INFRA_CICD_STEPS.md)
- [3 节点 MySQL PXC / MSSQL 高可用部署与容灾演练指南](./docs/PXC_HA_GUIDE.md)
- [Spring Cloud / GeoScene 麒麟封网 / React+Zustand / Flutter 多端蓝图](./docs/SPRING_CLOUD_AND_GIS_BLUEPRINT.md)
- [Harbor 离线仓库指南](./infra/harbor/offline-install-guide.md) | [PXC 运维速查](./infra/pxc/README.md)

## 许可证

[MIT License](./LICENSE) © 2026 苏炜炜 (Su Weiwei)
