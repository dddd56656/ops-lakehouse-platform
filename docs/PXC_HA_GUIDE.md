# 高可用数据库集群（MySQL PXC 3 节点 / MSSQL）部署与容灾指南

> 对应履历：**模块一 #2 高可用数据库集群 (PXC / MSSQL)**。
> 参考拓扑文件：[../infra/pxc/docker-compose.pxc.yml](../infra/pxc/docker-compose.pxc.yml) 与运维速查 [../infra/pxc/README.md](../infra/pxc/README.md)。
> **说明**：本指南为内网高可用架构蓝图；当前开发机仅验证了 Compose YAML 结构，未启动真实 3 节点 PXC 容器集群。

## 1. 为什么选型 3 节点 PXC（Percona XtraDB Cluster）

- **同步多主（Galera Replication）**：节点间基于认证复制（Certification-based Replication），相比传统异步主从大幅降低主节点故障时的数据丢失窗口。
- **奇数仲裁防脑裂**：3 节点集群 Quorum = 2；允许单节点宕机继续提供读写，剩余 1 节点孤岛自动拒绝写入以防双写脑裂。
- **读写分离网关配合**：生产环境前置 **ProxySQL / HAProxy**，常规业务**单点写主节点 + 多节点读**，规避多节点并发写热点行导致乐观认证回滚（`Deadlock found when trying to get lock`）。

```text
Spring Cloud / SSO Gateway / Outbox Worker
                   │
                   ▼
        ProxySQL / HAProxy (6033)
        ├── Writer Hostgroup (HG10): pxc-node1 (主写)
        └── Reader Hostgroup (HG20): pxc-node2 / pxc-node3 (只读分担)
                   │
      ┌────────────┼────────────┐
      ▼            ▼            ▼
  pxc-node1    pxc-node2    pxc-node3
   (Galera 同步复制 / SST: xtrabackup-v2)
```

## 2. 关键参数基线（与 `docker-compose.pxc.yml` 对齐）

| 参数 | 建议值 | 作用说明 |
| :--- | :--- | :--- |
| `wsrep_sst_method` | `xtrabackup-v2` | 物理热备方式全量同步，低锁开销 |
| `pxc_strict_mode` | `ENFORCING` | 强校验 InnoDB 引擎、显式主键，阻断不安全 DDL |
| `binlog_format` | `ROW` | Galera 强制要求行级复制 |
| `innodb_autoinc_lock_mode` | `2` (interleaved) | Galera 兼容自增锁模式，避免锁表死锁 |
| `character_set_server` | `utf8mb4` | 支持完整中文与 Emoji |

## 3. 分步上线与故障演练流程

### 3.1 初始化集群
1. 配置 `infra/pxc/.env`（强随机密码，禁止入库）。
2. 按 `node1 -> node2 -> node3` 顺序启动，确认每个节点 `wsrep_local_state_comment = Synced`。
3. 检查 `SHOW STATUS LIKE 'wsrep_cluster_size'` 返回 `3` 且 `wsrep_cluster_status = Primary`。

### 3.2 单节点宕机与自动恢复演练
1. 停止 `pxc-node2`：`docker stop pxc-node2`。
2. 在 `pxc-node1` 检查 `wsrep_cluster_size` 降至 `2`，`wsrep_cluster_status` 仍为 `Primary`，业务写入正常。
3. 重启 `pxc-node2`：`docker start pxc-node2`，观察日志走 **IST**（增量）追平并恢复 `Synced`。

### 3.3 全集群断电重启（Bootstrap 顺序防坑）
**绝对禁止随意选节点执行 `wsrep-new-cluster`！**
1. 逐台查看 `/var/lib/mysql/grastate.dat` 中的 `seqno` 与 `safe_to_bootstrap`：
   - 找到 `safe_to_bootstrap: 1`（或 `seqno` 最大）的节点。
   - 仅在该节点以 `--wsrep-new-cluster` 启动引导首节点，其余节点正常加入。
2. 全集群恢复后核对 `wsrep_cluster_size = 3`。

### 3.4 定期备份与恢复校验
- 使用 `Percona XtraBackup` 每日全备 + Binlog 归档（详见 `infra/pxc/README.md`）。
- **必须定期在隔离测试实例演练 `xtrabackup --prepare` 与数据还原**，验证 RPO/RTO 达标，避免“有备份但不可恢复”。

## 4. 与 MSSQL 高可用方案对照（政企/测绘项目常见双底座）

| 维度 | MySQL PXC 8.0 | MSSQL Always On AG |
| :--- | :--- | :--- |
| 适用生态 | Linux/Kylin 开源栈、Spring Cloud、Python | Windows Server / .NET / 既有城地政企软件 |
| 同步方式 | Galera 认证同步多主 | 同步提交（HA）/ 异步提交（异地容灾） |
| 仲裁组件 | 奇数节点 / Galera Arbitrator (`garbd`) | WSFC（Windows Failover Cluster）+ 文件共享见证 |
| 运维要点 | 强主键约束、避免多主热点写、ProxySQL 路由 | AG 监听漂移、日志截断与 TempDB 容量规划 |

## 5. `platform_core` 从 SQLite 原型迁移到 PXC 的映射建议

本仓 `platform_core/` 采用零依赖 SQLite 保证单机 100% 可跑通。迁移至 PXC 生产环境时，表结构与事务语义保持 1:1 映射：
1. 所有表保留显式主键（满足 `pxc_strict_mode=ENFORCING`）。
2. `orders.idempotency_key`、`outbox_events.idempotency_key`、`processed_inbox.idempotency_key`、`sync_apply_log.idempotency_key` 保持 **UNIQUE 索引**，由数据库强约束兜底幂等。
3. 事务中将 `BEGIN IMMEDIATE` 替换为 InnoDB `SELECT ... FOR UPDATE` 或乐观锁 `UPDATE ... WHERE order_id=? AND version=?` 校验受影响行数。
4. JWT 吊销黑名单（`revoked_tokens`）同步镜像到 Redis（TTL = `exp - now`）实现网关毫秒级鉴权校验，DB 作为审计与容灾兜底。
