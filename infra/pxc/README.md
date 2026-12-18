# PXC 3 节点拓扑速查与备份/健康检查说明

> **说明**：[docker-compose.pxc.yml](./docker-compose.pxc.yml) 为参考实验拓扑蓝图（非本机已运行集群），完整高可用与容灾演练见 [../../docs/PXC_HA_GUIDE.md](../../docs/PXC_HA_GUIDE.md)。

## 1. 启动前准备

在 `infra/pxc/.env` 中写入强口令（切勿提交至 Git）：

```env
PXC_ROOT_PASSWORD=<replace-with-strong-password>
PXC_XTRABACKUP_PASSWORD=<replace-with-strong-xtrabackup-password>
```

启动命令：

```bash
docker compose -f infra/pxc/docker-compose.pxc.yml up -d
```

## 2. 集群健康检查

```sql
SHOW STATUS LIKE 'wsrep_cluster_size';          -- 期望: 3
SHOW STATUS LIKE 'wsrep_cluster_status';        -- 期望: Primary
SHOW STATUS LIKE 'wsrep_local_state_comment';   -- 期望: Synced
SHOW STATUS LIKE 'wsrep_ready';                 -- 期望: ON
SHOW STATUS LIKE 'wsrep_flow_control_paused';   -- 期望: 接近 0
```

## 3. 在线热备与恢复（Percona XtraBackup）

```bash
# 建议从专责从/非主写节点备份，避免影响业务峰值写延迟
docker exec pxc-node3 xtrabackup --backup \
  --user=root --password="${PXC_ROOT_PASSWORD}" \
  --target-dir=/var/lib/mysql-backup/full_$(date +%F)

# 预处理（Apply Log）并校验备份完整性
docker exec pxc-node3 xtrabackup --prepare \
  --target-dir=/var/lib/mysql-backup/full_$(date +%F)
```

## 4. 关键注意点

1. **必须为奇数节点（≥3）**：防止脑裂（Quorum = `floor(N/2) + 1`）。
2. **避免多节点热点写冲突**：应用层尽量通过 ProxySQL / HAProxy 路由至单一写节点，其余节点承担只读查询与热备。
3. **强制主键**：`pxc-strict-mode=ENFORCING` 要求所有 InnoDB 表必须显式定义主键，否则 DDL/DML 会被拒绝。
4. **单节点失联恢复**：短时重启优先走 **IST**（增量传输）；超过 Galera gcache 窗口则自动回落至 **SST**（全量 `xtrabackup-v2`）。
