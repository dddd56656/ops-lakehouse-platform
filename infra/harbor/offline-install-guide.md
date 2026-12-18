# Harbor 离线私有镜像仓库部署指南

> **范围说明**：面向纯内网 / 封网环境（如政企、城地内网机房），配合 Jenkins + GitLab + K8s 构建闭环镜像流。本文为离线标准作业参考手册。

## 1. 离线包与前置条件（有网中转机准备）

- 目标服务器建议：Ubuntu 22.04 LTS / Kylin V10 SPx，4C 8G+，独立数据盘 `/data/harbor`（≥ 200GB）。
- 下载对应版本 Harbor **offline installer**（包含全套镜像 tar 包）：
  - `harbor-offline-installer-v2.x.x.tgz`
  - 同步校验 `sha256sum`，通过物理介质 / 内网安全渡槽导入。
- 预装工具：`docker`、`docker compose v2`、`openssl`。

## 2. 生成内网自签名 CA 与 TLS 证书

```bash
mkdir -p /data/harbor/certs && cd /data/harbor/certs

# 1) 生成私有 CA
openssl genrsa -out ca.key 4096
openssl req -x509 -new -nodes -sha512 -days 3650 \
  -subj "/C=CN/ST=Shanghai/O=InternalPlatform/CN=InternalRootCA" \
  -key ca.key -out ca.crt

# 2) 生成 Harbor 域名证书（含 SAN）
openssl genrsa -out harbor.key 4096
openssl req -new -sha512 \
  -subj "/C=CN/ST=Shanghai/O=InternalPlatform/CN=harbor.internal.example" \
  -key harbor.key -out harbor.csr

cat > v3.ext <<'EOF'
authorityKeyIdentifier=keyid,issuer
basicConstraints=CA:FALSE
keyUsage = digitalSignature, nonRepudiation, keyEncipherment, dataEncipherment
extendedKeyUsage = serverAuth
subjectAltName = @alt_names
[alt_names]
DNS.1 = harbor.internal.example
DNS.2 = harbor
EOF

openssl x509 -req -sha512 -days 825 \
  -extfile v3.ext \
  -CA ca.crt -CAkey ca.key -CAcreateserial \
  -in harbor.csr -out harbor.crt
```

将 `ca.crt` 分发至所有 Jenkins 节点与 K8s Worker 节点系统信任库（Ubuntu: `/usr/local/share/ca-certificates/` + `update-ca-certificates`；Kylin/RHEL: `/etc/pki/ca-trust/source/anchors/` + `update-ca-trust`），并重启 containerd / Docker。

## 3. 配置与安装

```bash
tar -xzf harbor-offline-installer-v2.x.x.tgz -C /opt
cd /opt/harbor
cp harbor.yml.tmpl harbor.yml
```

核心修改项：

- `hostname: harbor.internal.example`
- `https.port: 443`、`https.certificate` 与 `https.private_key` 指向上述证书
- `data_volume: /data/harbor`
- `harbor_admin_password`：安装后立即在 Web UI 修改强口令
- `database.password`：设为强口令（切勿保留默认示例值）

执行安装（含离线镜像导入）：

```bash
./install.sh --with-trivy   # 若离线包已内置 Trivy 库可开启漏洞扫描
```

## 4. 项目、Robot Account 与 K8s Pull Secret

1. 创建项目 `platform`（访问级别：**私有**）。
2. 为 Jenkins 创建 **Project Robot Account**（最小权限：`Push Repository` + `Pull Repository`），写入 Jenkins Credentials `harbor-robot`。
3. 为 K8s 创建只读 Robot Account（仅 `Pull`），生成 `imagePullSecret`：

```bash
kubectl -n platform-sso create secret docker-registry harbor-pull-secret \
  --docker-server=harbor.internal.example \
  --docker-username='robot$k8s-puller' \
  --docker-password='<from-vault-or-prompt>'
```

## 5. 基础镜像离线摆渡与日常运维

- **基础镜像导入**：有网机 `docker pull` 后 `docker save` 成 tar，内网 `docker load && docker tag && docker push harbor.internal.example/base/...`。
- **标签保留与垃圾回收（GC）**：配置 Tag Retention Policy（如保留最近 10 个版本 + `release-*` 标签），每周低峰执行 Harbor GC 释放磁盘。
- **备份策略**：定期备份 `/data/harbor/database`、`harbor.yml` 与证书私钥；镜像存储使用 RAID/对象存储快照。
- **故障排查**：优先检查 `docker compose -f /opt/harbor/docker-compose.yml ps`、`core.log` 及宿主机磁盘/inode 使用率。
