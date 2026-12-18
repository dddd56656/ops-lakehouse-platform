# 企业级内网 CI/CD（GitLab + Jenkins + Harbor + K8s/Helm）分步落地手册

> 对应履历：**模块一 #1 企业级全封闭 CI/CD 运维流水线**。
> 本文是面向纯内网/封网环境的分步标准作业蓝图（SOP），本仓库中的 K8s YAML 与 Helm Chart 已完成离线语法与结构校验，但未在当前开发机拉起真实 K8s/Jenkins 集群。

## 1. 整体架构拓扑

```text
开发者推送代码
   │
   ▼
内网 GitLab (分支保护 + Webhook)
   │
   ▼
Jenkins Pipeline (infra/jenkins/Jenkinsfile)
   ├── 1. Build    : 编译检查 + docker build (--pull=false 离线基础镜像)
   ├── 2. Test     : unittest + demo 冒烟 + helm lint/template
   ├── 3. Push     : Robot Account 推送至私有 Harbor
   ├── 4. Rollout  : helm upgrade --install --atomic --wait (RollingUpdate)
   └── 5. Rollback : 异常或人工触发 helm rollback 至历史 revision
   │
   ▼
Kubernetes 集群 (platform-sso 命名空间)
   ├── Namespace  (pod-security: restricted)
   ├── ConfigMap  (非敏感运行参数与中间件地址)
   ├── Secret     (外部注入 JWT 密钥 / TLS / Harbor 拉取凭据)
   ├── Deployment (双副本、非 root、只读根文件系统、探针)
   ├── Service    (ClusterIP)
   ├── Ingress    (Nginx TLS 终结)
   └── HPA        (autoscaling/v2 CPU/内存弹性扩缩)
```

## 2. 分步部署清单

### Step 1：准备私有 Harbor 仓库
按 [../infra/harbor/offline-install-guide.md](../infra/harbor/offline-install-guide.md) 完成：
- 导入 `harbor-offline-installer` 与私有 CA 证书；
- 创建 `platform` 私有项目与最小权限 `robot$jenkins` / `robot$k8s-puller`；
- 确保所有 K8s 节点已信任 `ca.crt`。

### Step 2：创建命名空间与外部 Secret（严禁提交密钥进 Git）

```bash
kubectl apply -f infra/k8s/namespace.yaml

# 生成强随机 JWT 密钥（仅在受控终端执行）
JWT_SECRET="$(openssl rand -base64 36)"
kubectl -n platform-sso create secret generic sso-gateway-secret \
  --from-literal=jwt-secret="${JWT_SECRET}"

# 创建 Harbor 拉取 Secret
kubectl -n platform-sso create secret docker-registry harbor-pull-secret \
  --docker-server=harbor.internal.example \
  --docker-username='robot$k8s-puller' \
  --docker-password='<harbor-pull-robot-token>'

# 创建 Ingress TLS Secret
kubectl -n platform-sso create secret tls sso-gateway-tls \
  --cert=/data/harbor/certs/sso.crt \
  --key=/data/harbor/certs/sso.key
```

### Step 3：直接 Apply 原生 K8s 清单（校验阶段 / 无 Helm 场景）

```bash
kubectl apply -f infra/k8s/configmap.yaml
kubectl apply -f infra/k8s/deployment.yaml
kubectl apply -f infra/k8s/service.yaml
kubectl apply -f infra/k8s/ingress.yaml
kubectl apply -f infra/k8s/hpa.yaml

# 验收命令
kubectl -n platform-sso get pods,svc,ingress,hpa
kubectl -n platform-sso rollout status deployment/sso-gateway --timeout=180s
```

### Step 4：使用 Helm Chart 参数化发布（推荐生产路径）

```bash
# 本地校验与渲染预览
helm lint infra/helm/app-chart
helm template sso-gateway infra/helm/app-chart --namespace platform-sso

# 原子升级发布（失败自动回滚）
helm upgrade --install sso-gateway infra/helm/app-chart \
  --namespace platform-sso \
  --create-namespace \
  --set image.repository=harbor.internal.example/platform/sso-gateway \
  --set image.tag=0.1.0 \
  --atomic --wait --timeout 5m
```

### Step 5：配置 Jenkins 凭据与流水线
1. 在 Jenkins **Manage Credentials** 中创建：
   - `harbor-robot`（Username with password，Harbor 推送机器人账号）
   - `kubeconfig-prod`（Secret file，仅授予目标命名空间最小 RBAC 权限）
2. 新建 Pipeline 任务，SCM 指向本仓库，Script Path 填 `infra/jenkins/Jenkinsfile`。
3. 首次运行选择 `ACTION=DEPLOY`；如遇上线异常或演练回退，选择 `ACTION=ROLLBACK` 并指定 `ROLLBACK_REVISION`（`0` 表示上一版本）。

## 3. 回滚与发布后验收清单

- [ ] `kubectl -n platform-sso get pods` 显示所有副本 `1/1 Running` 且无 `CrashLoopBackOff` / 高重启计数
- [ ] `GET /health` 返回 `200 {"status": "ok"}`
- [ ] 未携带 Token 访问 `GET /api/orders` 返回 `401`
- [ ] `external_client` 角色访问 `GET /api/orders` 返回 `403`、访问 `GET /api/nasa/apod` 返回 `200`
- [ ] 演练 `helm history sso-gateway -n platform-sso` 与 `helm rollback sso-gateway 0 -n platform-sso` 成功恢复上一版本
- [ ] 确认 ConfigMap 与 Git 仓库无任何明文密码/私钥

## 4. 生产化注意事项

- 当前 `infra/k8s/deployment.yaml` 中的 `emptyDir` SQLite 仅作为**单机/原型参考**；多副本生产环境必须替换为共享 **MySQL PXC**（见 [PXC_HA_GUIDE.md](./PXC_HA_GUIDE.md)）或 PostgreSQL 主从，否则各 Pod 数据与 JWT 吊销黑名单将不一致（吊销黑名单建议配合 Redis SETEX 共享存储）。
- 建议叠加 `PodDisruptionBudget`、`NetworkPolicy` 与 Prometheus `/metrics` 抓点。
