# Spring Cloud 微服务、GIS 麒麟封网、多端前端（React / Flutter）架构蓝图

> 对应履历：
> - **模块一 #3** 燃气管理工作流系统（Spring Cloud + Nacos）
> - **模块一 #4** 市政地图地理信息系统 GIS（Vue2 / ArcGIS / ECharts / Spring Boot / GeoScene Kylin 封网）
> - **模块二 #2** 现代全栈多端购物平台（React / Zustand / Vite / Node.js 20 / MongoDB）
> - **模块二 #3** 知远（天文数据全平台终端：PlantUML / React Web / Flutter `go-router` + Clean Architecture / NASA APOD）
> - **模块二 #4** 在线教育平台微服务重构（Spring Cloud Eureka / Redis / RocketMQ / MongoDB / Netty-SocketIO / 支付网关）
>
> **诚实边界说明**：本仓库可运行代码为纯标准库 Python 核心（`platform_core/`，验证 SSO JWT/RBAC、Outbox 幂等同步及 `知远` 离线 APOD API 契约）；下列 Spring Cloud、GeoScene、React、Flutter 章节为架构蓝图与部署核对清单。

---

## 1. Spring Cloud 微服务全景蓝图（燃气工作流 / 在线教育对照）

```mermaid
flowchart LR
    Client["Web (React/Vue2) / App (Flutter)"] --> GW["API Gateway (JWT + RBAC + 限流)"]
    GW --> Nacos["注册与配置中心 (Nacos / Eureka)"]
    GW --> AuthSvc["auth-sso-service"]
    GW --> OrderSvc["order-workflow-service"]
    GW --> CourseSvc["course / gis-service"]
    GW --> PaySvc["payment-service (Alipay/WeChat 回调幂等)"]
    OrderSvc --> PXC["MySQL PXC / MSSQL"]
    OrderSvc --> Outbox["Outbox 事件表 -> RocketMQ"]
    Outbox --> MsgSvc["notification-service (Netty-SocketIO 推送)"]
    CourseSvc --> Redis["Redis Sentinel (热点缓存/黑名单/分布式锁)"]
    CourseSvc --> Mongo["MongoDB (海量评论/非结构化元数据)"]
```

### 模块职责与高并发要点

| 模块 | 核心组件 | 工程落地要点（与 `platform_core` 契约呼应） |
| :--- | :--- | :--- |
| 注册/配置中心 | Nacos（燃气）/ Eureka（教育） | 环境隔离 `namespace`/`group`，敏感凭据外置 Secret/KMS |
| 认证鉴权网关 | Spring Cloud Gateway / `gateway_mock` | 统一校验 HS256/RS256 Bearer JWT、刷新轮换与 RBAC 矩阵，透传 `X-Tenant-Id` 与 `X-Request-Id` |
| 订单与工作流 | Spring Boot + State Machine | `PENDING -> PROCESSING -> COMPLETED / CANCELLED / FAILED` + 乐观锁 `version` + Outbox 原子落库 |
| 削峰填谷异步解耦 | RocketMQ | 订单创建、支付回调、短信/站内信全部走 MQ 异步消费；消费端严格基于 `idempotency_key` 幂等去重 |
| 缓存与热点防护 | Redis | 缓存课程/GIS 字典；使用随机过期抖动防雪崩、布隆/空值防穿透、JWT `jti` 黑名单 `SETEX` 毫秒级吊销 |
| 海量评论与商品快照 | MongoDB | 评论分页走游标索引（`_id` / `createdAt`），商品 SKU 快照与业务代码同 Dockerfile 化交付 |
| 实时消息推送 | Netty-SocketIO | 鉴权握手携带 JWT，集群模式通过 Redis Pub/Sub 广播跨实例消息 |
| 支付回调（支付宝/微信） | payment-service | 严格验签 → `idempotency_key = (channel, trade_no)` 入库防重放 → 写 Outbox → 更新订单状态 |

---

## 2. 燃气管理工作流与市政 GIS（GeoScene Server 麒麟封网离线核对清单）

### 2.1 技术栈分工
- 前端：Vue2 + ArcGIS API for JavaScript + ECharts（多维管网/告警图层渲染与高亮交互）。
- 后端：Spring Boot / Spring Cloud (Nacos) 提供地理空间数据清洗、导入校验与工单审批 CRUD。
- GIS 服务器：GeoScene Server 私有化部署于银河麒麟 V10（Kylin V10）封网机房。

### 2.2 麒麟操作系统离线封网部署核对清单（Checklist）

- [ ] **系统与架构核对**：确认 CPU 架构（x86_64 vs aarch64/飞腾/鲲鹏），拉取与内核版本匹配的离线安装包与依赖 RPM（`libX11`, `fontconfig`, `mesa-libGL` 等）。
- [ ] **主机基线参数**：调整 `/etc/security/limits.conf`（`nofile 65535`、`nproc 25059`）、关闭 swap 或按需调低 `swappiness`、配置内网 NTP 时钟同步。
- [ ] **本地 Yum/Apt 源**：挂载 ISO 或配置内网仓库解决依赖缺失，严禁尝试外网拉包。
- [ ] **防火墙与端口最小化**：仅对内网业务网段放行 GIS 端口（6080/6443）、网关（443）、数据库连接（ProxySQL 6033）；禁止裸露管理端口至公网。
- [ ] **字体与底图离线化**：预装中文字体防止地图标注乱码方框；将矢量切片 / 栅格底图包完整拷贝至本地数据盘并校验 SHA-256。
- [ ] **数据清洗管道**：导入 SHP / GeoJSON 前统一投影坐标系（如 CGCS2000 / WGS84）、修复自相交几何拓扑并记录异常行审计日志。
- [ ] **License 与定时备份**：核对 GeoScene 离线授权到期时间，配置站点配置与切片目录定期离线快照。
- [ ] **浏览器兼容性验证**：在内网受控终端验证 WebGL / Canvas 图层渲染帧率与 ECharts 联动高亮。

---

## 3. 多端前端蓝图（React/Zustand/Vite + Flutter Clean Architecture `go-router`）

### 3.1 Web 端（现代购物平台 / 知远 Web 端）

```text
web/
├── src/
│   ├── api/            # 统一 HTTP 客户端：注入 Authorization Bearer JWT，401 自动触发 /auth/refresh 队列重试
│   ├── stores/         # Zustand 轻量化状态管理（authStore / cartStore / apodStore）
│   ├── features/
│   │   ├── auth/       # 登录、登出、角色按钮级 RBAC 守卫
│   │   ├── orders/     # 幂等下单（每次表单生成 UUID Idempotency-Key）+ 状态流转视图
│   │   └── zhiyuan/    # 天文 APOD 列表/详情渲染（对接 /api/nasa/apod）
│   ├── routes/         # 路由懒加载与未授权重定向
│   └── main.tsx        # Vite 构建入口
└── Dockerfile          # 多阶段构建: Node 20 build -> Nginx Alpine/Kylin 静态托管 + /api 反代
```

### 3.2 Flutter 移动端（知远 Android 端：Clean Architecture + `go-router`）

```text
mobile_flutter/lib/
├── core/
│   ├── network/        # Dio 拦截器：自动注入 JWT、401 刷新锁（并发只刷新一次）、X-Request-Id 追踪
│   ├── router/         # go-router 声明式路由 + redirect 登录态/角色守卫（/login, /apod, /apod/:date, /orders）
│   └── error/          # 统一 Failure/Exception 映射（Unauthorized / Forbidden / Offline）
├── features/
│   └── apod/
│       ├── data/       # ApodRemoteDataSource (/api/nasa/apod) + ApodModel + ApodRepositoryImpl (含本地缓存降级)
│       ├── domain/     # ApodEntity + ApodRepository 接口 + GetApodList / GetApodDetail UseCase
│       └── presentation/ # StateNotifier/Bloc + 页面（列表下拉刷新、大图缩放、离线占位态）
└── main.dart
```

### 3.3 `知远` 跨端共享 API 契约（已在 `platform_core/gateway_mock.py` 实现离线 Mock）

- **端点**：`GET /api/nasa/apod`（可选 `?date=YYYY-MM-DD` 或 `?count=1..5`）
- **鉴权**：`Authorization: Bearer <access_token>`（需具备 `nasa:read` 权限，如 `external_client` / `viewer` / `dept_operator`）
- **响应 JSON（单条示例）**：

```json
{
  "date": "2026-12-18",
  "title": "Carina Nebula Cosmic Cliffs (Offline Mock)",
  "explanation": "Synthetic offline APOD record matching the 知远 multi-platform client contract...",
  "media_type": "image",
  "url": "https://offline.local/assets/apod/carina-nebula.jpg",
  "hdurl": "https://offline.local/assets/apod/carina-nebula-hd.jpg",
  "copyright": "Offline Fixture / Demo",
  "service_version": "v1",
  "_meta": {
    "source": "offline_mock",
    "client_contract": "zhiyuan-apod-v1"
  }
}
```

### 3.4 PlantUML 系统交互概览（`知远` + SSO 网关）

```plantuml
@startuml
actor "Web/Flutter User" as User
participant "React / Flutter Client" as App
participant "API Gateway (JWT + RBAC)" as GW
participant "SSO Auth Service" as SSO
participant "APOD Mock / NASA Proxy" as APOD

User -> App : 输入账号密码
App -> GW : POST /auth/login
GW -> SSO : PBKDF2 校验 + 签发 HS256 JWT 对
SSO --> GW : access_token + refresh_token
GW --> App : 200 TokenPair

App -> GW : GET /api/nasa/apod (Bearer access_token)
GW -> GW : 验签 + 查过期 + 查黑名单 + 查 nasa:read
GW -> APOD : 读取缓存或离线 Fixture
APOD --> GW : APOD JSON (zhiyuan-apod-v1)
GW --> App : 200 OK
@enduml
```
