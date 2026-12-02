# feedsystem

Go 实现的 TikTok 式短视频后端：Feed 流、点赞 / 评论 / 关注、实时通知、热度热榜、分片上传。

本项目以**单实例部署**为目标：

```text
一个 API 进程 + 一个 Worker 进程 + MySQL / Redis / RabbitMQ / MinIO
```

在这个形态下全部功能完整可用，适合演示、答辩与自用。

---

## 目录

- [功能一览](#功能一览)
- [技术栈](#技术栈)
- [架构](#架构)
- [核心设计](#核心设计)
- [快速开始](#快速开始)
- [配置说明](#配置说明)
- [API 一览](#api-一览)
- [项目结构](#项目结构)
- [测试与验证](#测试与验证)
- [性能基准](#性能基准)
- [部署形态与已知限制](#部署形态与已知限制)
- [后续规划](#后续规划)
- [设计文档](#设计文档)

---

## 功能一览

| 模块 | 功能 | 状态 |
|---|---|---|
| **账号** | 注册、登录、Refresh Token、登出、改密、按 ID / 用户名查询、主页统计（视频数 / 粉丝 / 关注） | ✅ |
| **视频** | 5MB 分片上传、断点续传、封面上传、发布、删除、详情、作者作品、话题标签 | ✅ |
| **Feed** | 全局流、话题流、热榜、关注流、按作者、游标分页、点赞状态与计数 | ✅ |
| **评价** | 点赞 / 点踩 / 取消、查询单条、我赞过的视频 | ✅ |
| **评论** | 发布、删除、列表（游标分页）、@提及通知、评论计数 | ✅ |
| **社交** | 关注、取关、粉丝列表、关注列表、是否关注、粉丝 / 关注计数 | ✅ |
| **通知** | SSE 实时推送、通知列表、未读计数、标记已读、点赞 / 评论 / 关注 / @ 通知 | ✅ |
| **热度** | 分钟桶累加、60 分钟聚合、快照 + `as_of` 稳定分页 | ✅ |
| **限流** | 固定窗口 + Lua 原子计数，覆盖登录 / 注册 / 评分 / 评论 / 关注 | ✅ |
| **一致性** | Rating Redis State + Stream、Outbox、Repair、Finalize、State TTL | ✅ |

---

## 技术栈

| 层 | 技术 |
|---|---|
| 语言 / Web | Go 1.26+ / Gin |
| 数据库 | MySQL 8.0（GORM） |
| 缓存 | Redis 7（go-redis v9） |
| 消息队列 | RabbitMQ 4（AMQP 1.0） |
| 对象存储 | MinIO（S3 兼容，分片上传） |
| 鉴权 | JWT + Redis 会话校验、bcrypt |
| 前端 | Vue 3 + TypeScript + Vite（Pinia / Vue Router / SSE） |
| 依赖编排 | Docker Compose |

---

## 架构

### 进程划分

```text
浏览器 / App
    │
    ▼
API 进程（Gin :8080）
    ├─ HTTP Handler → Service → Repository → MySQL / Redis / MinIO
    ├─ SSE Hub（进程内连接表）
    ├─ notification.events 消费者（点赞 / 评论 / 关注通知）
    └─ pprof :6060（非 prod 环境）

Worker 进程（独立部署）
    ├─ rating stream 消费者（Redis Stream 消费组）
    ├─ rating outbox poller（rating.changed → 下游）
    ├─ timeline outbox poller（视频发布 → 时间线）
    ├─ video.timeline.update.queue 消费者
    ├─ comment.events 消费者
    └─ popularity.events 消费者
```

### 依赖

```text
MySQL      3306  业务数据
Redis      6379  State / Stream / 缓存 / 限流 / 热度
RabbitMQ   5672  事件（15672 管理台）
MinIO      9000  对象存储（9001 控制台）
```

### 主要数据流

#### 1. 视频发布（事务性 Outbox）

```text
POST /api/v1/uploads/videos/publish
  → 事务：写 videos + outbox_msgs
  → Worker OutboxPoller 轮询 outbox_msgs
  → 投递 video.timeline.update.queue
  → 时间线消费者写入 ZSET（全局 / 标签）
```

#### 2. Rating 写入（Redis State + Stream）

```text
POST /api/v1/videos/:id/rating
  → RatingCommandStore.Apply（Lua，原子）
      比较当前状态，必要时推进 version
      ZADD persist-pending
      XADD rating:{r0}:commands
  → Worker 消费 Stream
      写 video_ratings + videos 计数
      同事务写 rating_outbox
      Finalize：XACK / XDEL / persisted_version / TTL
  → Rating OutboxPoller
      发布 rating.changed
      → notification.events、popularity.events
```

#### 3. Rating 读取（State 优先 + miss 回填）

```text
GET /api/v1/videos/:id/rating
  → GetState 命中 → 返回
  → 未命中 → 读 MySQL seed（status + version）
           → SeedStateIfAbsent（Lua，仅当不存在时写入）
           → 返回当前状态
```

#### 4. 评论

```text
POST /api/v1/videos/:id/comments
  → 发布 comment.events
  → Worker 消费
      插入 comments
      videos.comment_count + 1
      删除 video:stats:{id}
  （MQ 不可用时降级直接写 DB）
```

#### 5. 通知

```text
rating.changed / comment / social
  → notification.events
  → API 进程消费
      幂等创建通知（source_event_id + recipient_id 唯一索引）
      未读计数 + 1
      SSE 推送（本进程内有连接时）
```

#### 6. 热度

```text
rating.changed / popularity 事件
  → popularity.events
  → Worker 按事件 occurred_at 选择分钟桶
      ZINCRBY hot:video:1m:<YYYYMMDDHHmm>
      TTL 2h
GET /api/v1/feed/popular
  → 聚合最近 60 个分钟桶 或读取 as_of 快照
```

---

## 核心设计

### Rating 一致性

- **唯一写入入口**：所有评分写入先进入 Redis State + Stream，不直接写 DB。
- **原子状态机**：`Apply` 用 Lua 完成“比较状态 → 推进版本 → 记录 pending → 写 Stream”。
- **版本单调**：`version` 只增不减；重复或更旧的命令会被持久化层忽略。
- **持久化**：Worker 落库与 `rating_outbox` 同事务写入，保证事件不丢。
- **Finalize**：落库后更新 `persisted_version`、移除 pending、删除 Stream Entry；无 pending 且追平时设置 TTL。
- **Repair**：超过 SLA 仍未确认的 pending 会被重新投递。
- **State TTL**：有 pending 时 `PERSIST`；完全落库且无 pending 时 `PEXPIRE 720h`。
- **读 miss 回填**：`SeedStateIfAbsent` 仅当 State 不存在时写入，带 DB `version`，不产生命令、不写 pending。

### 缓存分层

```text
video:entity:{id}   静态信息（标题 / 作者 / 封面 / tag）
                    L1 本地 5s + L2 Redis 1h
video:stats:{id}    可变计数（liked / disliked / comment）
                    Redis 1s + 0~200ms 抖动 + singleflight
```

- 写后主动失效：评分持久化后 `DEL video:stats`；评论增删后 `DEL video:stats`。
- Reader 统一经 DTO 投影，返回的计数恒为 0；计数统一由 `video:stats` 覆盖。
- stats 不可用时计数为 0，不回落旧值。
- 旧缓存 JSON 中的多余字段会被忽略，可平滑升级。

### 热度热榜

- 分钟桶由**事件发生时间**决定，而不是消费时间，延迟事件不会污染当前桶。
- 桶 TTL 2 小时，60 分钟外自然过期。
- 支持 `as_of` 查询历史快照与 `offset` 稳定分页。

### 通知幂等

- 唯一索引：`(source_event_id, recipient_id)`。
- 只有 `none/dislike → like` 才产生点赞通知；取消不通知，也不撤回。
- 重复事件不会重复落库、不会重复加未读。

### Outbox

| 表 | 用途 | 清理 |
|---|---|---|
| `outbox_msgs` | 视频发布 → 时间线 | done 记录保留 7 天 |
| `rating_outbox` | 评分变更 → 通知 / 热度 | done 记录保留 7 天 |

两者都支持 Claim、失败退避、超时回收与定期清理。

### 限流

固定窗口 + Lua 原子 `INCR + EXPIRE`：

| 接口 | 限额 |
|---|---|
| 登录 | 10 次 / 分钟 / IP |
| 注册 | 10 次 / 30 分钟 / IP |
| 评分 | 30 次 / 分钟 / 账号 |
| 评论 | 10 次 / 30 分钟 / 账号 |
| 关注 | 20 次 / 分钟 / 账号 |

### 分片上传

- 固定分片大小，Redis 保存上传会话。
- 支持断点续传、状态查询、中止与过期清理。
- 完成后合并对象并写入 MinIO。

---

## 快速开始

### 环境要求

```text
Go 1.26+
Docker / Docker Compose
make（可选）
```

### ① 启动依赖服务

```bash
docker compose up -d mysql redis rabbitmq minio
docker compose ps
```

确认 `mysql / redis / rabbitmq / minio` 均为 healthy。

> compose 固定了 MySQL / RabbitMQ 的小版本；Redis / MinIO 使用浮动 tag，
> 需要完全可复现时可自行固定 RELEASE 版本。修改 compose 后执行
> `docker compose up -d` 才会重建容器并生效。

### ② 配置

默认读取：`configs/config.yaml`

```bash
cp configs/config.yaml configs/config.prod.yaml   # 可选：生产配置
FEED_ENV=prod                                     # 可选：切换到 config.prod.yaml
```

> 配置路径是相对当前工作目录的 `./configs`，请在项目根目录启动进程。

默认账号：

```text
MySQL     root / 123456
Redis     123456
RabbitMQ  admin / password123
MinIO     minioadmin / minioadmin
```

### ③ 构建

```bash
make build          # API  → bin/feedsystem
make build-worker   # Worker → bin/feedsystem-worker
```

### ④ 启动

```bash
./bin/feedsystem         # API :8080
./bin/feedsystem-worker  # Worker
```

API 启动时会自动建表（AutoMigrate）并创建 MinIO bucket。

健康检查：

```bash
curl http://localhost:8080/healthz
# {"status":"ok"}
```

### ⑤ 前端（可选）

前端为独立仓库：

```text
git@github.com:Singdile/feedsystem_frontend.git
```

```bash
git clone git@github.com:Singdile/feedsystem_frontend.git
cd feedsystem_frontend
npm install
npm run dev     # :5173，代理 /api → :8080、/minio → :9000
```

### 常用命令

```bash
make build            # 编译 API
make build-worker     # 编译 Worker
make build-cleanup    # 编译时间线 ZSET 清理工具
make test             # 全量测试（-race）
make run              # go run API
```

### 端口

| 服务 | 端口 |
|---|---|
| API | 8080 |
| pprof（非 prod） | 6060（127.0.0.1） |
| MySQL | 3306 |
| Redis | 6379 |
| RabbitMQ | 5672 / 15672 |
| MinIO | 9000 / 9001 |
| 前端 dev | 5173 |

---

## 配置说明

```yaml
app:
  appname: feedsystem
  version: v1
  port: 8080

db:
  host: localhost
  port: 3306
  user: root
  password: 123456
  dbname: feedsystem
  max_open_conns: 40
  max_idle_conns: 20
  conn_max_lifetime: 30m
  conn_max_idle_time: 5m

redis:
  host: localhost
  port: 6379
  password: 123456
  db: 0

rabbitmq:
  host: localhost
  port: 5672
  username: admin
  password: password123

minio:
  endpoint: localhost:9000
  accesskey: minioadmin
  secretkey: minioadmin
  usessl: false
  bucket: feedsystem

jwt:
  secret: feedvideo

rating:
  command_shards: 1        # State / Stream 分片数
  consumer_group: rating-db-workers
  claim_idle: 60s          # 未确认消息的回收阈值
  persist_sla: 30s         # 持久化 SLA，超时进入 Repair
  repair_interval: 5s
  repair_batch_size: 100
  state_ttl: 720h          # 完全落库后的 State TTL
```

环境变量：

```text
FEED_ENV=dev   → configs/config.yaml（默认）
FEED_ENV=prod  → configs/config.prod.yaml
```

---

## API 一览

> 除标注“公开”外，均需要 `Authorization: Bearer <access_token>`。

### 认证与账号

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/api/v1/users` | 注册（公开） |
| POST | `/api/v1/auth/login` | 登录（公开） |
| POST | `/api/v1/auth/refresh` | 刷新 token（公开） |
| POST | `/api/v1/auth/logout` | 登出 |
| PUT | `/api/v1/users/password` | 修改密码 |
| GET | `/api/v1/users/:id` | 按 ID 查询 |
| GET | `/api/v1/users?username=` | 按用户名查询 |
| GET | `/api/v1/users/:id/profile` | 主页统计（公开） |

### 视频与上传

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/api/v1/uploads/videos/init` | 初始化分片上传 |
| GET | `/api/v1/uploads/videos/:uploadID/status` | 上传状态 |
| POST | `/api/v1/uploads/videos/:uploadID/complete` | 合并分片 |
| POST | `/api/v1/uploads/videos/:uploadID/abort` | 中止 |
| POST | `/api/v1/uploads/covers` | 上传封面 |
| POST | `/api/v1/uploads/videos/publish` | 发布视频 |
| GET | `/api/v1/videos/:id` | 视频详情（公开） |
| DELETE | `/api/v1/videos/:id` | 删除视频 |

### Feed

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/v1/feed` | 全局流 |
| GET | `/api/v1/feed/tag` | 话题流 |
| GET | `/api/v1/feed/popular` | 热榜（支持 `as_of` / `offset`） |
| GET | `/api/v1/feed/following` | 关注流 |
| GET | `/api/v1/videos?author_id=` | 作者作品 |

### 评价

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/api/v1/videos/:id/rating` | 点赞 / 点踩 / 取消 |
| GET | `/api/v1/videos/:id/rating` | 查询我的评价 |
| GET | `/api/v1/videos/:id/video` | 查询视频评价信息 |
| GET | `/api/v1/videos/me/liked-videos` | 我赞过的视频 |

### 评论

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/api/v1/videos/:id/comments` | 发布评论 |
| GET | `/api/v1/videos/:id/comments` | 评论列表（公开） |
| DELETE | `/api/v1/comments/:comment_id` | 删除评论 |

### 社交

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/api/v1/social/follow` | 关注 |
| POST | `/api/v1/social/unfollow` | 取关 |
| GET | `/api/v1/social/followers` | 粉丝列表 |
| GET | `/api/v1/social/following` | 关注列表 |
| POST | `/api/v1/social/is-followed` | 是否关注 |
| GET | `/api/v1/social/counts` | 粉丝 / 关注计数 |

### 通知

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/v1/notifications/stream` | SSE 长连接（`?token=`） |
| GET | `/api/v1/notifications/list` | 通知列表 |
| POST | `/api/v1/notifications/mark-read` | 标记已读 |
| GET | `/api/v1/notifications/unread-count` | 未读数 |

### 健康检查

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/healthz` | 存活检查（公开） |

---

## 项目结构

```text
cmd/
  main.go                 # API 入口：HTTP + SSE + 通知消费者
  worker/                 # Worker 入口：rating stream、outbox、MQ 消费者
  cleanup-timeline/       # 工具：清理时间线 ZSET 脏数据

internal/
  config/                 # 配置加载（viper）
  data/                   # MySQL / Redis / RabbitMQ / MinIO 客户端
  messaging/              # 事件信封、队列名、RabbitMQ 拓扑
  middleware/
    auth/                 # JWT + 会话校验
    ratelimit/            # 固定窗口限流
  http/
    route.go              # 路由装配
    handler/              # user / video / feed / social
    response/             # 统一响应
  model/                  # account / feed / outbox / video
  repository/             # 数据访问（含 outbox 泛型仓储）
  service/                # 业务逻辑
  worker/                 # 异步消费者、SSE Hub、Outbox Poller
  pkg/                    # jwt / password / errors

configs/
  config.yaml             # 默认配置
docs/                     # 设计文档（本地，未纳入 git）
bin/                      # 构建产物
```

---

## 测试与验证

### 全量测试

```bash
make test
# 等价于 go test -v -race ./...
```

### 集成测试

- `internal/repository/video` 下的集成测试使用真实 MySQL（`localhost:3306`，root/123456）。
- MySQL 不可达时会自动 `Skip`，不会让测试失败。
- Redis 相关测试使用 `miniredis`，无需本机 Redis。

### 已通过端到端验证的场景

```text
Rating 写入链路
  API → Redis State/Stream → Worker → MySQL + Outbox
  → rating.changed → Notification / Popularity

Rating 读取链路
  State 命中
  State 缺失 → DB seed → 回填（带 version）
  第二次读不再查 DB

State 生命周期
  pending 无 TTL / 落库后 720h / Finalize / Repair

统计
  video:stats 承载三个计数
  entity 只保留静态信息
  评论变更只失效 stats
  点赞后计数与 DB 一致

热度
  延迟事件按 occurred_at 落入对应分钟桶，不污染当前桶

通知与评论
  评论创建 / 删除后计数更新
  通知幂等
```

---

## 性能基准

> 目标：验证 Rating 一致性重构、缓存拆分、State 回填对性能的影响。
>
> 结论：**热路径没有可测量的回归；冷路径 DB 查询下降 83% ~ 99.9%。**

### 测试方法

| 项 | 说明 |
|---|---|
| 机器 | 12 核 / 16GB，本地 Docker（MySQL / Redis / RabbitMQ / MinIO） |
| 数据 | 600 条视频 + 全局时间线 ZSET |
| 工具 | `rakyll/hey` |
| 对比版本 | 基线 `c662fc9`（P3 改动之前） vs 当前 `HEAD` |
| 运行方式 | `git worktree` 单独构建基线，独立端口运行；两版不同时提供服务 |
| 轮次 | 每个场景 3 轮，取中位数 |
| DB 查询统计 | MySQL general log（`liked_count` / `video_ratings`） |
| 每轮开始 | 每个版本重启进程；热路径预热 5 次，冷路径每轮清理对应缓存 |

### 热路径（缓存全热，`limit=20`）

| 并发 | 当前 HEAD | 基线 c662fc9 |
|---|---|---|
| 50 | 5889 QPS / 8.5 ms | 5900 QPS / 8.5 ms |
| 100 | 6448 QPS / 15.5 ms | 6281 QPS / 15.9 ms |

单请求 CPU（20s 压测 + pprof 并行采样，两版紧邻运行）：

| 版本 | QPS | 单请求 CPU |
|---|---|---|
| 当前 HEAD | 7100 | 0.661 ms |
| 基线 c662fc9 | 6937 | 0.675 ms |

```text
50 / 100 并发下两版基本重合，差异在运行波动范围内
单请求 CPU 约 -2%
```

### 冷路径 1：stats 缓存失效

每轮清空 `video:stats:*`，利用 1s TTL 制造周期性失效，10s × 50 并发：

| 版本 | QPS | 平均延迟 | stats DB 查询 |
|---|---|---|---|
| 基线 c662fc9 | 5513 | 9.1 ms | **1693** |
| 当前 HEAD | **6433** | **7.8 ms** | **283** |

```text
DB 查询：-83%
QPS：    +17%（中位数，受环境波动影响）
延迟：   -1.3 ms
```

原因：singleflight 合并同一批 miss，TTL 抖动把过期时间打散。

### 冷路径 2：Rating State 缺失

每轮删除该用户全部 State，10s × 50 并发：

| 版本 | QPS | 平均延迟 | `video_ratings` 查询 |
|---|---|---|---|
| 基线 c662fc9 | 3657 | 13.7 ms | **73,202** |
| 当前 HEAD | **6237** | **8.0 ms** | **100** |

```text
DB 查询：-99.86%（约 1/732）
QPS：    +71%（中位数）
延迟：   -5.7 ms
```

原因：首次 miss 用 MySQL seed 回填 State，后续请求全部命中 Redis。

### 如何解读

```text
本次重构的目标不是提升热路径吞吐，而是：

1. 把可变计数从实体缓存拆出，避免点赞/评论打穿静态缓存
2. 在缓存失效和 State 缺失时控制 DB 回源
3. 保证 Rating 的最终一致性

因此结果符合预期：
- 热路径：吞吐与单请求 CPU 基本不变
- 冷路径：DB 压力下降 1~3 个数量级
```

### 复现方式

```bash
# 热路径
hey -z 20s -c 50 -H "Authorization: Bearer $TOKEN" \
  "http://localhost:8080/api/v1/feed?limit=20"

# 冷路径 1：清空 stats 后压测
redis-cli --scan --pattern 'video:stats:*' | xargs redis-cli DEL

# 冷路径 2：清空 rating state 后压测
redis-cli --scan --pattern 'rating:*:state:<account>:*' | xargs redis-cli DEL
```

### 测试限制

```text
1. 单机本地压测，数据规模 600 条，结果用于版本间对比，不代表生产容量
2. 桌面环境存在其他负载，QPS / 延迟有 ±10% 波动
   DB 查询次数是更稳定的指标
3. 低并发场景波动较大，未观察到一致的方向性差异
4. 基线为 c662fc9，不是更早的历史版本
```

---

## 部署形态与已知限制

### 单实例（当前目标）

```text
✅ 完整可用
```

一个 API 进程即可承载全部 HTTP 与 SSE，Worker 负责异步落库与事件投递。

### 多实例扩展

```text
SSE 与通知消费目前绑定在 API 进程内：
  - SSE 连接表是进程内内存
  - notification.events 由 API 竞争消费

因此多个 API 实例时，通知可能被“没有该用户连接”的实例消费，
导致实时推送丢失（DB 通知仍然正确，/list 与未读数不受影响）。

水平扩展前需要先做“通知生成与推送分离”，
例如：Worker 统一生成 + Redis Pub/Sub 广播 + API 各实例订阅。
```

### 暂未实现

| 项 | 说明 |
|---|---|
| Analytics 消费者 | 目前只做 Notification 与 Popularity |
| DLQ | `rating.changed` 永久失败后直接确认，消息会丢 |
| failed outbox 重放 | 需要人工 SQL 处理 |
| 指标 / 告警 | 消费者积压、outbox 失败、pending、State 数量不可观测 |
| 背压 | Stream 积压时接口不会降级 |
| 对账任务 | Redis 与 MySQL 的最终一致性没有定期校验 |
| 故障注入测试 | 断 Redis / 断 MQ / Worker 崩溃等场景未覆盖 |
| 私信 | 未实现 |
| 按点赞数排行 | 未实现（热榜基于热度值，不是点赞数） |
| 改名 / 头像 / bio | 未实现 |

### 运行注意事项

```text
1. Redis 已在 compose 中限制 `maxmemory=1gb` + `noeviction`
   State 回填会让 key 数量增长，当前上限适合演示 / 自用
   数据量变大时需要调大上限并配套监控（写满后写操作会失败）

2. 日志没有内置轮转
   长时间运行需要外部 logrotate

3. SSE 鉴权
   token 通过 query 传递；且 SSE 中间件不校验服务端会话撤销

4. 单实例默认行为
   同一用户在同一进程内新开连接会接管旧连接

5. GET /api/v1/videos/:id/video 的点赞 / 点踩计数仍直接读 DB
   与详情接口使用的 video:stats 不是同一条读路径
```

---

## 后续规划

```text
P0（水平扩展前）
  1. 通知生成与推送分离（Worker 生成 + Redis Pub/Sub）
  2. SSE 鉴权补齐（会话撤销校验）
  3. Redis 容量与淘汰策略
  4. 日志轮转

P1（可靠性）
  5. rating.changed DLQ
  6. failed outbox 重放工具
  7. 核心指标与告警
  8. 背压与限流兜底
  9. 对账任务

P2（功能）
  10. Analytics 消费者
  11. 私信 / 点赞榜 / 账号资料补全
```

---

## 设计文档

`docs/` 目录未纳入 git，包含本地设计资料，主要包括：

```text
architecture.md                     整体架构
rating-consistency-refactor.md      Rating 一致性重构
popularity-hotlist.md               热度热榜设计
following-feed-design.md            关注流设计
ratelimit.md                        限流设计
worker-sse-refactor.md              Worker 与 SSE 相关设计
feed-refactor.md                    Feed 重构
性能优化分析.md / 性能优化总结.md   性能相关
上线前最小补齐规划.md               上线前待补项
```

> 注意：部分文档可能落后于当前实现，以代码与本文档为准。
