# 生产部署（单机 + 一键 Compose + Caddy 自动 HTTPS）

一条命令启动全部：基础设施（MySQL/Redis/RabbitMQ/MinIO）+ API + worker + 前端（Caddy）。

## 前置条件
1. 一台 Linux 服务器，安装 **Docker Engine + Compose 插件**（`docker compose version` 可用）。
2. **域名 A 记录**指向服务器公网 IP。
3. 放行 **80 / 443（TCP，建议同时放行 443/UDP）**。
4. 服务器可访问外网（拉取镜像、Go/npm 依赖、Let's Encrypt ACME）。

## 目录约定（两个仓库同级）
```
/opt/feedsystem/
├─ feedsystem/            # 后端仓库（本 deploy/ 的上级）
└─ feedsystem_frontend/   # 前端仓库
```

## 一键部署
```bash
cd /opt/feedsystem/feedsystem/deploy

# 首次：生成 .env 并修改域名/邮箱
cp .env.example .env
vi .env        # 改 DOMAIN=你的域名、ACME_EMAIL=你的邮箱

# 启动（首次会编译 Go 与前端，耗时数分钟）
docker compose -f docker-compose.prod.yaml up -d --build
# 或使用封装脚本（会校验 .env）
# ./deploy.sh
```

> 也可直接：`docker compose -f docker-compose.prod.yaml up -d`（镜像已构建后）。

## 全自动完成的部分
- **建表**：API 启动时 GORM `AutoMigrate` 自动创建全部表（空库即可）。
- **建桶**：API 启动时自动创建 MinIO bucket `feedsystem`。
- **MQ 拓扑**：启动时自动声明 exchange/queue/binding。
- **HTTPS 证书**：Caddy 自动申请/续期 Let's Encrypt（`web` 容器）。

## 访问
- 前端：`https://<DOMAIN>`
- 健康检查：`https://<DOMAIN>/api/../healthz` 不对，后端健康检查在容器内 `http://api:8080/healthz`；外部可 `curl https://<DOMAIN>/api/v1/feed?limit=1`

## 关键说明（排障）
- **MinIO 预签名**：Caddy `handle_path /minio/*` 转发到 `minio:9000` 且 `header_up Host minio:9000`，必须与 `config.prod.yaml` 的 `minio.endpoint` 一致，否则播放/上传会 403 `SignatureDoesNotMatch`。
- **SSE 通知流**：`/api/*` 反代已设 `flush_interval -1`，长连接不被缓冲。
- **worker 必须运行**：时间线/outbox/通知/热度/rating/评论消费都在 worker。
- **端口**：api(8080)/mysql/redis/rabbitmq/minio 仅容器网络内可达，公网只暴露 80/443。

## 常用命令
```bash
docker compose -f docker-compose.prod.yaml ps          # 状态
docker compose -f docker-compose.prod.yaml logs -f web # 证书/访问日志
docker compose -f docker-compose.prod.yaml logs -f api worker
docker compose -f docker-compose.prod.yaml up -d --build  # 更新后重建
docker compose -f docker-compose.prod.yaml down        # 停止（保留数据卷）
```

## 上线前务必修改
- `deploy/config.prod.yaml` 的 `jwt.secret`（改成长随机串）。
- `deploy/.env` 与 `deploy/config.prod.yaml` 中的数据库/Redis/MQ/MinIO 密码（两处需一致）。

## 数据持久化
数据卷：`mysql_data`、`redis_data`、`rabbitmq_data`、`minio_data`、`caddy_data`（证书）、`caddy_config`。`down` 不会删除卷；`down -v` 会清空数据。
