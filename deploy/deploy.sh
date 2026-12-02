#!/usr/bin/env bash
# 一键部署：生成 .env（首次）→ 构建镜像 → 启动全栈 → 打印状态
set -euo pipefail
cd "$(dirname "$0")"

if [ ! -f .env ]; then
  cp .env.example .env
  echo "已生成 deploy/.env，请把 DOMAIN / ACME_EMAIL 改成真实值后重新执行。"
  exit 1
fi

if grep -q "feeds.example.com" .env; then
  echo "请先在 deploy/.env 中把 DOMAIN 改成你的真实域名（当前仍是示例 feeds.example.com）。"
  exit 1
fi

DOMAIN_VAL="$(grep -E '^DOMAIN=' .env | cut -d= -f2-)"

echo "==> 构建并启动（首次较慢：需拉取镜像 + 编译 Go/前端）"
docker compose -f docker-compose.prod.yaml up -d --build

echo "==> 服务状态"
docker compose -f docker-compose.prod.yaml ps

echo ""
echo "完成。Caddy 正在为 ${DOMAIN_VAL} 申请 Let's Encrypt 证书（需 80/443 可达）。"
echo "访问：https://${DOMAIN_VAL}"
echo "查看证书日志：docker compose -f docker-compose.prod.yaml logs -f web"
