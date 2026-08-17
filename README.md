# 高并发实时互动平台 — 直播 / 电竞

面向海量在线场景的实时互动后端：弹幕与点赞推送、竞猜下注、战力/赔率排行榜、千万级签到与 UV 统计。

## 架构要点

| 能力 | 技术选型 |
|------|----------|
| 战力 / 赔率排行榜 | Redis **ZSet** |
| 千万级用户签到 | Redis **BitMap** |
| 独立访客 UV | Redis **HyperLogLog** |
| 弹幕 / 竞猜写缓冲 | **Kafka**（本地默认内存 MQ） |
| 实时推送 | **WebSocket** 房间广播 |
| 竞猜接口保护 | 网关 **QPS 限流** + **熔断降级**（静态赔率兜底） |

```
Client ──WS──► Hub ──broadcast──► Room subscribers
   │
   └──HTTP──► API ──► Redis (ZSet / BitMap / HLL)
                 └──► Kafka buffer ──► DB persist consumer
网关：竞猜路径 RateLimiter → CircuitBreaker → Handler
```

## 快速启动

```bash
# 依赖（本机 Redis 或 docker compose）
redis-server --daemonize yes   # 或: docker compose -f deploy/docker-compose.yml up -d redis

export USE_INMEMORY_MQ=true    # 无 Kafka 时
go run ./cmd/server
```

健康检查：`GET http://127.0.0.1:8080/healthz`

生产 Kafka：

```bash
docker compose -f deploy/docker-compose.yml up -d
USE_INMEMORY_MQ=false KAFKA_BROKERS=127.0.0.1:9092 go run ./cmd/server
```

## 主要 API

| Method | Path | 说明 |
|--------|------|------|
| GET | `/ws?roomId=` | WebSocket 长连接 |
| POST | `/api/v1/rooms/{id}/danmaku` | 弹幕（Kafka 缓冲 + WS 推送） |
| POST | `/api/v1/rooms/{id}/likes` | 点赞 |
| POST | `/api/v1/rooms/{id}/bets` | 竞猜（限流 / 熔断） |
| GET | `/api/v1/rooms/{id}/leaderboard/{power\|odds}` | 排行榜 |
| POST | `/api/v1/rooms/{id}/power` | 更新战力 |
| POST | `/api/v1/checkin` | 签到 BitMap |
| POST | `/api/v1/rooms/{id}/uv` | UV HyperLogLog |

## 自主测试（已覆盖）

```bash
go test ./...
```

- **WebSocket 断线重连**：`internal/ws/hub_test.go` — 断开后重连仍可收到推送
- **Redis 一致性**：`internal/redisx/consistency_test.go` — 逻辑副本切换分数一致；可选 `REDIS_RESTART_TEST=1` 做进程重启演练
- **网关限流熔断**：`internal/gateway/limiter_test.go`
- **MQ 缓冲落库路径**：`internal/service/live_test.go`

## 需人工确认（未自动定稿）

详见 [docs/HUMAN_CONFIRM.md](docs/HUMAN_CONFIRM.md)：

1. **高并发抽奖算法公平性**（随机源、可审计、防刷）
2. **消息队列防丢失机制**（acks / idempotent producer / 事务或 outbox）
