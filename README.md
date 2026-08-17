# nft-mint-trading-platform

数字藏品铸造 / 二级流转平台核心能力：**高并发抢购防超卖**（Redis + Lua 原子扣减）+ **RocketMQ 语义削峰** + **网关布隆过滤 / 限流**。

## Quick start

```bash
# 单元 + 压测（使用 miniredis，无需外部依赖）
go test ./internal/inventory/ -count=1 -v
go test ./test/stress/ -count=1 -v -timeout 60s

# 对接真实 Redis 时启动 API
REDIS_ADDR=127.0.0.1:6379 go run ./cmd/server
```

## Layout

| Path | Role |
|------|------|
| `lua/deduct_inventory.lua` | 库存扣减 + 资格校验原子脚本 |
| `internal/inventory` | Redis Lua 封装与并发单测 |
| `internal/mq` | RocketMQ 本地抽象（可替换为正式 SDK） |
| `internal/gateway` | Sentinel 语义限流 + 布隆拦截 |
| `internal/order` | 热路径：Gate → Deduct → MQ |
| `internal/mint` | 离线确权账本 / 二级转移 |
| `test/stress` | MQ 积压压测 |
| `docs/architecture.md` | 调研 / 需求 / 方案 |
| `docs/open-questions.md` | 合约接口与合规阈值（待人工确认） |

## Design snapshot

热路径在 Lua 内完成扣库存与限购，成功后投递 MQ 异步落库/铸造，同步响应目标压缩到毫秒级；网关布隆过滤器拦截恶意刷单，限流保护后端。

不确定项（链上合约交互、合规拦截阈值）见 `docs/open-questions.md`，请人工确认。
