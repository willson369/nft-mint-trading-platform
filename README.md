# nft-mint-trading-platform

数字藏品铸造 / 二级流转：**Redis+Lua 防超卖**、**MQ 削峰**、**理想风控/链上契约已固化**。

## Quick start

```bash
export GOTOOLCHAIN=local
go test ./... -count=1
# 或
./scripts/run-tests.sh

REDIS_ADDR=127.0.0.1:6379 go run ./cmd/server
```

## Ideal defaults

见 `internal/policy/defaults.go` 与 `docs/decisions.md`：

- 链：`safeMint` + Transfer 回执，失败 3 次后回补库存
- 风控：布隆 N=2e6/FP=0.1%，实例 8000 QPS，用户/IP/设备 5/50/10
- 前置：强制钱包 + KYC
- 二级：中心化撮合 + 5 分钟/500 笔批量上链

## Layout

| Path | Role |
|------|------|
| `lua/*.lua` | 扣减 / 回补原子脚本 |
| `internal/policy` | 理想默认决策 |
| `internal/chain` | 链上 mint 接口与 Simulator |
| `internal/identity` | 钱包 / KYC |
| `internal/gateway` | 布隆 + 多维限流 + 熔断 |
| `internal/inventory` | Redis Lua |
| `internal/order` | 热路径编排 |
| `internal/mint` | 离线账本 + 待上链队列 |
| `internal/reconcile` | 对账冻结 |
| `docs/decisions.md` | 已拍板契约 |
