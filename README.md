# nft-mint-trading-platform

数字藏品铸造 / 二级流转平台。热路径：**Redis+Lua 防超卖** → **MQ 削峰** → 异步 `safeMint`；二级市场中心化撮合 + 批量上链。

## Quick start

```bash
export GOTOOLCHAIN=local
go test ./... -count=1
./scripts/run-tests.sh

REDIS_ADDR=127.0.0.1:6379 go run ./cmd/server
```

## HTTP API

| Method | Path | 说明 |
|--------|------|------|
| POST | `/admin/collections` | 创建发售并写入 Redis 库存 |
| POST | `/admin/identity` | 绑定钱包 + KYC |
| POST | `/v1/mint/place` | 抢购下单（Gate → Lua → MQ） |
| GET | `/v1/assets/{orderId\|tokenId}` | 查询确权资产 |
| GET | `/v1/users/{id}/assets` | 用户持仓 |
| POST | `/v1/market/list` | 挂牌 |
| POST | `/v1/market/buy` | 撮合成交（分布式锁防双花） |
| POST | `/admin/settle` | 立即批量上链 |
| POST | `/admin/reconcile` | 对账（不一致冻结） |
| POST | `/v1/risk/captcha-fail` | 验证码失败（×3 布隆拉黑） |

## Ideal defaults

见 `internal/policy/defaults.go` 与 `docs/decisions.md`。

## Layout

| Path | Role |
|------|------|
| `lua/` | 扣减 / 回补 / 分布式锁 |
| `internal/catalog` | 发售日历与供给 |
| `internal/order` | 一级市场热路径 |
| `internal/market` | 二级撮合 |
| `internal/settle` | 批量 `safeTransferFrom` |
| `internal/httpapi` | REST |
| `deploy/k8s` | HPA 弹性 |
| `docs/architecture.md` | 方案 |
