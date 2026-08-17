# 数字藏品高并发发售 — 架构方案

## 1. 市场调研结论

发售窗口存在瞬时洪峰：用户集中抢购导致 QPS 陡升，同步链路易雪崩。数字资产具有唯一性，库存超卖不可接受，数据一致性优先级高于吞吐。

## 2. 核心业务需求

| 能力 | 说明 |
|------|------|
| 铸造与确权 | 离线账本先落 → 链上 `safeMint` 异步确认 → `TxHash` 回写 |
| 二级市场流转 | 中心化撮合即时过户，周期批量上链结算 |
| 防超卖 | Redis Lua 原子扣减 + 限购 + 幂等 |
| 绝对一致性 | 热点真相源在 Redis；MQ 失败 / 链上耗尽均 Lua 回补；30s 对账冻结 |

## 3. 技术选型

| 层级 | 选型 | 职责 |
|------|------|------|
| 缓存 | Redis Cluster | 库存、限购、幂等键 |
| 原子脚本 | `deduct` / `compensate` Lua | 扣减与回补 |
| 消息 | RocketMQ（本地 `internal/mq`） | 削峰解耦 |
| 网关 | 多维限流 + 熔断 + 布隆 | 恶意刷单 / 过载保护 |
| 链 | `safeMint` + Transfer 回执 | 最终确权 |
| 身份 | 钱包绑定 + KYC | 下单前置 |

理想阈值与契约见 [decisions.md](./decisions.md)（`internal/policy.Ideal()`）。

## 4. 核心链路

```
Client → KYC/Wallet → Gate(Bloom+QPS+Breaker)
      → Redis Lua Deduct → MQ Publish → ≤20ms 返回
                ↓ 失败则 Compensate
         Consumer → Registry.ConfirmMint → chain.SafeMint(retry)
                ↓ 耗尽则 Compensate
              AttachTxHash
```

## 5. 测试

```bash
export GOTOOLCHAIN=local
go test ./... -count=1
```

覆盖：Lua 并发防超卖、Compensate 幂等、MQ 积压排空、布隆 ≥95%、链上重试/耗尽回补、理想全链路 settle。
