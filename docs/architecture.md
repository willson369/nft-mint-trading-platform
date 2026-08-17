# 数字藏品高并发发售 — 架构方案

## 1. 市场调研结论

发售窗口存在瞬时洪峰：用户集中抢购导致 QPS 陡升，同步链路易雪崩。数字资产具有唯一性，库存超卖不可接受，数据一致性优先级高于吞吐。

## 2. 核心业务需求

| 能力 | 说明 |
|------|------|
| 铸造与确权 | 发售成功后分配唯一 Token，离线账本先落、链上确认异步补齐 |
| 二级市场流转 | 所有权转移需校验当前 Owner，防双花 |
| 防超卖 | 库存扣减与购买资格校验必须原子完成 |
| 绝对一致性 | 以 Redis Lua 原子操作为热点真相源，MQ 异步持久化 + 对账补偿 |

## 3. 技术选型

| 层级 | 选型 | 职责 |
|------|------|------|
| 缓存 | Redis Cluster | 库存、限购、幂等键 |
| 原子脚本 | Redis + Lua | 扣减 + 资格校验单次往返 |
| 消息 | Apache RocketMQ（本地抽象见 `internal/mq`） | 削峰解耦，下单热路径只投递 |
| 网关 | Sentinel 语义限流熔断 + 布隆过滤器 | 恶意刷单拦截、过载保护 |
| 运行时 | 云原生弹性（HPA / 分区 Topic） | 大促扩容 |

本仓库用 Go 实现可运行的核心链路与压测；生产可替换 `mq.Broker` 为 RocketMQ Producer/Consumer，网关前置接入 Sentinel。

## 4. 核心链路设计

```
Client → Gate(Bloom + QPS) → Redis Lua Deduct → RocketMQ Publish → 20ms 内返回
                                      ↓
                              Consumer → DB/Mint Registry →（待确认）链上合约
```

### 4.1 Redis + Lua 防超卖

脚本：`lua/deduct_inventory.lua`

- 幂等：`nft:order:{requestId}` 已存在则返回 `DUPLICATE`
- 限购：`HGET nft:buyers:{collection}` 校验 `maxPerUser`
- 库存：`DECRBY` 仅在库存充足时执行
- 成功返回 `{1, remaining}`，从根本上杜绝超卖

### 4.2 MQ 削峰

热路径成功扣库存后立即投递 `nft-mint-order`，同步响应目标 **≤20ms**（不含跨机房网络）。消费者异步确权/落库；积压时只增加消费并行度，不影响抢购接口可用性。

### 4.3 网关防护

- 布隆过滤器拦截已知恶意指纹（目标拦截 ≥95% 刷单流量）
- QPS 滑动窗口限流（Sentinel 本地等价实现，可对接 Sentinel Dashboard）

## 5. 测试要求（已落地）

```bash
go test ./internal/inventory/ -count=1 -v
go test ./test/stress/ -count=1 -v -timeout 60s
```

- Lua 并发单元测试：500 并发抢 100 库存，断言成功数 == 库存、无超卖
- MQ 积压压测：4000 突发 / 2000 库存 / 4 消费者慢处理，断言积压排空且铸造数 == 库存

## 6. 需人工确认项

见 [open-questions.md](./open-questions.md)。
