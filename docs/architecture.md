# 数字藏品高并发发售 — 架构方案

## 1. 市场调研结论

发售窗口存在瞬时洪峰：用户集中抢购导致 QPS 陡升，同步链路易雪崩。数字资产具有唯一性，库存超卖与二次流转双花均不可接受。

## 2. 核心业务需求

| 能力 | 实现 |
|------|------|
| 铸造与确权 | `POST /v1/mint/place` → Lua 扣库存 → MQ → `ConfirmMint` → `safeMint` → `TxHash` |
| 二级市场流转 | 挂牌/撮合即时过户（Redis 分布式锁）→ 周期批量 `safeTransferFrom` |
| 防超卖 | Redis Lua 原子扣减 + 限购 + 幂等；MQ_FULL / 链上耗尽 Lua 回补 |
| 绝对一致性 | `remaining + accepted == supply`；超卖或错账冻结 collection |

## 3. 技术选型

| 层级 | 选型 |
|------|------|
| 缓存 / 原子 | Redis + Lua（扣减、回补、SET NX 锁） |
| 消息 | RocketMQ 语义（`internal/mq`，生产换 SDK） |
| 网关 | 布隆 + 实例/用户/IP/设备 QPS + 熔断 |
| 链 | `safeMint` / `safeTransferFrom` + Transfer 回执 |
| 弹性 | K8s Deployment + HPA（CPU 60%，3–20 副本） |

阈值见 [decisions.md](./decisions.md)。

## 4. 核心链路

```
一级: KYC/Wallet → Gate → 发售窗口 → Lua Deduct → MQ → ≤20ms
                 失败 Compensate
         Consumer → Registry → safeMint(retry) → TxHash

二级: List → Buy(lock token) → 离线过户 → pending
         Worker(5min / 500笔) → safeTransferFrom
```

## 5. 测试

```bash
export GOTOOLCHAIN=local
go test ./... -count=1 -timeout 90s
```
