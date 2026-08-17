# 理想默认决策（已固化）

以下为按「最理想可上线状态」拍板的契约与阈值，代码默认值见 `internal/policy/defaults.go`。

## 1. 智能合约链上交互

| 项 | 决策 |
|----|------|
| 铸造入口 | `safeMint(address to, uint256 tokenId, string tokenURI, bytes32 orderId)` |
| Gas | EIP-1559：`tip=2 gwei`，`maxFee = 2×baseFee + tip` |
| 确权证明 | `Transfer(from,to,tokenId)` 事件 **且** `receipt.status==1`，回写 `Asset.TxHash` |
| 失败补偿 | 最多重试 3 次（指数退避，起始 200ms）；耗尽后 **Lua 回补库存**（`compensate_inventory.lua`） |
| 二级市场 | **中心化撮合 + 周期批量上链**（每 5 分钟或累计 500 笔） |
| 下单前置 | **强制**绑定钱包 + KYC 通过 |

本地/测试使用 `internal/chain.Simulator`；生产替换为真实 RPC Client，接口不变。

## 2. 合规风控阈值

| 项 | 决策 |
|----|------|
| 布隆过滤器 | N=2,000,000，FP=0.1%，目标拦截 ≥95% 已知恶意指纹 |
| 实例 QPS | 8000 / 实例 |
| 用户 / IP / 设备 | 5 / 50 / 10 QPS |
| 熔断 | 10s 窗口错误率 ≥20%（样本≥20）→ 熔断 30s |
| 默认限购 | `maxPerUser=1`（可按 collection 覆盖） |
| 黑名单 | 风控中台 + 验证码失败×3 + 设备指纹；全量刷新 60s + 实时 Add |
| 大促降级 | 同步路径 **直接拒绝**（`REJECT_SYNC`），禁止无限排队；MQ 允许积压至告警水位 |

## 3. 运维与对账

| 项 | 决策 |
|----|------|
| MQ 告警 | depth ≥ 10,000 **或** 消费延迟 ≥ 5s |
| 对账 | 每 30s：`redis_remaining == initial_supply - minted` |
| 不一致 | **立即冻结**该 collection 发售（P0） |
| `MQ_FULL` | 热路径内立即 Lua compensate + 计为失败样本（可触发熔断） |
| SLO | 可用性 99.99%，错误率 <0.1%，下单 P99 ≤ 20ms（生产 Redis） |
