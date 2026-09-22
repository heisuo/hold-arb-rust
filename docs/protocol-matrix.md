# 协议核对记录

核对日期：2026-09-21。此表记录代码依据和验证范围，不替代每个市场的实时交易预检。

| 项目 | Predict.fun | Polymarket |
|---|---|---|
| REST host | api.predict.fun/v1 | clob.polymarket.com；公开元数据 gamma-api.polymarket.com |
| 链 / 链上数量单位 | BSC 56 / 18 位 | Polygon 137 / 6 位 |
| 本账户类型 | Kernel 0.3.1 智能钱包，owner 签名 | Deposit Wallet，signatureType=3，ERC-7739 包装 |
| 订单协议 | predict.fun CTF Exchange / version 1 | CTF Exchange / version 2；服务器实际 `/version` 返回 2 |
| 认证验证 | Rust 签名挑战换 JWT 成功 | Rust L1 签名派生现有 L2 凭据成功 |
| 正常 / 紧急订单 | MARKET + isFillOrKill=true / false | FOK / FAK |
| 价格保护 | 初始最优价，slippageBps=0 | 有保护价的可立即成交订单；不作为挂单续留 |
| 买入费用形态 | 成交事件可返回 SHARES 或 COLLATERAL；按逐单事实确认 | 当前 V2 合约费用为 collateral；BUY 支出含费，SELL 收入扣费 |
| 买入后退出量 | gross 减实际 shares fee | V2 BUY 不因现金费用减少 gross 份数 |
| 最小量 / 金额 | 当前采集配置 .01 份 / 1 USDT 是观察假设，未完成实时冷预检 | `/book` 读取 min_order_size 和 tick_size；市场状态和实时费率仍需完整校验 |
| 用户成交归属 | wallet events 含 orderHash / settlementId；断线没有初始历史快照 | order/trade id 加 V2 receipt 的 orderHash / logIndex |
| 终局 | 独立读取 Predict category/market resolved | 独立读取 Poly resolved；不拿另一平台结果代替 |
| 发送重试 | 明确禁用 reqwest 重试；超时/500/429 为 UNKNOWN | 相同；SDK 不直接承担 HTTP POST |
| 实盘验收 | 未执行 | 未执行；爱尔兰网站 blocked=true，官方 API 政策为 frontend-only，二者不能混同 |

签名验证：`tests/signing.rs` 对照 12 个官方 SDK 固定向量，包括买卖、普通/neg-risk、Predict yield-bearing；全部使用公开测试私钥。真实私钥不进入夹具。

Poly V2 的 receipt 解析在 `src/poly_receipts.rs`：严格匹配可信 exchange、钱包、订单 hash、token、side、canonical block 和 log index。同一交易包含多个档位时分别记账。使用精确单位转换；没有手续费猜测或按相似报价归属。测试包含现金手续费、同 tx 多订单、错误 token、removed log 和非 canonical block；实际 RPC 重组监测仍未接入服务。

API 配额：Predict 文档默认 key 预算不可解释为任意时刻能突发 20 笔。`Dispatch` 接收明确配额并保留 emergency 额度；跨进程共用 key 的认证、采集和核对预算尚未整合。禁止直接把测试中的 mock 配额用于实盘。

来源：

- [Predict 官方文档](https://dev.predict.fun/)
- [Predict 钱包订阅事件](https://dev.predict.fun/subscription-topics-1915507m0)
- [Poly 官方 Rust SDK](https://github.com/Polymarket/rs-clob-client-v2)
- [Poly V2 成交和费用合约](https://github.com/Polymarket/ctf-exchange-v2/blob/main/src/exchange/mixins/Trading.sol)
- [Poly V2 日志 ABI](https://github.com/Polymarket/ctf-exchange-v2/blob/main/src/exchange/mixins/Events.sol)
- [Poly 费用文档](https://docs.polymarket.com/trading/fees)
- [PushPlus 官方接口](https://www.pushplus.plus/doc/guide/api.html)
