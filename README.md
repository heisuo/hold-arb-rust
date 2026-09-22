# Hold Arb Rust

Predict.fun 与 Polymarket 的 BTC 5 分钟事件合约套利系统。使用 Rust 实现行情接收、策略计算、双平台订单执行与成交核对，提供独立的 Web 监控和 PushPlus 通知。

## 功能

- 通过 WebSocket 获取两边 YES / NO 买一、卖一价格及数量，提前订阅下一场。
- 行情采集器通过共享内存向策略提供数据；下单、核对、存储和通知分开处理。
- 支持 Predict YES + Poly NO、Predict NO + Poly YES 两个方向。
- 各档位可配置持有到交割或提前止盈，每场、每方向、每档最多首次进场一次，补单不新增持仓对。
- 买入金额按触发时该边卖一价 × 配置份数计算，退出按实际净持仓计算。
- 记录订单和确认成交，支持恢复核对、单边成交等待补买或应急退出及实际手续费核算。
- 独立 Web 监控每秒刷新持仓、收益和余额；PushPlus 提供两小时报告及运行故障通知。
- 可选盘口落盘和每 60 场压缩归档；也可只采集并转发行情。

## 环境与构建

目标环境为 Linux；Windows 请使用 WSL。需要 Rust 1.88 或更新版本，依赖由 `Cargo.lock` 锁定。

```bash
cargo build --release --bins
cargo test --tests
```

## 配置与启动

```bash
cp config.example.toml config.local.toml
```

在本地配置中设置数据目录、账户和凭据文件路径。行情进程通过 `PREDICT_API_KEY` 环境变量读取 API Key；密钥、Token 和服务器凭据须单独配置，不提交到 Git。

示例配置默认 `mode = "shadow"`，仅计算信号，不提交真实订单。准备好目录权限和行情凭据后，可分别启动：

```bash
./target/release/marketd config.local.toml
./target/release/arbd config.local.toml
./target/release/recond config.local.toml
./target/release/notifyd config.local.toml
./target/release/monitord /var/lib/hold-arb /dev/shm/hold-arb 18790
```

`config.080-tp097.toml` 提供 0.80 入场、0.97 止盈的 shadow 示例。切换为 `live` 会提交真实订单，需要另外完成账户、授权和运行环境配置。跨平台订单不能保证同时成交，两个市场的结算结果也可能不同。

该示例还启用以下退出规则：

- `predict_tp_min_bid = "0.20"`：正常止盈前，所持 Predict 那一侧买一价须至少为 0.20；否则两边一起等待。该值仅用于触发判断，单次卖单底价仍为市场最小价格档，允许成交滑点低于 0.20；应急卖出不受此条件限制。
- `fill_based_tp = true`：两边买入确认完成后，按各平台“成交本金 / 成交毛份数”计算加权均价。均价之和达到 0.87 时，止盈目标为该和价 +0.10；否则保留基础目标。手续费另计盈亏。规则标记写入进场记录，重启后按确认成交恢复；旧记录保持原目标。

Web 后端默认监听本机，公网访问可参考 `deploy/` 中的反向代理和身份验证配置。部署辅助脚本包含原环境路径，使用前需调整；推送代码不会自动更新或启动服务器。

`config.080-settlement.toml` 为只做结算的 shadow 示例：保留 0.80 入场档，设置 `settlement_only = true`。该开关同时禁止新持仓和重启恢复持仓的正常止盈，但单边成交应急退出仍执行。关闭开关可恢复原有止盈规则；历史流水不会改写。

应急或正常退出确认后，若剩余份数均小于各平台该市场的数量步长，尾仓继续记账并等待结算，不再阻塞新开仓。达到步长的未卖持仓、未知订单仍按原逻辑处理。

### 单边成交等待补买

`config.080-retry-settlement.toml` 是启用新规则的 shadow 示例。原入场规则不变，新增 `strategy.retry_missing_entry = true`：

- 首次两边订单均核对完毕，只有一边有成交时，保留该持仓，不再应急卖出。
- 缺失一边的最新有效卖一价 ≤ 首次检测卖一价时，只向该平台发送补买。例如原价 0.40，补买预算始终为 2 U；0.41 等待，0.40 或更低可触发。原价只是触发条件，市价执行仍允许滑点。
- 补单保持原 FOK 买入类型。前一笔补单确认零成交后，收到符合条件的新报价可再次补买。同一持仓对最多一笔补单在途，超时或未知状态不触发重复买入；不设固定补买次数上限。
- 补买不再要求另一边报价、双边和价或初次入场的 0.20 下限，也不要求盘口可见五份。资金预算固定，成交任意正数净份额后停止补买，两边实际份额可以不同。
- 等待补齐期间仍暂停其他新开仓。行情接收、计算和订单发送继续由原来的独立线程处理。现有请求速率额度用尽时，补单异步等待；过期信号只做本地零成交拒绝，再检查新报价，不因正常限频直接将程序置为故障。
- 本场结束停止补买，未配对持仓参与结算。网页显示“单边持仓 · 等待补买”，补单成本、费用和份额合并到原持仓对。已补齐的持仓按原止盈策略或全局 `settlement_only` 设置处理。
- 正常等待补买不发送故障推送，两小时报告会显示等待状态；心跳停止、核对故障和其他暂停原因仍按原规则告警。

规则标记随首次订单持久化，因此只影响启用后新建的持仓对。旧流水、已经进入应急卖出流程的持仓不自动转换。单纯关闭配置也不会改变已按新规则建立的持仓对。重启会恢复补单编号及订单核对状态，不重新发送旧订单。

本地修改和编译不自动更新服务器。使用新版本时需同时更新交易、核对、监控相关二进制，以便都能识别 `entry_retry` 流水；保留原服务器账户配置与 WAL，不能用不含账户的 shadow 示例直接覆盖实盘配置。

## 目录

| 目录 | 内容 |
| --- | --- |
| `src/` | 行情、策略、执行、核对、结算和监控模块 |
| `src/bin/` | 独立服务与诊断工具 |
| `tests/` | 回归测试及脱敏测试夹具 |
| `benches/` | 策略与订单链路基准测试 |
| `deploy/` | systemd、反向代理模板和运维辅助脚本 |
| `web/monitor/` | 监控页面 |
| `docs/` | 设计与协议说明 |

本地配置、原始实盘流水、运行报告及编译产物均不纳入版本控制。


### Web BTC reference prices

`btcmon` is an independent read-only Rust service for the monitor. It uses a dedicated market-data API-key file (no signing key), runs at low CPU/I/O priority, and writes only `/var/lib/hold-arb/monitor/btc-{live,windows}.json`. It never writes the trading WAL or reads from the strategy's consuming queue. `monitord` refreshes its display once per second.

The display shows venue-specific opening targets, current BTC references and published ending prices. Predict category `variantData`/`variantDetails.crypto` supplies start/end values; its website's `chainlinkAssetPriceUpdate/1` supplies live BTCUSDT. Polymarket Gamma event metadata supplies published start/end values; the website crypto-price endpoint supplies the opening target before Gamma publishes it, and RTDS `crypto_prices_chainlink` supplies live BTC/USD. The website endpoints/topics can change; missing/stale values display as unknown, never another venue's price. A later published target supersedes the early website value. Five-second freshness cutoff applies to live references. Reference prices never determine the ledger's realized PnL.

Expired windows move to history immediately even while accounting remains pending; only completed accounting enters completed-profit statistics. Historical official price backfill is throttled, starts with recent windows and retries missing values. Desktop/narrow layout fixtures are in `run/monitor-btc-*.png` and are explicitly test snapshots.

Deploy only these display components with `deploy/monitor_btc_remote.py`; it backs up old binaries and verifies trading PIDs unchanged. The separate staged trading installers preserve an independently updated `monitord`.


## 当前实盘版本（2026-09-22）

当前使用 `config.080-settlement.toml` 对应的策略：0.80 档位入场，双边成交后等待交割，单边成交后应急卖出；`retry_missing_entry = false`。示例文件保持 shadow 模式，账户凭据与服务器实际配置不上传。

- 网页每秒刷新，分别显示两边 BTC 开场目标价、当前价和最终结算价；结束的场次进入历史，未核对完成的收益不计入已完成统计。
- 应急卖出的持仓根据实际成交记录标注“应急卖出”；若剩余零碎份额参与交割，显示“应急卖出 + 剩余份额交割”。
- 推送不再把历史累计行情丢弃当作新故障；新增丢弃仍会告警。连续暂停 60 秒或至少 1024 条积压持续 30 秒才触发对应提醒。两小时报告保留。
- 网页与推送独立部署，相关部署脚本仅重启对应服务，并校验交易与行情进程未被重启。

仓库也保留止盈及等待补买的可选实现和示例，它们不是上述当前实盘配置。
