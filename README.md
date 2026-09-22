# Hold Arb Rust

Predict.fun 与 Polymarket 的 BTC 5 分钟事件合约套利系统。使用 Rust 实现行情接收、策略计算、双平台订单执行与成交核对，提供独立的 Web 监控和 PushPlus 通知。

## 功能

- 通过 WebSocket 获取两边 YES / NO 买一、卖一价格及数量，提前订阅下一场。
- 行情采集器通过共享内存向策略提供数据；下单、核对、存储和通知分开处理。
- 支持 Predict YES + Poly NO、Predict NO + Poly YES 两个方向。
- 各档位可配置持有到交割或提前止盈，每场、每方向、每档最多进场一次。
- 买入金额按触发时该边卖一价 × 配置份数计算，退出按实际净持仓计算。
- 记录订单和确认成交，支持恢复核对、单边成交应急退出及实际手续费核算。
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

Web 后端默认监听本机，公网访问可参考 `deploy/` 中的反向代理和身份验证配置。部署辅助脚本包含原环境路径，使用前需调整；推送代码不会自动更新或启动服务器。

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
