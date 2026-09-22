use anyhow::Result;
use hold_arb::{
    config::Config,
    notify::{self, Alerts, Notice, Outbox},
    telemetry,
    types::*,
};
use std::path::PathBuf;
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let c = Config::load(&PathBuf::from(
        args.get(1)
            .map(String::as_str)
            .unwrap_or("config.local.toml"),
    ))?;
    let once = args.iter().any(|a| a == "--once");
    let dir = c.namespace();
    let out = Outbox::open(
        &dir.join("notifications.sqlite"),
        c.notifications.max_attempts,
    )?;
    let token = if c.notifications.enabled {
        std::env::var(&c.notifications.token_env)
            .map_err(|_| anyhow::anyhow!("PushPlus enabled but token environment is missing"))?
    } else {
        String::new()
    };
    let mut builder = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(
            c.notifications.timeout_seconds,
        ))
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never());
    if let Ok(proxy) = std::env::var("PUSHPLUS_PROXY") {
        anyhow::ensure!(
            proxy == "socks5h://127.0.0.1:18444",
            "only the restricted local PushPlus tunnel is supported"
        );
        builder = builder.proxy(reqwest::Proxy::https(proxy)?);
    }
    let client = builder.build()?;
    if c.notifications.enabled {
        out.activate(&c.mode, utc_ns() / UNIT)?;
    }
    out.apply_runtime_only_policy()?;
    let mut alerts = out
        .get("alerts")?
        .and_then(|v| serde_json::from_str::<Alerts>(&v).ok())
        .unwrap_or_default();
    alerts.reset_recovery_clock();
    let mut runtime_watch = notify::RuntimeWatch::default();
    let start = utc_ns() / UNIT;
    if out.get("coverage_start")?.is_none() {
        out.set("coverage_start", &start.to_string())?;
    }
    loop {
        let now = utc_ns() / UNIT;
        notify::consume_runtime_notices(&dir, &out)?;
        let end = notify::interval_end(now);
        let last = out
            .get("last_report_end")?
            .and_then(|x| x.parse().ok())
            .unwrap_or(end);
        if out.get("last_report_end")?.is_none() {
            out.set("last_report_end", &end.to_string())?;
        }
        if end > last {
            let coverage = out
                .get("coverage_start")?
                .and_then(|v| v.parse().ok())
                .unwrap_or(last);
            let n = notify::report_notice(&dir, &c.mode, last, end, coverage)?;
            notify::enqueue_corrections(&dir, &c.mode, &out)?;
            out.enqueue_report_with_corrections(&n)?;
            out.set("last_report_end", &end.to_string())?;
        }
        let mut monitors = vec![
            (c.data_dir.clone(), "marketd-predict"),
            (c.data_dir.clone(), "marketd-poly"),
            (dir.clone(), "arbd"),
            (dir.clone(), "recond"),
        ];
        if c.mode == "live" {
            monitors.extend(
                [
                    "live-maintenance",
                    "live-reconciliation",
                    "live-chain-audit",
                ]
                .map(|n| (dir.clone(), n)),
            );
        }
        for (base, name) in monitors {
            let h = std::fs::read(base.join(format!("{name}.health.json")))
                .ok()
                .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok());
            let id = format!("runtime:{name}");
            if let Some(reason) =
                runtime_watch.observe(name, h.as_ref(), now, now.saturating_sub(start))
            {
                if alerts.observe(&id, 3, now, c.notifications.alert_repeat_seconds) {
                    out.enqueue(&Notice {
                        id: format!("{}-runtime-fault-{name}-{now}", c.mode),
                        title: format!("套利程序需要处理｜{}", match name { "arbd"=>"交易策略", "recond"=>"结算与余额核对", "live-maintenance"=>"账户与规则刷新", "live-reconciliation"=>"成交核对", "live-chain-audit"=>"成交区块核查", "marketd-predict"=>"Predict 行情", _=>"Polymarket 行情" }),
                        content: format!(
                            "问题：{reason}。\n影响：交易或核对可能无法正常继续。\n处理：检查对应服务和服务器日志。\n相同故障15分钟内不重复提醒。"
                        ),
                        priority: 3,
                    })?;
                }
            } else {
                // Track recovery for deduplication only; never push recovery notices.
                let _ = alerts.recover(&id, now);
            }
        }
        if c.notifications.enabled
            && out
                .get("next_send_at")?
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
                <= now
            && let Some((n, attempts)) = out.next(now)?
        {
            // Global pacing survives a restart, including provider failures.
            out.set("next_send_at", &(now + 10).to_string())?;
            match notify::send(&client, &token, &c.notifications.channel, &n).await {
                Ok((code, _, _)) if !code.is_empty() => out.accepted(&n.id, &code)?,
                Ok((_, permanent, retry)) => out.failure(&n.id, attempts, now, permanent, retry)?,
                Err(_) => out.failure(&n.id, attempts, now, false, 0)?,
            }
        }
        out.set("alerts", &serde_json::to_string(&alerts)?)?;
        telemetry::heartbeat(
            &dir,
            "notifyd",
            serde_json::json!({"policy":"runtime_faults_and_two_hour_reports","watchdog_version":2,"runtime_observations":runtime_watch.snapshot(),"feed_alerts":false,"recovery_notifications":false,"report_interval_seconds":7200,"enabled":c.notifications.enabled,"channel":c.notifications.channel,"outbox_records":out.count()?,"outbox_status":out.status_counts()?,"accepted_is_not_delivered":true}),
        )?;
        if once {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    Ok(())
}
