use crate::{reconcile::PairAccounting, types::*};
use anyhow::{Result, ensure};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

/// A process heartbeat is not proof of a usable current-round market feed.
/// Ignore prewarm/ended windows, allow a grace period at a round transition.
pub fn feed_stalled(detail: &serde_json::Value, now: u64, grace: u64) -> bool {
    let Some(feed) = detail.get("feed") else {
        return false;
    };
    let window = now / 300 * 300;
    if now - window < grace {
        return false;
    }
    let w = &feed["windows"][window.to_string()];
    (0..2).any(|i| {
        let stale = w["last_recv_ns"][i]
            .as_u64()
            .is_none_or(|n| now.saturating_sub(n / UNIT) > grace);
        let invalid = w["invalid_since_ns"][i]
            .as_u64()
            .is_some_and(|n| n > 0 && now.saturating_sub(n / UNIT) > grace);
        stale || invalid
    })
}

/// A transition grace period prevents an alert, but does not prove recovery.
pub fn feed_recovery_ready(detail: &serde_json::Value, now: u64) -> bool {
    let Some(feed) = detail.get("feed") else {
        return true;
    };
    let w = &feed["windows"][(now / 300 * 300).to_string()];
    (0..2).all(|i| {
        w["valid"][i] == true
            && w["last_recv_ns"][i]
                .as_u64()
                .is_some_and(|n| now.saturating_sub(n / UNIT) <= 15)
    })
}

pub fn beijing_time(t: u64) -> String {
    chrono::DateTime::from_timestamp(t.saturating_add(8 * 3600).min(i64::MAX as u64) as i64, 0)
        .map(|t| t.format("%m-%d %H:%M").to_string())
        .unwrap_or_else(|| "时间未知".into())
}
pub fn health_sentence(label: &str, h: Option<&serde_json::Value>, now: u64) -> String {
    match h {
        None => format!("{label}：暂无状态数据"),
        Some(h) => {
            let state = runtime_fault(Some(h), now, 21).unwrap_or(
                if h["detail"]["expected_entry_wait"] == true {
                    "等待补买，暂不新开仓"
                } else if h["detail"]["paused"] == true {
                    "暂不新开仓（等待条件或核对，持续状态由告警监测）"
                } else {
                    "运行正常"
                },
            );
            let pending = h["detail"]["unresolved_orders"].as_u64();
            format!(
                "{label}：{state}{}",
                pending
                    .map(|n| format!("；待核对订单 {n} 笔"))
                    .unwrap_or_default()
            )
        }
    }
}

pub fn interval_end(seconds: u64) -> u64 {
    seconds / 7200 * 7200
} // UTC+8 is divisible by two hours.

/// Quote quality alone is deliberately silent; only execution/service faults alert.
pub fn runtime_fault(h: Option<&serde_json::Value>, now: u64, uptime: u64) -> Option<&'static str> {
    let age = h
        .and_then(|v| v["utc_ns"].as_u64())
        .map(|t| now.saturating_sub(t / UNIT));
    if age.is_none_or(|a| a > 15) && uptime > 20 {
        return Some("进程心跳停止更新，程序可能退出或卡死");
    }
    let detail = &h?["detail"];
    if let Some(task) = detail.get("task") {
        if task["running"] == true
            && task["progress_age_seconds"]
                .as_u64()
                .is_some_and(|n| n > 60)
        {
            return Some("核对任务超过一分钟没有进展，需检查接口和核对线程");
        }
        if task["failures"].as_u64().unwrap_or(0) >= 3
            && task["success_age_seconds"]
                .as_u64()
                .is_some_and(|n| n > 120)
        {
            return Some("核对任务持续失败超过两分钟，余额或结算数据可能已过期");
        }
    }
    if detail["archive_failed"].as_u64().unwrap_or(0) > 0
        || detail["archive_dropped"].as_u64().unwrap_or(0) > 0
    {
        return Some("归档写入失败或数据丢弃");
    }
    None
}
/// Local observations only: a cumulative counter is never a current fault.
/// This runs in notifyd, not in the quote/order execution threads.
#[derive(Default)]
pub struct RuntimeWatch {
    states: HashMap<String, RuntimeObservation>,
}
#[derive(Default, Serialize)]
struct RuntimeObservation {
    pid: u64,
    sample_ns: u64,
    dropped: Option<u64>,
    drop_changed_at: Option<u64>,
    pause_since: Option<u64>,
    backlog_since: Option<u64>,
}
impl RuntimeWatch {
    pub fn snapshot(&self) -> serde_json::Value {
        serde_json::to_value(&self.states).unwrap_or_default()
    }
    pub fn observe(
        &mut self,
        name: &str,
        h: Option<&serde_json::Value>,
        now: u64,
        uptime: u64,
    ) -> Option<String> {
        let sample_ns = h.and_then(|v| v["utc_ns"].as_u64()).unwrap_or(0);
        let fresh = sample_ns > 0 && now.saturating_sub(sample_ns / UNIT) <= 15;
        if !fresh {
            // Unobserved time cannot establish a continuous pause/backlog.
            self.states.remove(name);
            return runtime_fault(h, now, uptime).map(str::to_owned);
        }
        let h = h?;
        let d = &h["detail"];
        let pid = h["pid"].as_u64().unwrap_or(0);
        let state = self.states.entry(name.into()).or_default();
        if state.pid != pid || sample_ns < state.sample_ns {
            *state = RuntimeObservation {
                pid,
                ..Default::default()
            };
        }
        state.sample_ns = sample_ns;
        if let Some(total) = d["ipc_dropped"].as_u64() {
            match state.dropped {
                Some(previous) if total > previous => state.drop_changed_at = Some(now),
                Some(previous) if total < previous => state.drop_changed_at = None,
                _ => {}
            }
            state.dropped = Some(total);
        }
        if d["paused"] == true && d["expected_entry_wait"] != true {
            state.pause_since.get_or_insert(now);
        } else {
            state.pause_since = None;
        }
        // A few frames in flight is normal; only sustained material backlog alerts.
        if d["backlog"].as_u64().unwrap_or(0) >= 1024 {
            state.backlog_since.get_or_insert(now);
        } else {
            state.backlog_since = None;
        }
        if let Some(reason) = runtime_fault(Some(h), now, uptime) {
            return Some(reason.into());
        }
        if state
            .drop_changed_at
            .is_some_and(|t| now.saturating_sub(t) < 30)
        {
            return Some(
                "最近30秒检测到新增共享内存行情丢弃，请检查消费链路；不是历史累计数报警".into(),
            );
        }
        if let Some(since) = state.backlog_since.filter(|t| now.saturating_sub(*t) >= 30) {
            return Some(format!(
                "共享内存积压至少1024条已持续{}秒，行情消费可能跟不上",
                now.saturating_sub(since)
            ));
        }
        if let Some(since) = state.pause_since.filter(|t| now.saturating_sub(*t) >= 60) {
            let pending = d["unresolved_orders"].as_u64().unwrap_or(0);
            return Some(format!(
                "策略已连续{}秒暂不新开仓；待核对订单{}笔。现有状态未提供具体暂停原因，需要核查交易条件、订单核对及风险状态",
                now.saturating_sub(since),
                pending
            ));
        }
        None
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Summary {
    pub mode: String,
    pub start: u64,
    pub end: u64,
    pub completed: u64,
    pub no_fill: u64,
    pub wins: u64,
    pub losses: u64,
    pub ties: u64,
    pub pnl: [i128; 2],
    pub pending_claim: [u64; 2],
    pub drawdown: i128,
    pub exit_classes: std::collections::BTreeMap<String, u64>,
    pub per_tier: std::collections::BTreeMap<String, (u64, u64, i128)>,
    pub unresolved: u64,
}
pub fn summarize(mode: &str, start: u64, end: u64, pairs: &[PairAccounting]) -> Summary {
    let mut s = Summary {
        mode: mode.into(),
        start,
        end,
        completed: 0,
        no_fill: 0,
        wins: 0,
        losses: 0,
        ties: 0,
        pnl: [0; 2],
        pending_claim: [0; 2],
        drawdown: 0,
        exit_classes: Default::default(),
        per_tier: Default::default(),
        unresolved: 0,
    };
    let mut ordered: Vec<_> = pairs.iter().filter(|p| p.mode == mode).collect();
    ordered.sort_by_key(|p| p.completed_ns);
    let mut seen = HashSet::new();
    let mut equity = 0;
    let mut peak = 0;
    for p in ordered {
        if !seen.insert(p.key) {
            continue;
        }
        if p.pnl().is_none() {
            s.unresolved += u64::from(p.entered_ns / UNIT < end);
            continue;
        }
        let t = p.completed_ns.unwrap() / UNIT;
        if t < start || t >= end {
            continue;
        }
        if p.exit_class == "no_fill" {
            s.no_fill += 1;
            continue;
        }
        let pnl = p.pnl().unwrap();
        let total = pnl.iter().sum::<i128>();
        s.completed += 1;
        s.wins += u64::from(total > 0);
        s.losses += u64::from(total < 0);
        s.ties += u64::from(total == 0);
        for (i, n) in pnl.iter().enumerate() {
            s.pnl[i] += n;
            s.pending_claim[i] += p.pending_claim()[i];
        }
        *s.exit_classes.entry(p.exit_class.clone()).or_default() += 1;
        let x = s
            .per_tier
            .entry(format!("{}-{}", p.key.direction.index(), p.key.tier))
            .or_default();
        x.0 += 1;
        x.1 += u64::from(total < 0);
        x.2 += total;
        equity += total;
        peak = peak.max(equity);
        s.drawdown = s.drawdown.max(peak - equity);
    }
    s
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Notice {
    pub id: String,
    pub title: String,
    pub content: String,
    pub priority: u8,
}

/// Only notifyd owns SQLite. Trading writes an inbox on its cold projection thread.
pub fn consume_runtime_notices(dir: &Path, out: &Outbox) -> Result<usize> {
    let inbox = dir.join("runtime-notices");
    if !inbox.exists() {
        return Ok(0);
    }
    let mut count = 0;
    for entry in std::fs::read_dir(&inbox)?
        .filter_map(Result::ok)
        .filter(|e| e.path().extension().is_some_and(|s| s == "json"))
        .take(64)
    {
        let path = entry.path();
        let notice: Notice = serde_json::from_slice(&std::fs::read(&path)?)?;
        ensure!(
            notice.priority == 3 && notice.id.starts_with("live-runtime-fault-exit-"),
            "invalid runtime notice"
        );
        out.enqueue(&notice)?; // durable + idempotent before moving inbox file
        let archive = inbox.join("processed");
        std::fs::create_dir_all(&archive)?;
        std::fs::rename(&path, archive.join(entry.file_name()))?;
        count += 1;
    }
    Ok(count)
}
pub fn report_notice(
    dir: &Path,
    mode: &str,
    start: u64,
    end: u64,
    coverage: u64,
) -> Result<Notice> {
    let pairs = load_pairs(dir)?;
    let s = summarize(mode, start, end, &pairs);
    let cumulative = summarize(mode, 0, end, &pairs);
    crate::telemetry::atomic_json(&dir.join("reports").join(format!("{start}-{end}.json")), &s)?;
    report_with_summary(dir, mode, start, end, coverage, s, cumulative)
}
pub fn preview(dir: &Path, mode: &str, start: u64, end: u64) -> Result<Notice> {
    let pairs = load_pairs(dir)?;
    report_with_summary(
        dir,
        mode,
        start,
        end,
        start,
        summarize(mode, start, end, &pairs),
        summarize(mode, 0, end, &pairs),
    )
}
fn load_pairs(dir: &Path) -> Result<Vec<PairAccounting>> {
    let mut pairs = Vec::new();
    let accountdir = dir.join("pairs");
    if accountdir.exists() {
        for e in std::fs::read_dir(&accountdir)? {
            let p = e?.path();
            if p.extension().and_then(|s| s.to_str()) == Some("json") {
                pairs.push(serde_json::from_slice::<PairAccounting>(&std::fs::read(
                    p,
                )?)?);
            }
        }
    }
    Ok(pairs)
}
#[allow(clippy::too_many_arguments)]
fn report_with_summary(
    dir: &Path,
    mode: &str,
    start: u64,
    end: u64,
    coverage: u64,
    s: Summary,
    cumulative: Summary,
) -> Result<Notice> {
    let mut attempts = HashSet::new();
    let mut signals = HashSet::new();
    let mut orders = 0;
    let public = std::fs::read_to_string(dir.join("public-intents.jsonl")).unwrap_or_default();
    for line in public.lines() {
        let Ok(r) = serde_json::from_str::<crate::journal::Record>(line) else {
            continue;
        };
        if r.utc_ns / UNIT < start || r.utc_ns / UNIT >= end {
            continue;
        }
        if let Ok(i) = serde_json::from_value::<Intent>(r.body) {
            if r.kind == "shadow_intent" {
                signals.insert(i.key);
            } else if r.kind == "submitted_intent" {
                if i.kind == IntentKind::Entry {
                    attempts.insert(i.key);
                }
                orders += i.legs.iter().flatten().count();
            }
        }
    }
    let balance = std::fs::read(dir.join("balances.json"))
        .ok()
        .and_then(|v| serde_json::from_slice::<Vec<crate::balances::Balance>>(&v).ok());
    let at = beijing_time;
    let mut balance_lines = Vec::new();
    for vi in 0..2 {
        let label = if vi == 0 { "Predict" } else { "Polymarket" };
        let b = balance
            .as_ref()
            .and_then(|a| a.iter().find(|b| b.venue.index() == vi));
        balance_lines.push(match b {
            Some(b) => format!(
                "{}：{} {}（{} 更新{}）",
                label,
                b.cash
                    .map(|v| format!("{:.4}", v.0 as f64 / UNIT as f64))
                    .unwrap_or_else(|| "查询失败，金额未知".into()),
                b.currency,
                at(b.observed_ns / UNIT),
                if utc_ns().saturating_sub(b.observed_ns) > 60 * UNIT {
                    "，数据已过期"
                } else {
                    ""
                }
            ),
            None => format!("{label}：余额暂时未知"),
        });
    }
    let now = utc_ns() / UNIT;
    let health = [("arbd", "交易策略"), ("recond", "结算与余额核对")].map(|(name, label)| {
        let h = std::fs::read(dir.join(format!("{name}.health.json")))
            .ok()
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok());
        health_sentence(label, h.as_ref(), now)
    });
    let exits = [
        ("take_profit", "止盈"),
        ("settlement", "到期交割"),
        ("unwind", "单边平仓"),
        ("mixed", "部分退出"),
    ]
    .iter()
    .map(|(key, label)| {
        format!(
            "{} {} 组",
            label,
            s.exit_classes.get(*key).copied().unwrap_or(0)
        )
    })
    .collect::<Vec<_>>()
    .join("；");
    let mode_note = if mode == "live" {
        "实盘：仅统计已核对的真实成交"
    } else {
        "观察模式：只记录机会，未执行真实买卖；以下不是实盘收益"
    };
    let body = format!(
        "{mode_note}\n北京时间 {} — {}\n\n【交易情况】\n套利信号：{} 组\n买入提交：{} 组；买卖订单合计：{} 笔（提交不等于成交）\n已完成交易：{} 组\n盈利 {} 组｜亏损 {} 组｜持平 {} 组\n待核对或未完成：{} 组；确定未成交：{} 组\n{}\n\n【扣费后收益】\n本期合计：{:+.4}（两种稳定币按面值合计）\nPredict：{:+.4} USDT\nPolymarket：{:+.4} pUSD\n累计收益：{:+.4}；累计已完成交易最大回撤：{:.4}\n待赎回：{:.4} USDT / {:.4} pUSD（尚未到账）\n\n【账户余额】\n{}\n余额为链上总额，未扣除在途订单预留。\n\n【运行状态】\n{}\n\n统计覆盖起点：{}{}。充值、提现和手动交易不计策略收益。",
        at(start),
        at(end),
        signals.len(),
        attempts.len(),
        orders,
        s.completed,
        s.wins,
        s.losses,
        s.ties,
        s.unresolved,
        s.no_fill,
        exits,
        s.pnl.iter().sum::<i128>() as f64 / UNIT as f64,
        s.pnl[0] as f64 / UNIT as f64,
        s.pnl[1] as f64 / UNIT as f64,
        cumulative.pnl.iter().sum::<i128>() as f64 / UNIT as f64,
        cumulative.drawdown as f64 / UNIT as f64,
        s.pending_claim[0] as f64 / UNIT as f64,
        s.pending_claim[1] as f64 / UNIT as f64,
        balance_lines.join("\n"),
        health.join("\n"),
        at(coverage),
        if end.saturating_sub(start) > 7200 {
            "；本次包含停机期间补报"
        } else {
            ""
        }
    );
    Ok(Notice {
        id: format!("{mode}-report-{start}-{end}"),
        title: format!(
            "BTC 5分钟套利｜{}两小时报告",
            if mode == "live" {
                "实盘"
            } else {
                "观察模式"
            }
        ),
        content: body.chars().take(5000).collect(),
        priority: 0,
    })
}

/// Late verified facts amend their original completion period. Original reports
/// stay immutable; the revision identity and fingerprint survive crashes/restarts.
pub fn enqueue_corrections(dir: &Path, mode: &str, out: &Outbox) -> Result<u64> {
    use sha2::{Digest, Sha256};
    let pairs = load_pairs(dir)?;
    let reportdir = dir.join("reports");
    if !reportdir.exists() {
        return Ok(0);
    }
    let mut periods = Vec::new();
    for e in std::fs::read_dir(&reportdir)? {
        let p = e?.path();
        let Some(stem) = p.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let parts: Vec<_> = stem.split('-').collect();
        if parts.len() != 2 || p.extension().and_then(|x| x.to_str()) != Some("json") {
            continue;
        }
        if let (Ok(start), Ok(end)) = (parts[0].parse::<u64>(), parts[1].parse::<u64>()) {
            periods.push((start, end, p));
        }
    }
    periods.sort_by_key(|p| p.0);
    if periods.is_empty() {
        return Ok(0);
    }
    let cursor = out
        .get("correction_cursor")?
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(0)
        % periods.len();
    let mut count = 0;
    let fingerprint = |s: &Summary| -> Result<String> {
        Ok(hex::encode(Sha256::digest(serde_json::to_vec(
            &serde_json::to_value(s)?,
        )?)))
    };
    for n in 0..8.min(periods.len()) {
        let (start, end, path) = &periods[(cursor + n) % periods.len()];
        let original: Summary = serde_json::from_slice(&std::fs::read(path)?)?;
        let current = summarize(mode, *start, *end, &pairs);
        let key = format!("report-fingerprint-{start}-{end}");
        let previous = out.get(&key)?.unwrap_or(fingerprint(&original)?);
        let hash = fingerprint(&current)?;
        if previous == hash {
            continue;
        }
        let id = format!("{mode}-report-correction-{start}-{end}-{hash}");
        let notice = Notice {
            id,
            title: format!("[{}] 两小时报告修正", mode.to_uppercase()),
            content: format!(
                "北京时间 {}—{} 收到晚到核对结果。\n完成 {} 组；亏损 {} 组；待核对 {} 组。\n费用后收益 Predict {:.9} USDT / Poly {:.9} pUSD。\n本消息替代该区间旧统计，不能重复累加收益；完整修正保存在本地 reports。",
                beijing_time(*start),
                beijing_time(*end),
                current.completed,
                current.losses,
                current.unresolved,
                current.pnl[0] as f64 / UNIT as f64,
                current.pnl[1] as f64 / UNIT as f64
            ),
            priority: 1,
        };
        crate::telemetry::atomic_json(
            &reportdir.join(format!("{start}-{end}-revision-{hash}.json")),
            &current,
        )?;
        out.enqueue(&notice)?;
        out.set(&key, &hash)?;
        count += 1;
    }
    out.set(
        "correction_cursor",
        &((cursor + 8) % periods.len()).to_string(),
    )?;
    Ok(count)
}
pub struct Outbox {
    db: Connection,
    pub max_attempts: u32,
}
impl Outbox {
    pub fn apply_runtime_only_policy(&self) -> Result<usize> {
        // Preserve the audit trail. Old mixed heartbeat/feed alerts are reassessed
        // by the new runtime-only detector instead of replaying stale notices.
        Ok(self.db.execute("UPDATE outbox SET status='suppressed_notification_policy',error='runtime faults and two-hour reports only' WHERE status='pending' AND id NOT LIKE '%-runtime-fault-%' AND id NOT LIKE '%-report-%'", [])?)
    }
    pub fn enqueue_report_with_corrections(&self, n: &Notice) -> Result<()> {
        let tx = self.db.unchecked_transaction()?;
        let count: u64 = tx.query_row("SELECT count(*) FROM outbox WHERE status='pending' AND id LIKE '%-report-correction-%'", [], |r| r.get(0))?;
        let content = if count > 0 {
            format!(
                "{}\n\n历史修正 {} 份已合并处理；累计统计已按最新核对结果重算，逐期修正明细见本地 reports。",
                n.content, count
            )
        } else {
            n.content.clone()
        };
        ensure!(content.len() <= 16000, "notice too large");
        tx.execute(
            "INSERT OR IGNORE INTO outbox VALUES(?,?,?,?, 'pending',0,0,NULL,NULL)",
            params![n.id, n.title, content, n.priority],
        )?;
        tx.execute("UPDATE outbox SET status='included_in_report',error=? WHERE status='pending' AND id LIKE '%-report-correction-%'",[&n.id])?;
        tx.commit()?;
        Ok(())
    }
    pub fn open(path: &Path, max_attempts: u32) -> Result<Self> {
        if let Some(p) = path.parent() {
            std::fs::create_dir_all(p)?;
        }
        let db = Connection::open(path)?;
        db.busy_timeout(std::time::Duration::from_secs(2))?;
        db.execute_batch("PRAGMA journal_mode=WAL;CREATE TABLE IF NOT EXISTS outbox(id TEXT PRIMARY KEY,title TEXT,content TEXT,priority INTEGER,status TEXT,attempts INTEGER,next INTEGER,shortcode TEXT,error TEXT);CREATE TABLE IF NOT EXISTS kv(key TEXT PRIMARY KEY,value TEXT);")?;
        Ok(Self { db, max_attempts })
    }
    /// First activation keeps disabled-mode records for audit, but sends one current
    /// activation notice instead of replaying hours of obsolete alarms.
    pub fn activate(&self, mode: &str, now: u64) -> Result<()> {
        let tx = self.db.unchecked_transaction()?;
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM kv WHERE key='activated_at')",
            [],
            |r| r.get(0),
        )?;
        if !exists {
            let suppressed = tx.execute("UPDATE outbox SET status='suppressed_before_activation',error='preserved locally; notifier previously disabled' WHERE status='pending'", [])?;
            tx.execute("INSERT INTO kv VALUES('activated_at',?)", [now.to_string()])?;
            tx.execute(
                "INSERT OR REPLACE INTO kv VALUES('alerts','{\"active\":{}}')",
                [],
            )?;
            let notice = Notice {
                id: format!("{mode}-pushplus-activation-{now}"),
                title: format!("[{}] PushPlus 已启用", mode.to_uppercase()),
                content: format!(
                    "爱尔兰 BTC5m 程序推送测试。当前模式：{mode}。SHADOW 表示只观察行情和信号，不提交真实订单。每两小时汇总和故障告警已启用。启用前的 {suppressed} 条旧通知保留在本地，不逐条补发。本消息受理不代表交易功能已通过验收。"
                ),
                priority: 4,
            };
            tx.execute(
                "INSERT INTO outbox VALUES(?,?,?,?, 'pending',0,0,NULL,NULL)",
                params![notice.id, notice.title, notice.content, notice.priority],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
    pub fn status_counts(&self) -> Result<std::collections::BTreeMap<String, u64>> {
        let mut stmt = self
            .db
            .prepare("SELECT status,count(*) FROM outbox GROUP BY status")?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
    pub fn get(&self, key: &str) -> Result<Option<String>> {
        use rusqlite::OptionalExtension;
        Ok(self
            .db
            .query_row("SELECT value FROM kv WHERE key=?", [key], |r| r.get(0))
            .optional()?)
    }
    pub fn set(&self, key: &str, value: &str) -> Result<()> {
        self.db
            .execute("INSERT OR REPLACE INTO kv VALUES(?,?)", [key, value])?;
        Ok(())
    }
    pub fn enqueue(&self, n: &Notice) -> Result<()> {
        ensure!(
            self.count()? < 10000,
            "notification outbox capacity reached; archive locally before resuming"
        );
        ensure!(n.title.chars().count() <= 100, "notice title too long");
        ensure!(n.content.len() <= 16000, "notice too large");
        self.db.execute(
            "INSERT OR IGNORE INTO outbox VALUES(?,?,?,?, 'pending',0,0,NULL,NULL)",
            params![n.id, n.title, n.content, n.priority],
        )?;
        Ok(())
    }
    pub fn next(&self, now: u64) -> Result<Option<(Notice, u32)>> {
        use rusqlite::OptionalExtension;
        Ok(self.db.query_row("SELECT id,title,content,priority,attempts FROM outbox WHERE status='pending' AND next<=? AND id NOT LIKE '%-report-correction-%' ORDER BY priority DESC,rowid LIMIT 1",[now],|r|Ok((Notice{id:r.get(0)?,title:r.get(1)?,content:r.get(2)?,priority:r.get(3)?},r.get(4)?))).optional()?)
    }
    pub fn accepted(&self, id: &str, code: &str) -> Result<()> {
        self.db.execute(
            "UPDATE outbox SET status='accepted',shortcode=? WHERE id=?",
            params![code, id],
        )?;
        Ok(())
    }
    pub fn failure(
        &self,
        id: &str,
        attempts: u32,
        now: u64,
        permanent: bool,
        retry_after: u64,
    ) -> Result<()> {
        let attempts = attempts + 1;
        let delays = [1, 5, 30, 120, 120];
        let status = if permanent || attempts >= self.max_attempts {
            "failed"
        } else {
            "pending"
        };
        self.db.execute("UPDATE outbox SET status=?,attempts=?,next=?,error='provider failure; see local health' WHERE id=?",params![status,attempts,now+delays[(attempts as usize-1).min(4)].max(retry_after),id])?;
        Ok(())
    }
    pub fn count(&self) -> Result<u64> {
        Ok(self
            .db
            .query_row("SELECT count(*) FROM outbox", [], |r| r.get(0))?)
    }
}
#[cfg(test)]
mod activation_tests {
    use super::*;
    #[test]
    fn activation_preserves_old_notices_without_replaying_them() {
        let d = tempfile::tempdir().unwrap();
        let out = Outbox::open(&d.path().join("notice.sqlite"), 5).unwrap();
        out.enqueue(&Notice {
            id: "old".into(),
            title: "old".into(),
            content: "old".into(),
            priority: 3,
        })
        .unwrap();
        out.activate("shadow", 100).unwrap();
        out.activate("shadow", 101).unwrap();
        let counts = out.status_counts().unwrap();
        assert_eq!(counts["suppressed_before_activation"], 1);
        assert_eq!(counts["pending"], 1);
        let n = out.next(101).unwrap().unwrap().0;
        assert!(n.title.contains("SHADOW"));
        assert_eq!(n.id, "shadow-pushplus-activation-100");
    }
}
pub async fn send(
    client: &reqwest::Client,
    token: &str,
    channel: &str,
    n: &Notice,
) -> Result<(String, bool, u64)> {
    let r=client.post("https://www.pushplus.plus/send").json(&serde_json::json!({"token":token,"title":n.title,"content":n.content,"template":"txt","channel":channel})).send().await?;
    let code = r.status().as_u16();
    let delay = r
        .headers()
        .get("retry-after")
        .and_then(|x| x.to_str().ok())
        .and_then(|x| x.parse().ok())
        .unwrap_or(0);
    if code != 200 {
        return Ok((String::new(), matches!(code, 400 | 401 | 403), delay));
    }
    let v: serde_json::Value = r.json().await?;
    if v["code"] != 200 {
        return Ok((
            String::new(),
            matches!(v["code"].as_u64(), Some(600 | 905 | 999)),
            delay,
        ));
    }
    let id = v["data"]
        .as_str()
        .or_else(|| v["data"]["shortCode"].as_str())
        .unwrap_or("");
    ensure!(!id.is_empty(), "provider accepted without tracking code");
    Ok((id.into(), false, 0))
}
#[derive(Default, Serialize, Deserialize)]
pub struct Alerts {
    active: HashMap<String, (u64, u64, u8, u64)>,
    #[serde(default)]
    healthy_since: HashMap<String, u64>,
    #[serde(default)]
    last_sent: HashMap<String, (u64, u8)>,
}
impl Alerts {
    pub fn reset_recovery_clock(&mut self) {
        // No samples were observed while notifyd was stopped.
        self.healthy_since.clear();
    }
    pub fn observe(&mut self, id: &str, severity: u8, now: u64, repeat: u64) -> bool {
        self.healthy_since.remove(id);
        let e = self.active.entry(id.into()).or_insert((now, 0, 0, 0));
        e.3 += 1;
        let (sent, level) = self.last_sent.get(id).copied().unwrap_or((e.1, e.2));
        if sent == 0 || severity > level || now.saturating_sub(sent) >= repeat {
            e.1 = now;
            e.2 = severity;
            self.last_sent.insert(id.into(), (now, severity));
            true
        } else {
            false
        }
    }
    pub fn uncertain(&mut self, id: &str) {
        self.healthy_since.remove(id);
    }
    pub fn recover(&mut self, id: &str, now: u64) -> bool {
        if !self.active.contains_key(id) {
            return false;
        }
        let since = *self.healthy_since.entry(id.into()).or_insert(now);
        if now.saturating_sub(since) < 30 {
            return false;
        }
        self.healthy_since.remove(id);
        let e = self.active.remove(id).expect("active episode");
        // Preserve old-version cooldowns and never report recovery for a muted episode.
        if e.1 > 0 {
            self.last_sent.entry(id.into()).or_insert((e.1, e.2));
            true
        } else {
            false
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn aligned_schedule() {
        assert_eq!(interval_end(1789991234) % 7200, 0);
    }
    #[test]
    fn dedup_alert_storm() {
        let mut a = Alerts::default();
        let mut n = 0;
        for _ in 0..1000 {
            n += usize::from(a.observe("gap", 2, 100, 900));
        }
        assert_eq!(n, 1);
        assert!(a.observe("gap", 3, 101, 900));
        assert!(!a.recover("gap", 102));
        assert!(a.recover("gap", 132));
        assert!(!a.recover("gap", 133));
        assert!(!a.observe("gap", 3, 134, 900));
        assert!(!a.recover("gap", 135));
        assert!(!a.recover("gap", 165));
        assert!(a.observe("gap", 3, 1001, 900));
    }
    #[test]
    fn durable_outbox_dedup() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("n.db");
        let o = Outbox::open(&p, 5).unwrap();
        let n = Notice {
            id: "a".into(),
            title: "t".into(),
            content: "c".into(),
            priority: 0,
        };
        o.enqueue(&n).unwrap();
        o.enqueue(&n).unwrap();
        assert_eq!(o.count().unwrap(), 1);
        o.accepted("a", "tracking").unwrap();
        drop(o);
        assert!(Outbox::open(&p, 5).unwrap().next(100).unwrap().is_none());
    }
}
