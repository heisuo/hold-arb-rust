//! Durable execution -> strategy recovery. Replaying this module never sends orders.
use crate::{
    broker,
    coordinator::{Coordinator, Update},
    execution::PreparedPair,
    journal::Record,
    strategy::Engine,
    types::*,
};
use anyhow::Result;

pub fn restore(engine: &mut Engine, records: &[Record], mode: &str) -> Result<Coordinator> {
    let mut ledger = Coordinator::default();
    for r in records {
        match r.kind.as_str() {
            "durable_intent" => {
                let p: PreparedPair = serde_json::from_value(r.body.clone())?;
                let i = p.intent;
                ledger.register(p, mode)?;
                if i.kind.is_buy() {
                    if i.kind == IntentKind::Entry {
                        engine.restore_claim(i.key);
                    } else {
                        engine.restore_entry_retry(&i, true);
                    }
                    engine.inflight += 1;
                    for (v, l) in i.legs.iter().enumerate() {
                        if let Some(l) = l {
                            engine.reserved[v] += l.cash_reserved;
                        }
                    }
                } else if let Some(h) = engine.held.iter_mut().find(|h| h.key == i.key) {
                    h.leased = true;
                    h.exit_attempt = h.exit_attempt.max(i.attempt);
                    // Monotonic timestamps from a previous host boot are not reusable.
                    h.last_attempt_ns = 0;
                }
            }
            "claimed_intent" => {
                let i: Intent = serde_json::from_value(r.body.clone())?;
                if i.kind == IntentKind::Entry {
                    engine.restore_claim(i.key);
                } else if i.kind == IntentKind::EntryRetry {
                    engine.restore_entry_retry(&i, false);
                } else if let Some(h) = engine.held.iter_mut().find(|h| h.key == i.key) {
                    h.exit_attempt = h.exit_attempt.max(i.attempt);
                }
            }
            "verified_fact" => {
                for u in ledger.apply(serde_json::from_value(r.body.clone())?, r.utc_ns)? {
                    broker::apply_update(engine, &u);
                }
            }
            _ => {}
        }
    }
    engine.recovery_paused = !ledger.unresolved_hashes().is_empty();
    Ok(ledger)
}

/// Do not replace cash with a snapshot started before a concurrent order/update.
/// Conservatively retain the earlier balance if the worker raced a trade.
pub fn accept_balance(
    engine: &mut Engine,
    expected_generation: u64,
    actual_generation: u64,
    cash: [u64; 2],
    sampled_ns: u64,
    now: u64,
) -> bool {
    if expected_generation != actual_generation
        || engine.inflight != 0
        || engine.held.iter().any(|h| h.leased)
        || now.saturating_sub(sampled_ns) > engine.config.balance_age_seconds * UNIT
    {
        return false;
    }
    engine.cash = cash;
    engine.balance_ns = sampled_ns;
    true
}

pub fn persist_update(dir: &std::path::Path, u: &Update) -> Result<()> {
    if let Update::Accounting(a) = u {
        crate::telemetry::atomic_json(&dir.join("pairs").join(format!("{}.json", a.key)), a)?;
    }
    if let Some(notice) = exit_failure_notice(u) {
        // Runs only on execution-projection, after the order path and ledger update.
        crate::telemetry::atomic_json(
            &dir.join("runtime-notices")
                .join(format!("{}.json", notice.id)),
            &notice,
        )?;
    }
    Ok(())
}

pub fn exit_failure_notice(u: &Update) -> Option<crate::notify::Notice> {
    let Update::ExitTerminal { intent, sold } = u else {
        return None;
    };
    let lines: Vec<_> = intent
        .legs
        .iter()
        .enumerate()
        .filter_map(|(vi, l)| {
            let l = l.as_ref()?;
            let unsold = l.quantity.saturating_sub(sold[vi]);
            (unsold > 0).then(|| {
                format!(
                    "{}：委托卖出 {} 份，确认成交 {} 份，本次未卖出 {} 份。",
                    l.venue.name(),
                    Fixed(l.quantity),
                    Fixed(sold[vi]),
                    Fixed(unsold)
                )
            })
        })
        .collect();
    if lines.is_empty() {
        return None;
    }
    Some(crate::notify::Notice {
        id: format!("live-runtime-fault-exit-{}", intent.id()),
        title: "套利卖出未完成｜已暂停新增买入".into(),
        content: format!(
            "场次：{}\n{}\n已按策略只发送一次，不自动补卖。剩余持仓仍计入账目；请核查交易所订单。",
            intent.key.window,
            lines.join("\n")
        ),
        priority: 3,
    })
}
