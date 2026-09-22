//! Read-only journal + saved settlement replay. No secrets, network or state writes.
use anyhow::Result;
use hold_arb::{
    broker, config::Config, coordinator::Fact, journal, live, live_state, strategy::Engine,
    types::*,
};
use std::path::Path;

fn main() -> Result<()> {
    let path = std::env::args()
        .nth(1)
        .ok_or_else(|| anyhow::anyhow!("CONFIG required"))?;
    let c = Config::load(Path::new(&path))?;
    let records = journal::recover(&c.namespace().join("intent.wal"), false)?;
    let recovery = broker::recover(&records, &c.mode)?;
    let mut engine = Engine::new(c.strategy.clone());
    for key in &recovery.claims {
        if !engine.windows.contains_key(&key.window) {
            engine.add_window(live::load_markets(&c.data_dir, key.window)?)?;
        }
    }
    let mut ledger = live_state::restore(&mut engine, &records, &c.mode)?;
    let mut resolutions_applied = 0;
    for key in ledger.accounts.keys().copied().collect::<Vec<_>>() {
        for v in [Venue::Predict, Venue::Poly] {
            let p =
                c.namespace()
                    .join("resolutions")
                    .join(format!("{}-{}.json", v.name(), key.window));
            if !p.exists() {
                continue;
            }
            let data: serde_json::Value = serde_json::from_slice(&std::fs::read(p)?)?;
            let r: hold_arb::reconcile::Resolution =
                serde_json::from_value(data["resolution"].clone())?;
            if !r.confirmed {
                continue;
            }
            for u in ledger.apply(
                Fact::Resolution {
                    key,
                    venue: v,
                    payout: r.payouts[key.direction.outcomes()[v.index()]],
                },
                utc_ns(),
            )? {
                broker::apply_update(&mut engine, &u);
            }
            resolutions_applied += 1;
        }
    }
    let accounts: Vec<_> = ledger.accounts.values().map(|a| serde_json::json!({
        "key":a.key,"cost":a.cash_cost.map(Fixed),"sale_net":a.sale_net.map(Fixed),
        "pnl_nano":a.pnl(),"integrity_error":a.integrity_error,"completed":a.completed_ns.is_some()
    })).collect();
    println!(
        "{}",
        serde_json::json!({"read_only":true,"orders_submitted":0,"persistent_state_modified":false,
        "records":records.len(),"unresolved_orders":ledger.unresolved_hashes().len(),
        "fatal_pause":engine.paused,"exposure_pause":engine.exposure_paused(),
        "settlement_only":c.strategy.settlement_only,
        "retry_missing_entry":c.strategy.retry_missing_entry,
        "waiting_entry_pairs":engine.waiting_entry_count(),
        "held":engine.held.iter().filter(|h|h.remaining != [0;2]).map(|h|serde_json::json!({
            "key":h.key,"remaining":h.remaining.map(Fixed),"emergency":h.emergency,
            "policy":h.policy,"exit_attempt":h.exit_attempt})).collect::<Vec<_>>(),
        "saved_resolutions_applied_in_memory":resolutions_applied,"accounts":accounts})
    );
    Ok(())
}
