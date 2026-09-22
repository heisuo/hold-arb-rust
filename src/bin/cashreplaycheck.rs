//! Read-only REST/receipt recovery into an isolated ledger. No order submission,
//! broker actor, journal append, reconciliation publication or financial state writes.
use anyhow::Result;
use hold_arb::{
    broker,
    config::Config,
    coordinator::Fact,
    execution::PreparedPair,
    journal, live, live_recovery, live_state,
    order_recovery::{self, ExpectedOrder},
    strategy::Engine,
    types::*,
    venues,
};
use serde_json::json;
use std::{path::Path, sync::Arc};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let path = std::env::args()
        .nth(1)
        .ok_or_else(|| anyhow::anyhow!("CONFIG required"))?;
    let c = Config::load(Path::new(&path))?;
    hold_arb::read_budget::init(&c.ipc_dir)?;
    let records = journal::recover(&c.namespace().join("intent.wal"), false)?;
    let recovery = broker::recover(&records, &c.mode)?;
    let mut engine = Engine::new(c.strategy.clone());
    for key in &recovery.claims {
        if !engine.windows.contains_key(&key.window) {
            engine.add_window(live::load_markets(&c.data_dir, key.window)?)?;
        }
    }
    let mut ledger = live_state::restore(&mut engine, &records, &c.mode)?;
    let unresolved = ledger.unresolved_hashes();
    let mut recovered = Vec::new();
    for v in [Venue::Predict, Venue::Poly] {
        let s = Arc::new(
            venues::authenticate(
                venues::Secrets::load(&live::account_paths(&c)[v.index()], v)?,
                v,
            )
            .await?,
        );
        let t = venues::Transport {
            venue: v,
            client: venues::http()?,
            secrets: s.clone(),
            host: if v == Venue::Predict {
                "https://api.predict.fun"
            } else {
                "https://clob.polymarket.com"
            }
            .into(),
        };
        for r in records.iter().filter(|r| r.kind == "durable_intent") {
            let p: PreparedPair = serde_json::from_value(r.body.clone())?;
            let Some(o) = &p.orders[v.index()] else {
                continue;
            };
            if !unresolved.contains(&o.hash) {
                continue;
            }
            let m = live::load_markets(&c.data_dir, o.intent.key.window)?;
            let account = format!("{:#x}", s.account);
            let expected = ExpectedOrder {
                hash: &o.hash,
                account: &account,
                token: &m[v.index()].tokens[o.leg.outcome],
                sell: o.intent.kind != IntentKind::Entry,
                requested: o.original_quantity()?,
                cash_budget: o.buy_budget()?,
            };
            let facts = if v == Venue::Predict {
                let status = order_recovery::query(&t, &expected).await?;
                let mut facts = order_recovery::predict_matches(&t, &expected, &m[0]).await?;
                facts.push(status);
                facts
            } else {
                live_recovery::poly_matches(&t, &expected, &m[1]).await?
            };
            for fact in facts {
                for update in ledger.apply(fact.clone(), utc_ns())? {
                    broker::apply_update(&mut engine, &update);
                }
                recovered.push(fact);
            }
        }
    }
    let mut resolutions = Vec::new();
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
            let fact = Fact::Resolution {
                key,
                venue: v,
                payout: r.payouts[key.direction.outcomes()[v.index()]],
            };
            for update in ledger.apply(fact.clone(), utc_ns())? {
                broker::apply_update(&mut engine, &update);
            }
            resolutions.push(fact);
        }
    }
    let accounts: Vec<_> = ledger.accounts.values().map(|a| json!({"key": a.key,
        "cost": a.cash_cost.map(Fixed), "sale_net": a.sale_net.map(Fixed),
        "pnl_nano": a.pnl(), "integrity_error": a.integrity_error, "completed": a.completed_ns.is_some()})).collect();
    println!(
        "{}",
        json!({"read_only":true,"orders_submitted":0,"persistent_state_modified":false,
        "unresolved_orders":ledger.unresolved_hashes().len(),"fatal_pause":engine.paused,
        "exposure_pause":engine.exposure_paused(),"accounts":accounts,"recovered_facts":recovered,
        "saved_resolutions":resolutions})
    );
    Ok(())
}
