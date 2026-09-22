//! Independent read-only queries for durable orders. Never publishes recovery facts.
use anyhow::Result;
use hold_arb::{config::Config, execution::PreparedPair, journal, types::*, venues};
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
    let mut report = Vec::new();
    for (v, path) in [Venue::Predict, Venue::Poly]
        .into_iter()
        .zip(hold_arb::live::account_paths(&c))
    {
        let s = Arc::new(venues::authenticate(venues::Secrets::load(&path, v)?, v).await?);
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
        for r in records
            .iter()
            .filter(|r| r.kind == "durable_intent")
            .rev()
            .take(10)
        {
            let p: PreparedPair = serde_json::from_value(r.body.clone())?;
            let Some(o) = &p.orders[v.index()] else {
                continue;
            };
            let started = mono_ns();
            let status = match t.query_order(&o.hash).await {
                Ok(x) => json!({"response":x}),
                Err(e) => json!({"error":format!("{e:#}")}),
            };
            let elapsed = (mono_ns() - started) / 1_000_000;
            let m = hold_arb::live::load_markets(&c.data_dir, o.intent.key.window)?;
            let (endpoint, query) = if v == Venue::Predict {
                (
                    "/v1/orders/matches",
                    vec![
                        ("first", "100".into()),
                        ("marketId", m[v.index()].market_id.clone()),
                        ("signerAddress", format!("{:#x}", s.account)),
                    ],
                )
            } else {
                (
                    "/data/trades",
                    vec![("asset_id", m[v.index()].tokens[o.leg.outcome].clone())],
                )
            };
            let trades = match t.read_account(endpoint, &query).await {
                Ok(x) => json!({"response":x}),
                Err(e) => json!({"error":format!("{e:#}")}),
            };
            report.push(json!({"venue":v,"hash":o.hash,"status_query_ms":elapsed,"status":status,"trades":trades}));
        }
    }
    println!(
        "{}",
        json!({"utc_ns":utc_ns(),"read_only":true,"orders_submitted":0,"queries":report})
    );
    Ok(())
}
