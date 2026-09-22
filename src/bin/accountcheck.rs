//! Read-only startup audit; no order submission or approval methods are called.
use anyhow::Result;
use hold_arb::{
    account_checks,
    config::Config,
    telemetry,
    types::*,
    venues::{Secrets, authenticate},
};
use std::{path::Path, sync::Arc};
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let c = Config::load(Path::new(
        args.get(1)
            .ok_or_else(|| anyhow::anyhow!("usage: accountcheck CONFIG"))?,
    ))?;
    let now = utc_ns() / UNIT / 300 * 300;
    let mut result = Vec::new();
    for venue in [Venue::Predict, Venue::Poly] {
        let mut markets = Vec::new();
        for window in [now, now + 300] {
            let p = c
                .data_dir
                .join("markets")
                .join(format!("{}-{window}.json", venue.name()));
            if let Ok(b) = std::fs::read(p) {
                markets.push(serde_json::from_slice::<Market>(&b)?);
            }
        }
        let private = if venue == Venue::Predict {
            &c.predict_credentials
        } else {
            &c.poly_credentials
        };
        let r = async {
            let s = authenticate(Secrets::load(private, venue)?, venue).await?;
            account_checks::check(Arc::new(s), venue, &markets).await
        }
        .await;
        result.push(match r { Ok(v)=>v, Err(_)=>serde_json::json!({"venue":venue,"account_checks_passed":false,"live_ready":false,"error":"read-only account checks failed; no credentials logged","orders_submitted":0}) });
    }
    let report = serde_json::json!({"utc_ns":utc_ns(),"venues":result,"live_ready":false});
    telemetry::atomic_json(&c.namespace().join("accountcheck.json"), &report)?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
