//! Observe authenticated streams without submitting any orders. Public output
//! contains counts only; private event payloads are not written to disk.
use anyhow::Result;
use hold_arb::{
    config::Config,
    private_feed, telemetry,
    types::*,
    venues::{Secrets, Transport, authenticate, http},
};
use std::{path::Path, sync::Arc, time::Duration};
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let c =
        Config::load(Path::new(args.get(1).ok_or_else(|| {
            anyhow::anyhow!("usage: privatecheck CONFIG [seconds]")
        })?))?;
    let seconds = args
        .get(2)
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(30)
        .clamp(15, 120);
    let one = |venue: Venue| {
        let c = c.clone();
        async move {
            let p = if venue == Venue::Predict {
                &c.predict_credentials
            } else {
                &c.poly_credentials
            };
            let s = Arc::new(authenticate(Secrets::load(p, venue)?, venue).await?);
            let t = Transport {
                venue,
                client: http()?,
                secrets: s.clone(),
                host: if venue == Venue::Predict {
                    "https://api.predict.fun"
                } else {
                    "https://clob.polymarket.com"
                }
                .into(),
            };
            let path = if venue == Venue::Predict {
                "/v1/orders"
            } else {
                "/data/orders"
            };
            let orders = t.read_account(path, &[]).await;
            let orders_ok = orders.is_ok();
            // No order body/signature/key is exposed by this diagnostic.
            let rows = orders
                .as_ref()
                .ok()
                .and_then(|v| v["data"].as_array())
                .map(Vec::len);
            let (tx, mut rx) = tokio::sync::mpsc::channel::<private_feed::WalletEvent>(256);
            let drain = tokio::spawn(async move {
                let mut n = 0u64;
                while rx.recv().await.is_some() {
                    n += 1;
                }
                n
            });
            let stream = private_feed::observe(venue, s, Duration::from_secs(seconds), tx).await;
            let drained = drain.await?;
            Ok::<_, anyhow::Error>(
                serde_json::json!({"venue":venue,"orders_endpoint_ok":orders_ok,"first_page_order_count":rows,"private_ws_ok":stream.is_ok(),"observation":stream.ok(),"events_drained":drained,"historical_recovery_verified":false,"orders_submitted":0}),
            )
        }
    };
    let (a, b) = tokio::join!(one(Venue::Predict), one(Venue::Poly));
    let safe = |v, r: Result<serde_json::Value>| {
        r.unwrap_or_else(|_|serde_json::json!({"venue":v,"private_ws_ok":false,"error":"readonly private connectivity check failed","orders_submitted":0}))
    };
    let report = serde_json::json!({"utc_ns":utc_ns(),"seconds":seconds,"venues":[safe(Venue::Predict,a),safe(Venue::Poly,b)],"orders_submitted":0});
    telemetry::atomic_json(&c.namespace().join("privatecheck.json"), &report)?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
