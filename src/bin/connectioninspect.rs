//! GET-only runtime/connection ownership diagnostic. No order or authentication submission.
use anyhow::Result;
use hold_arb::{config::Config, venues};
use serde_json::{Value, json};
use std::{path::Path, time::Instant};
fn sample(
    rt: &tokio::runtime::Runtime,
    client: &reqwest::Client,
    url: &str,
    key: Option<&str>,
) -> Value {
    let start = Instant::now();
    let result = rt.block_on(async {
        let mut r = client.get(url);
        if let Some(k) = key {
            hold_arb::read_budget::acquire().await;
            r = r.header("x-api-key", k);
        }
        let response = r.send().await?.error_for_status()?;
        let version = format!("{:?}", response.version());
        let len = response.bytes().await?.len();
        Ok::<_, reqwest::Error>((version, len))
    });
    match result {
        Ok((version, len)) => {
            json!({"ok":true,"elapsed_ms":start.elapsed().as_millis(),"protocol":version,"response_bytes":len})
        }
        Err(e) => {
            json!({"ok":false,"elapsed_ms":start.elapsed().as_millis(),"timeout":e.is_timeout(),"connect_error":e.is_connect(),"error":format!("{:#}",anyhow::Error::new(e))})
        }
    }
}
fn main() -> Result<()> {
    let path = std::env::args()
        .nth(1)
        .ok_or_else(|| anyhow::anyhow!("CONFIG required"))?;
    let c = Config::load(Path::new(&path))?;
    hold_arb::read_budget::init(&c.ipc_dir)?;
    let secret: Value = serde_json::from_slice(&std::fs::read(&c.predict_credentials)?)?;
    let key = secret.get("predict").unwrap_or(&secret)["api_key"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("API key absent"))?;
    let mut report = Vec::new();
    for (venue, url, key) in [
        (
            "predict",
            "https://api.predict.fun/v1/auth/message",
            Some(key),
        ),
        ("poly", "https://clob.polymarket.com/time", None),
    ] {
        let owner = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let other = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let client = venues::http()?;
        let warm = sample(&owner, &client, url, key);
        let suspended = sample(&other, &client, url, key);
        let fresh = sample(&other, &venues::http()?, url, key);
        let resumed = sample(&owner, &client, url, key);
        let active_owner = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let active_client = venues::http()?;
        let active_warm = sample(&active_owner, &active_client, url, key);
        let active_reuse = sample(&other, &active_client, url, key);
        report.push(json!({"venue":venue,"warm":warm,"owner_not_driven_reuse":suspended,"fresh_client_control":fresh,"resumed_owner":resumed,"background_owner_warm":active_warm,"background_owner_reuse":active_reuse}));
    }
    println!(
        "{}",
        json!({"read_only":true,"orders_submitted":0,"method":"GET","queries":report})
    );
    Ok(())
}
