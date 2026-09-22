//! Read-only metadata settlement observer. Never submits orders or redeems funds.
use anyhow::Result;
use hold_arb::{config::Config, reconcile, telemetry, types::*};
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
    hold_arb::read_budget::init(&c.ipc_dir)?;
    let key = std::env::var("PREDICT_API_KEY").unwrap_or_default();
    let client = hold_arb::venues::http()?;
    let health = hold_arb::task_health::TaskHealth::new();
    health.heartbeat(c.namespace(), "recond")?;
    let mut cursor = 0usize;
    loop {
        health.begin();
        let result = tokio::time::timeout(std::time::Duration::from_secs(45), async {
        let mut failures = 0usize;
        let dir = c.data_dir.join("markets");
        let mut checked = 0;
        let mut final_count = 0;
        if dir.exists() {
            let mut paths = std::fs::read_dir(&dir)?.map(|e|e.map(|e|e.path())).collect::<std::io::Result<Vec<_>>>()?;
            paths.sort();
            let count=paths.len();
            for n in 0..count.min(16) {
                let p = paths[(cursor+n)%count].clone();
                if p.extension().and_then(|x| x.to_str()) != Some("json") {
                    continue;
                }
                let m: Market = serde_json::from_slice(&std::fs::read(&p)?)?;
                if utc_ns() / UNIT < m.end {
                    continue;
                }
                let target = c.namespace().join("resolutions").join(format!(
                    "{}-{}.json",
                    m.venue.name(),
                    m.window
                ));
                if target.exists() {
                    continue;
                }
                if m.venue == Venue::Predict { hold_arb::read_budget::acquire().await; }
                let req = match m.venue {
                    Venue::Predict => client
                        .get(format!("https://api.predict.fun/v1/categories/{}", m.slug))
                        .header("x-api-key", &key),
                    Venue::Poly => client.get(format!(
                        "https://gamma-api.polymarket.com/markets/slug/{}",
                        m.slug
                    )),
                };
                if let Ok(r) = req.send().await
                    && r.status().is_success()
                    && let Ok(v) = r.json::<serde_json::Value>().await
                {
                    let v = if m.venue == Venue::Predict {
                        &v["data"]
                    } else {
                        &v
                    };
                    if let Ok(Some(result)) = reconcile::resolution(m.venue, v) {
                        telemetry::atomic_json(
                            &target,
                            &serde_json::json!({"market":m.market_id,"venue":m.venue,"window":m.window,"observed_ns":utc_ns(),"resolution":result,"cash_confirmed":false}),
                        )?;
                        final_count += 1;
                    }
                }
                else { failures += 1; }
                health.progress();
                checked += 1;
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
            cursor = if count==0 {0} else {(cursor+16)%count};
        }
        let balances = hold_arb::balances::snapshot(&client, &c.accounts).await;
        telemetry::atomic_json(&c.namespace().join("balances.json"), &balances)?;
        telemetry::atomic_json(&c.namespace().join("recond-progress.json"), &serde_json::json!({"checked":checked,"final_resolutions":final_count,"query_failures":failures,"utc_ns":utc_ns()}))?;
        Ok::<_,anyhow::Error>(failures == 0 && balances.iter().all(|b| b.cash.is_some()))
        }).await;
        health.finish(matches!(result, Ok(Ok(true))));
        if once {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    }
    Ok(())
}
