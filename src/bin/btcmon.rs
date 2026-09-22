//! Low-priority, read-only reference-price worker. No trading clients or private keys.
use anyhow::{Result, ensure};
use futures_util::{SinkExt, StreamExt};
use hold_arb::{
    monitor::btc::{self, Point, WindowPrice, Windows},
    types::utc_ns,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeSet, HashMap},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::RwLock;
use tokio_tungstenite::{connect_async, tungstenite::Message};

type Live = Arc<RwLock<[Option<Point>; 2]>>;
fn now_ms() -> u64 {
    utc_ns() / 1_000_000
}
fn atomic(path: &Path, value: &impl serde::Serialize) -> Result<()> {
    let next = path.with_extension("next");
    std::fs::write(&next, serde_json::to_vec(value)?)?;
    std::fs::rename(next, path)?;
    Ok(())
}
async fn stream(vi: usize, live: Live) {
    loop {
        let result: Result<()> = async {
            let url = if vi == 0 { "wss://ws.predict.fun/ws" } else { "wss://ws-live-data.polymarket.com" };
            let (mut ws, _) = tokio::time::timeout(Duration::from_secs(10), connect_async(url)).await??;
            let sub = if vi == 0 { json!({"method":"subscribe","requestId":1,"params":["chainlinkAssetPriceUpdate/1"]}) }
                else { json!({"action":"subscribe","subscriptions":[{"topic":"crypto_prices_chainlink","type":"*","filters":"{\"symbol\":\"btc/usd\"}"}]}) };
            ws.send(Message::Text(sub.to_string().into())).await?;
            let mut tick = tokio::time::interval(Duration::from_secs(5));
            let mut last = now_ms();
            loop {
                tokio::select! {
                    _ = tick.tick() => {
                        ensure!(now_ms().saturating_sub(last) < 20000, "price feed stale");
                        if vi == 1 { ws.send(Message::Text("PING".into())).await?; }
                    }
                    msg = ws.next() => {
                        match msg.ok_or_else(|| anyhow::anyhow!("closed"))?? {
                            Message::Text(t) => {
                                let Ok(v) = serde_json::from_str::<Value>(&t) else { continue };
                                if vi == 0 && v["topic"] == "heartbeat" {
                                    ws.send(Message::Text(json!({"method":"heartbeat","data":v["data"]}).to_string().into())).await?;
                                }
                                ensure!(v["success"] != false, "subscription rejected");
                                if let Some(p) = btc::point(vi, &v, now_ms()) {
                                    let mut state = live.write().await;
                                    if state[vi].as_ref().is_none_or(|old| p.source_ms >= old.source_ms) {
                                        last = p.received_ms;
                                        state[vi] = Some(p);
                                    }
                                }
                            }
                            Message::Ping(p) => ws.send(Message::Pong(p)).await?,
                            Message::Close(_) => anyhow::bail!("closed"),
                            _ => {}
                        }
                    }
                }
            }
        }.await;
        if result.is_err() {
            eprintln!(
                "{} BTC reference feed reconnecting",
                if vi == 0 { "Predict" } else { "Poly" }
            );
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}
fn iso(s: u64) -> String {
    chrono::DateTime::from_timestamp(s as i64, 0)
        .unwrap()
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}
async fn metadata(
    http: &reqwest::Client,
    key: &str,
    vi: usize,
    window: u64,
) -> Result<WindowPrice> {
    let slug = format!("btc-updown-5m-{window}");
    if vi == 0 {
        let v: Value = http
            .get(format!("https://api.predict.fun/v1/categories/{slug}"))
            .header("x-api-key", key)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(v["data"]["slug"] == slug, "wrong Predict window");
        return Ok(btc::predict(&v));
    }
    let v: Value = http
        .get(format!(
            "https://gamma-api.polymarket.com/events/slug/{slug}"
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    ensure!(v["slug"] == slug, "wrong Poly window");
    let mut p = btc::poly(&v);
    if p.target.is_none() && now_ms() / 1000 < window + 300 {
        // Website reference endpoint supplies the opening target before Gamma publishes it.
        let data: Value = http
            .get("https://polymarket.com/api/crypto/crypto-price")
            .query(&[
                ("symbol", "BTC".to_owned()),
                ("eventStartTime", iso(window)),
                ("endDate", iso(window + 300)),
                ("variant", "fiveminute".to_owned()),
            ])
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        p.target = btc::number(&data["openPrice"]);
        // Never label a rolling closePrice or a local last tick as final settlement.
    }
    Ok(p)
}
async fn history(root: PathBuf, output: PathBuf, key: String) -> Result<()> {
    let http = reqwest::Client::builder()
        .user_agent("hold-arb-monitor/1.0")
        .timeout(Duration::from_secs(8))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let cache = output.join("btc-windows.json");
    let mut prices: Windows = std::fs::read(&cache)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default();
    let mut due = HashMap::<(u64, usize), u64>::new();
    let mut windows = BTreeSet::new();
    let mut scanned = 0;
    loop {
        let now = now_ms() / 1000;
        let current = now / 300 * 300;
        if now.saturating_sub(scanned) >= 10 {
            if let Ok(entries) = std::fs::read_dir(root.join("live/pairs")) {
                for entry in entries.flatten() {
                    if let Some(s) = entry
                        .file_name()
                        .to_str()
                        .and_then(|s| s.split('-').next())
                        .and_then(|s| s.parse::<u64>().ok())
                        && s > 1_700_000_000
                        && s % 300 == 0
                    {
                        windows.insert(s);
                    }
                }
            }
            scanned = now;
        }
        // Track only traded history plus the current window; don't grow idle history indefinitely.
        let candidates = windows.iter().copied().chain([current]);
        let mut jobs = Vec::new();
        for w in candidates {
            for vi in 0..2 {
                let old = prices.get(&w).map(|p| &p[vi]);
                if old.is_some_and(|p| {
                    p.target.is_some() && (p.final_price.is_some() || now < w + 300)
                }) {
                    continue;
                }
                let at = *due.get(&(w, vi)).unwrap_or(&0);
                if at <= now {
                    jobs.push((
                        if w == current { 0 } else { 1 },
                        at,
                        std::cmp::Reverse(w),
                        vi,
                    ));
                }
            }
        }
        jobs.sort();
        // At most one REST request chain at a time, independent from websocket and trading.
        if let Some((_, _, std::cmp::Reverse(w), vi)) = jobs.first().copied() {
            due.insert((w, vi), now + if now < w + 1200 { 10 } else { 300 });
            match metadata(&http, &key, vi, w).await {
                Ok(new) => {
                    let old = &mut prices.entry(w).or_default()[vi];
                    if new.target.is_some() {
                        old.target = new.target;
                    }
                    if new.final_price.is_some() && now >= w + 300 {
                        old.final_price = new.final_price;
                    }
                    old.source = new.source;
                    // Keep recent untraded windows for restart continuity, plus all traded windows.
                    prices.retain(|k, _| windows.contains(k) || k.saturating_add(3600) >= now);
                    atomic(&cache, &prices)?;
                }
                Err(_) => eprintln!("BTC reference metadata unavailable: venue={vi} window={w}"),
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    hold_arb::scheduling::background();
    let args: Vec<String> = std::env::args().collect();
    let root = PathBuf::from(
        args.get(1)
            .map(String::as_str)
            .unwrap_or("/var/lib/hold-arb"),
    );
    let output = root.join("monitor");
    std::fs::create_dir_all(&output)?;
    // Dedicated file contains only the market-data API key, never signing credentials.
    let credentials: Value = serde_json::from_slice(&std::fs::read(
        args.get(2)
            .map(String::as_str)
            .unwrap_or("/etc/holdarb-monitor/predict-api.json"),
    )?)?;
    let key = credentials["api_key"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing market-data key"))?
        .to_owned();
    let live: Live = Arc::new(RwLock::new([None, None]));
    tokio::spawn(stream(0, live.clone()));
    tokio::spawn(stream(1, live.clone()));
    let writer = async {
        loop {
            atomic(&output.join("btc-live.json"), &*live.read().await)?;
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    };
    tokio::try_join!(history(root.clone(), output.clone(), key), writer)?;
    Ok(())
}
