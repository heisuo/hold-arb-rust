//! Recheck accepted fill anchors until the RPC reports their block finalized.
//! A changed canonical block invalidates accounting and latches a fatal pause.
//! Missing/unavailable RPC evidence is an error, never a fabricated reversal.
use crate::{account_checks::Rpc, broker::Broker, coordinator::Fact, journal::Record, types::*};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::atomic::Ordering,
};
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Anchor {
    pub venue: Venue,
    pub transaction: String,
    pub block: u64,
    pub block_hash: String,
}
fn hex(v: &Value) -> Result<u64> {
    Ok(u64::from_str_radix(
        v.as_str()
            .ok_or_else(|| anyhow::anyhow!("RPC quantity absent"))?
            .trim_start_matches("0x"),
        16,
    )?)
}
pub fn validate(a: &Anchor, receipt: &Value, block: &Value, head: u64) -> Result<()> {
    ensure!(receipt["status"] == "0x1", "receipt absent or failed");
    ensure!(
        receipt["transactionHash"]
            .as_str()
            .is_some_and(|s| s.eq_ignore_ascii_case(&a.transaction)),
        "receipt transaction changed"
    );
    ensure!(
        hex(&receipt["blockNumber"])? == a.block && head >= a.block + 2,
        "not three confirmations"
    );
    ensure!(
        receipt["blockHash"] == a.block_hash && block["hash"] == a.block_hash,
        "noncanonical fill anchor"
    );
    Ok(())
}
pub async fn anchor(rpc: &Rpc, venue: Venue, tx: &str) -> Result<Anchor> {
    Ok(anchored_receipt(rpc, venue, tx).await?.0)
}
/// Fetch the receipt once so allocation and canonical proof use identical data.
pub async fn anchored_receipt(rpc: &Rpc, venue: Venue, tx: &str) -> Result<(Anchor, Value)> {
    ensure!(
        tx.len() == 66 && tx.starts_with("0x") && tx[2..].bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid transaction"
    );
    let receipt = rpc.query("eth_getTransactionReceipt", json!([tx])).await?;
    let block = hex(&receipt["blockNumber"])?;
    let hash = receipt["blockHash"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("receipt block absent"))?
        .to_owned();
    let canonical = rpc
        .query(
            "eth_getBlockByNumber",
            json!([format!("0x{block:x}"), false]),
        )
        .await?;
    let head = hex(&rpc.query("eth_blockNumber", json!([])).await?)?;
    let a = Anchor {
        venue,
        transaction: tx.into(),
        block,
        block_hash: hash,
    };
    validate(&a, &receipt, &canonical, head)?;
    Ok((a, receipt))
}
struct Watched {
    anchor: Anchor,
    orders: HashSet<String>,
    next: u64,
}
pub fn start(
    c: &crate::config::Config,
    broker: Broker,
    records: &[Record],
) -> Result<crossbeam_channel::Sender<(String, Anchor)>> {
    let (tx, rx) = crossbeam_channel::bounded::<(String, Anchor)>(1024);
    let initial = records
        .iter()
        .filter(|r| r.kind == "verified_fact")
        .filter_map(|r| serde_json::from_value::<Fact>(r.body.clone()).ok())
        .filter_map(|f| {
            if let Fact::Fill(f) = f {
                f.anchor.map(|a| (f.order_hash, *a))
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    let health = crate::task_health::TaskHealth::new();
    health.heartbeat(c.namespace(), "live-chain-audit")?;
    std::thread::Builder::new()
        .name("live-chain-audit".into())
        .spawn(move || {
            crate::scheduling::background();
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("chain audit runtime");
            let mut watched: HashMap<(Venue, String), Watched> = HashMap::new();
            let add = |map: &mut HashMap<(Venue, String), Watched>, (hash, a): (String, Anchor)| {
                let w = map
                    .entry((a.venue, a.transaction.clone()))
                    .or_insert_with(|| Watched {
                        anchor: a.clone(),
                        orders: HashSet::new(),
                        next: 0,
                    });
                if w.anchor != a {
                    broker.failed.store(true, Ordering::Release);
                }
                w.orders.insert(hash);
            };
            for a in initial {
                add(&mut watched, a);
            }
            loop {
                for a in rx.try_iter().take(64) {
                    add(&mut watched, a);
                }
                let key = watched
                    .iter()
                    .filter(|(_, w)| w.next <= mono_ns())
                    .min_by_key(|(_, w)| w.next)
                    .map(|(k, _)| k.clone());
                if let Some(key) = key {
                    health.begin();
                    let w = watched.get_mut(&key).expect("selected anchor");
                    let result = rt.block_on(async {
                        let rpc = Rpc::new(w.anchor.venue).await?;
                        let canonical = rpc
                            .query(
                                "eth_getBlockByNumber",
                                json!([format!("0x{:x}", w.anchor.block), false]),
                            )
                            .await?;
                        let hash = canonical["hash"]
                            .as_str()
                            .ok_or_else(|| anyhow::anyhow!("canonical block absent"))?;
                        if hash != w.anchor.block_hash {
                            return Ok::<_, anyhow::Error>(2u8);
                        }
                        let receipt = rpc
                            .query("eth_getTransactionReceipt", json!([w.anchor.transaction]))
                            .await?;
                        let head = hex(&rpc.query("eth_blockNumber", json!([])).await?)?;
                        validate(&w.anchor, &receipt, &canonical, head)?;
                        let finalized = rpc
                            .query("eth_getBlockByNumber", json!(["finalized", false]))
                            .await?;
                        Ok(u8::from(hex(&finalized["number"])? >= w.anchor.block))
                    });
                    health.finish(result.is_ok());
                    match result {
                        Ok(2) => {
                            broker.failed.store(true, Ordering::Release);
                            for hash in &w.orders {
                                let _ = broker.fact(
                                    Fact::Invalidated {
                                        hash: hash.clone(),
                                        reason: "成交所在区块已不在主链，盈亏暂停确认，需人工核查"
                                            .into(),
                                    },
                                    utc_ns(),
                                );
                            }
                            watched.remove(&key);
                        }
                        Ok(1) => {
                            watched.remove(&key);
                        }
                        _ => w.next = mono_ns() + 30 * UNIT,
                    }
                }
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        })?;
    Ok(tx)
}
