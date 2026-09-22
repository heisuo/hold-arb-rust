//! Low-priority authenticated recovery actor. All transport is read-only here.
use crate::{
    broker::Broker,
    coordinator::{Fact, Update},
    execution::PreparedPair,
    live::Background,
    order_recovery::{self, ExpectedOrder},
    session::Session,
    types::*,
    venues::Transport,
};
use anyhow::{Result, ensure};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

pub fn start(
    c: crate::config::Config,
    broker: Broker,
    transports: [Arc<Session>; 2],
    records: Vec<crate::journal::Record>,
    rx: crossbeam_channel::Receiver<Background>,
) -> Result<()> {
    let anchors = crate::chain_watch::start(&c, broker.clone(), &records)?;
    std::thread::Builder::new()
        .name("live-reconciliation".into())
        .spawn(move || {
            crate::scheduling::background();
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("recovery runtime");
            let result = rt.block_on(run(c, broker.clone(), transports, records, rx, anchors));
            if result.is_err() {
                broker
                    .failed
                    .store(true, std::sync::atomic::Ordering::Release);
            }
        })?;
    Ok(())
}
async fn run(
    c: crate::config::Config,
    broker: Broker,
    t: [Arc<Session>; 2],
    records: Vec<crate::journal::Record>,
    rx: crossbeam_channel::Receiver<Background>,
    anchors: crossbeam_channel::Sender<(String, crate::chain_watch::Anchor)>,
) -> Result<()> {
    let recovery = crate::broker::recover(&records, &c.mode)?;
    let unresolved: HashSet<_> = recovery.ledger.unresolved_hashes().into_iter().collect();
    let mut pending: HashMap<String, PreparedPair> = HashMap::new();
    let mut known = HashMap::new();
    let mut late_checks = HashSet::new();
    let mut accounts = recovery.ledger.accounts;
    for r in records.iter().filter(|r| r.kind == "durable_intent") {
        let p: PreparedPair = serde_json::from_value(r.body.clone())?;
        for o in p.orders.iter().flatten() {
            known.insert(o.hash.clone(), o.clone());
        }
        if p.orders
            .iter()
            .flatten()
            .any(|o| unresolved.contains(&o.hash))
        {
            pending.insert(p.intent.id(), p);
        }
    }
    let (wx, mut wr) = tokio::sync::mpsc::channel(512);
    for transport in &t {
        let v = transport.venue;
        let session = transport.clone();
        let tx = wx.clone();
        tokio::spawn(async move {
            loop {
                let _ = crate::private_feed::observe(
                    v,
                    session.current().secrets.clone(),
                    std::time::Duration::from_secs(60),
                    tx.clone(),
                )
                .await;
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
        });
    }
    let health = crate::task_health::TaskHealth::new();
    let diagnostics = crate::telemetry::Telemetry::start(&c.namespace().join("order-diagnostics"))?;
    health.heartbeat(c.namespace(), "live-reconciliation")?;
    let mut next: HashMap<String, u64> = HashMap::new();
    let mut resolved = HashSet::new();
    let mut sent_facts = HashSet::new();
    loop {
        for event in rx.try_iter().take(64) {
            match event {
                Background::Prepared(p) => {
                    for o in p.orders.iter().flatten() {
                        known.insert(o.hash.clone(), o.clone());
                    }
                    pending.insert(p.intent.id(), *p);
                }
                Background::Update(
                    Update::EntryTerminal { intent, .. } | Update::ExitTerminal { intent, .. },
                ) => {
                    pending.remove(&intent.id());
                }
                Background::Update(Update::Accounting(a)) => {
                    accounts.insert(a.key, a);
                }
                Background::Observation(o) => {
                    next.insert(o.hash, 0);
                }
                _ => {}
            }
        }
        // Private updates accelerate a hash-directed recovery, never infer a fill from a quote.
        for _ in 0..64 {
            let Ok(e) = wr.try_recv() else {
                break;
            };
            if e.venue == Venue::Predict
                && e.data["walletAddress"].as_str().is_some_and(|a| {
                    a.eq_ignore_ascii_case(&format!("{:#x}", t[0].current().secrets.account))
                })
                && e.data["orderHash"]
                    .as_str()
                    .is_some_and(|h| known.contains_key(h))
                && let Some(detail) = crate::wallet_events::failure_detail(&e.data)
            {
                diagnostics.event("predict", "ORDER_FAILURE_DETAIL", 3, detail);
            }
            for hash in crate::private_feed::order_hashes(&e) {
                if let Some(o) = known.get(&hash) {
                    next.insert(hash.clone(), 0);
                    if !pending.contains_key(&o.intent.id()) {
                        late_checks.insert(hash);
                    }
                }
            }
            if e.venue == Venue::Predict
                // Success payload quantities may be rounded decimals. Use the
                // hash above as a wake-up hint, then REST + canonical receipt
                // for both exact fill and terminal status.
                && e.data["type"] != "orderTransactionSuccess"
                && let Ok(facts) = crate::wallet_events::predict(
                    &e.data,
                    &format!("{:#x}", t[0].current().secrets.account),
                    e.received_ns,
                )
            {
                for f in facts {
                    let known = match &f {
                        Fact::Status { hash, .. } => hash,
                        // Wallet success is a wake-up hint; canonical receipt
                        // evidence is collected through the REST recovery path.
                        Fact::Fill(_) => continue,
                        _ => continue,
                    };
                    if pending
                        .values()
                        .flat_map(|p| p.orders.iter().flatten())
                        .any(|o| &o.hash == known)
                    {
                        publish(&broker, &mut sent_facts, &anchors, f)?;
                    }
                }
            }
        }
        // One due order per pass, paced. Sending uses completely separate runtimes/clients.
        let due = pending
            .values()
            .flat_map(|p| p.orders.iter().flatten())
            .chain(late_checks.iter().filter_map(|hash| known.get(hash)))
            .filter(|o| next.get(&o.hash).copied().unwrap_or(0) <= mono_ns())
            .min_by_key(|o| next.get(&o.hash).copied().unwrap_or(0))
            .cloned();
        if let Some(o) = due {
            next.insert(o.hash.clone(), mono_ns() + 5 * UNIT);
            health.begin();
            let query = async {
                let m = crate::live::load_markets(&c.data_dir, o.intent.key.window)?
                    [o.venue.index()]
                .clone();
                let account = format!("{:#x}", t[o.venue.index()].current().secrets.account);
                let expected = ExpectedOrder {
                    hash: &o.hash,
                    account: &account,
                    token: &m.tokens[o.leg.outcome],
                    sell: o.intent.kind != IntentKind::Entry,
                    requested: o.original_quantity()?,
                    cash_budget: o.buy_budget()?,
                };
                let transport = &t[o.venue.index()].read_transport();
                let facts = if o.venue == Venue::Predict {
                    let status = order_recovery::query(transport, &expected).await?;
                    let mut facts =
                        order_recovery::predict_matches(transport, &expected, &m).await?;
                    facts.push(status);
                    facts
                } else {
                    poly_matches(transport, &expected, &m).await?
                };
                for f in facts {
                    publish(&broker, &mut sent_facts, &anchors, f)?;
                }
                Ok::<_, anyhow::Error>(())
            };
            let result = tokio::time::timeout(std::time::Duration::from_secs(20), query).await;
            health.finish(matches!(result, Ok(Ok(()))));
            if matches!(result, Ok(Ok(()))) {
                late_checks.remove(&o.hash);
            } else {
                // Per-order evidence cannot be hidden by another order's success.
                // Read-only reconciliation thread; logging never blocks senders.
                let error = match &result {
                    Ok(Err(e)) => e.to_string(),
                    _ => "read-only order recovery exceeded 20 seconds".into(),
                };
                diagnostics.event(
                    "recovery",
                    "ORDER_RECOVERY_FAILED",
                    2,
                    serde_json::json!({"venue":o.venue,"hash":o.hash,"error":error}),
                );
            }
        }
        for key in accounts.keys().copied().collect::<Vec<_>>() {
            if pending.values().any(|p| p.intent.key == key) {
                continue;
            }
            for v in [Venue::Predict, Venue::Poly] {
                if resolved.contains(&(key, v)) {
                    continue;
                }
                let file = c.namespace().join("resolutions").join(format!(
                    "{}-{}.json",
                    v.name(),
                    key.window
                ));
                if let Ok(data) = std::fs::read(file)
                    && let Ok(data) = serde_json::from_slice::<serde_json::Value>(&data)
                    && let Ok(r) = serde_json::from_value::<crate::reconcile::Resolution>(
                        data["resolution"].clone(),
                    )
                    && r.confirmed
                {
                    publish(
                        &broker,
                        &mut sent_facts,
                        &anchors,
                        Fact::Resolution {
                            key,
                            venue: v,
                            payout: r.payouts[key.direction.outcomes()[v.index()]],
                        },
                    )?;
                    resolved.insert((key, v));
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
    }
}
fn publish(
    b: &Broker,
    seen: &mut HashSet<String>,
    anchors: &crossbeam_channel::Sender<(String, crate::chain_watch::Anchor)>,
    f: Fact,
) -> Result<()> {
    let key = serde_json::to_string(&f)?;
    // Timestamp varies by observation; fills deduplicate inside the exact ledger instead.
    if matches!(f, Fact::Fill(_)) || !seen.contains(&key) {
        if let Fact::Fill(f) = &f
            && let Some(a) = &f.anchor
        {
            anchors
                .try_send((f.order_hash.clone(), a.as_ref().clone()))
                .map_err(|_| anyhow::anyhow!("chain audit queue unavailable"))?;
        }
        let retain = !matches!(f, Fact::Fill(_));
        b.fact(f, utc_ns())?;
        if retain {
            seen.insert(key);
        }
    }
    Ok(())
}
pub async fn poly_matches(t: &Transport, e: &ExpectedOrder<'_>, m: &Market) -> Result<Vec<Fact>> {
    let order = t.query_order(e.hash).await?;
    let rest = if order.is_null() {
        None
    } else {
        Some(order_recovery::parse(Venue::Poly, &order, e)?)
    };
    let mut trades = Vec::new();
    if order.is_null() {
        ensure!(
            e.cash_budget.is_some() && !e.sell,
            "missing order; quantity state remains unknown"
        );
        let mut cursor = String::new();
        for page_no in 0..16 {
            let mut query = vec![("asset_id", e.token.to_owned())];
            if !cursor.is_empty() {
                query.push(("next_cursor", cursor.clone()));
            }
            let page = t.read_account("/data/trades", &query).await?;
            let rows = page["data"]
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("missing trade page"))?;
            trades.extend(
                rows.iter()
                    .filter(|r| {
                        r["taker_order_id"]
                            .as_str()
                            .is_some_and(|h| h.eq_ignore_ascii_case(e.hash))
                    })
                    .cloned(),
            );
            let next = page["next_cursor"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("missing trade cursor"))?;
            if next == "LTE=" {
                break;
            }
            ensure!(
                !next.is_empty() && next != cursor && page_no < 15,
                "trade pagination incomplete"
            );
            cursor = next.into();
        }
    } else {
        let ids = order["associate_trades"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("trade attribution missing"))?;
        ensure!(ids.len() <= 16, "trade recovery bound exceeded");
        for id in ids {
            let page = t
                .read_account(
                    "/data/trades",
                    &[(
                        "id",
                        id.as_str()
                            .ok_or_else(|| anyhow::anyhow!("bad trade id"))?
                            .into(),
                    )],
                )
                .await?;
            trades.extend(
                page["data"]
                    .as_array()
                    .ok_or_else(|| anyhow::anyhow!("missing trade page"))?
                    .iter()
                    .cloned(),
            );
        }
    }
    if trades.is_empty() {
        return Ok(vec![rest.unwrap_or(Fact::Status {
            hash: e.hash.into(),
            status: crate::reconcile::Status::Unknown,
            filled: None,
        })]);
    }
    let rpc = crate::account_checks::Rpc::new(Venue::Poly).await?;
    let mut seen = HashSet::new();
    let mut facts = Vec::new();
    for row in trades {
        let tx = row["transaction_hash"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("trade transaction absent"))?;
        ensure!(tx.len() == 66, "invalid transaction hash");
        if !seen.insert(tx.to_owned()) {
            continue;
        }
        let receipt = rpc
            .query("eth_getTransactionReceipt", serde_json::json!([tx]))
            .await?;
        let number = receipt["blockNumber"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("receipt not mined"))?;
        let block = rpc
            .query("eth_getBlockByNumber", serde_json::json!([number, false]))
            .await?;
        let head = rpc.query("eth_blockNumber", serde_json::json!([])).await?;
        let hex = |v: &str| u64::from_str_radix(v.trim_start_matches("0x"), 16);
        let proof = crate::poly_receipts::BlockProof {
            number: hex(number)?,
            canonical_hash: block["hash"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("block hash missing"))?
                .parse()?,
            head: hex(head.as_str().unwrap_or(""))?,
            confirmations: 3,
        };
        let expected = crate::poly_receipts::ExpectedOrder {
            hash: e.hash.parse()?,
            account: e.account.parse()?,
            token: alloy::primitives::U256::from_str_radix(e.token, 10)?,
            sell: e.sell,
            neg_risk: m.neg_risk,
        };
        for f in crate::poly_receipts::fills(&receipt, &proof, &[expected], utc_ns())? {
            facts.push(Fact::Fill(f));
        }
    }
    let terminal = if order.is_null() {
        order_recovery::confirmed_cash_spent(e, &facts)?
    } else {
        order_recovery::confirmed_poly_status(&order, e, &facts)?
    };
    if let Some(status) = terminal {
        facts.push(status);
    } else if rest.is_none() {
        facts.push(Fact::Status {
            hash: e.hash.into(),
            status: crate::reconcile::Status::Unknown,
            filled: None,
        });
    }
    if let Some(status) = rest {
        facts.push(status);
    }
    Ok(facts)
}
