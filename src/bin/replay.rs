//! Deterministic historical signal regression. No simulated fills are labelled real trades.
use anyhow::Result;
use hold_arb::{
    config::Config,
    strategy::{Engine, IntentBatch},
    telemetry,
    types::*,
};
use rusqlite::{Connection, OpenFlags};
use std::{
    collections::{BTreeSet, HashMap},
    path::PathBuf,
};
fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    anyhow::ensure!(
        args.len() >= 4,
        "usage: replay CONFIG INPUT_DIR REPORT_JSON"
    );
    let c = Config::load(&PathBuf::from(&args[1]))?;
    let mut e = Engine::new(c.strategy);
    let mut files: Vec<_> = std::fs::read_dir(&args[2])?
        .filter_map(|x| x.ok().map(|x| x.path()))
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("sqlite"))
        .collect();
    files.sort();
    let mut meta: HashMap<u64, [Option<Market>; 2]> = HashMap::new();
    let mut observed_rounds = BTreeSet::new();
    for p in &files {
        let db = Connection::open_with_flags(p, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let mut round_stmt = db.prepare("SELECT window_start FROM rounds")?;
        for w in round_stmt.query_map([], |r| r.get::<_, u64>(0))? {
            observed_rounds.insert(w?);
        }
        let mut s = db.prepare("SELECT venue,metadata FROM markets")?;
        let rows = s.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        for row in rows {
            let (v, raw) = row?;
            let v = if v == "predict" {
                Venue::Predict
            } else {
                Venue::Poly
            };
            let x: serde_json::Value = serde_json::from_str(&raw)?;
            let w = x["window_start"].as_u64().unwrap();
            let r = x["raw"].clone();
            let fee = if v == Venue::Predict {
                r["markets"][0]["feeRateBps"].as_u64().unwrap_or(200) * UNIT / 10_000
            } else {
                r["feeSchedule"]["rate"]
                    .as_str()
                    .map(|s| s.parse::<Fixed>().map(|x| x.0))
                    .transpose()?
                    .or_else(|| decimal(&r["feeSchedule"]["rate"]).ok())
                    .unwrap_or(70_000_000)
            };
            let m = Market {
                venue: v,
                slug: x["slug"].as_str().unwrap_or("").into(),
                market_id: x["market_id"].as_str().unwrap_or("").into(),
                window: w,
                end: w + 300,
                tokens: [
                    x["tokens"]["YES"].as_str().unwrap_or("").into(),
                    x["tokens"]["NO"].as_str().unwrap_or("").into(),
                ],
                raw: r,
                tick: Fixed(if v == Venue::Predict {
                    10_000_000
                } else {
                    1_000_000
                }),
                min_size: Fixed(if v == Venue::Predict {
                    10_000_000
                } else {
                    FIVE
                }),
                min_cash: Fixed(if v == Venue::Predict { UNIT } else { 0 }),
                size_step: Fixed(10_000_000),
                fee_rate: Fixed(fee),
                neg_risk: false,
                yield_bearing: false,
                trading_verified: false,
            };
            meta.entry(w).or_insert_with(|| [None, None])[v.index()] = Some(m);
        }
    }
    for pair in meta.into_values() {
        if let [Some(a), Some(b)] = pair {
            e.add_window([a, b])?;
        }
    }
    let mut frames: HashMap<(u64, usize), Frame> = HashMap::new();
    let mut rounds = BTreeSet::new();
    let mut signals = [[0u64; 10]; 2];
    let mut count = 0u64;
    let mut timing = Vec::new();
    let began = mono_ns();
    for path in &files {
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let mut stmt=db.prepare("SELECT venue,window_start,outcome,source_ts_ms,recv_ts_ns,bid_price,bid_size,ask_price,ask_size FROM quotes ORDER BY recv_ts_ns,id")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let venue: String = r.get(0)?;
            let vi = usize::from(venue != "predict");
            let window: u64 = r.get(1)?;
            if !observed_rounds.contains(&window) {
                continue;
            }
            let oi = usize::from(r.get::<_, String>(2)? != "YES");
            let source: u64 = r.get(3)?;
            let recv: u64 = r.get(4)?;
            let parse = |i| -> Result<u64> {
                Ok(r.get::<_, Option<String>>(i)?
                    .unwrap_or_else(|| "0".into())
                    .parse::<Fixed>()?
                    .0)
            };
            let qty = |i| -> Result<u64> {
                quantity(&serde_json::Value::String(
                    r.get::<_, Option<String>>(i)?.unwrap_or_else(|| "0".into()),
                ))
            };
            let b = Bbo {
                bid: parse(5)?,
                bid_size: qty(6)?,
                ask: parse(7)?,
                ask_size: qty(8)?,
                source_ms: source,
                recv_ns: recv,
                mono_ns: recv,
                valid: 1,
            };
            let f = frames.entry((window, vi)).or_insert_with(|| Frame {
                schema: SCHEMA,
                boot: 1,
                epoch: 1,
                seq: 0,
                venue: vi as u64,
                window,
                end: window + 300,
                ..Default::default()
            });
            f.seq += 1;
            f.books[oi] = b;
            e.balance_ns = recv;
            let mut out = IntentBatch::new();
            let start = mono_ns();
            e.on_frame(*f, recv, recv, &mut out);
            if count.is_multiple_of(10) {
                timing.push(mono_ns() - start);
            }
            count += 1;
            rounds.insert(window);
            for i in out {
                if i.kind == IntentKind::Entry {
                    signals[i.key.direction.index()][i.key.tier as usize] += 1;
                    e.entry_terminal(&i, [0; 2], [0; 2], false);
                }
            }
        }
    }
    let report = serde_json::json!({"mode":"REPLAY_SIGNAL_REGRESSION","rounds":rounds.len(),"quote_rows":count,"signals_by_direction_and_tier":signals,"total_signals":signals.iter().flatten().sum::<u64>(),"elapsed_ms":(mono_ns()-began)/1_000_000,"strategy_ns":telemetry::percentiles(timing),"skip_counts":e.skip_counts,"fills_simulated":false,"real_orders":0,"limitations":["BBO-change archive omits unchanged refresh timestamps; stale filter is conservative","no matching/PnL or fee profitability is inferred from a signal","snapshot market limits are replay assumptions, not live preflight proof"]});
    telemetry::atomic_json(&PathBuf::from(&args[3]), &report)?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
