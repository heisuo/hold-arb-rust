//! Execution orchestration. Hot poll uses only in-memory state and bounded try_send.
//! Admission checks and recovery are separate from the strategy and HTTP actors.
use crate::{
    broker::{self, Broker, Event, Sign},
    config::Config,
    coordinator::Update,
    execution::{PreparedPair, RateLimit, Submit},
    journal::{Journal, Record},
    live_state,
    strategy::{Engine, IntentBatch},
    types::*,
};
use anyhow::Result;
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

pub enum Background {
    Prepared(Box<PreparedPair>),
    Update(Update),
    Observation(crate::venues::Observation),
}
pub struct Runtime {
    pub broker: Broker,
    updates: crossbeam_channel::Receiver<Update>,
    markets: HashMap<u64, [Arc<Market>; 2]>,
    pub generation: Arc<AtomicU64>,
}
impl Runtime {
    pub fn start(
        c: &Config,
        j: Journal,
        records: &[Record],
        signers: [Arc<dyn Sign>; 2],
        transports: [Arc<dyn Submit>; 2],
        background: crossbeam_channel::Sender<Background>,
    ) -> Result<Self> {
        let (tx, rx) = crossbeam_channel::bounded(1024);
        let (utx, updates) = crossbeam_channel::bounded(256);
        let broker = Broker::start(
            signers,
            transports,
            j,
            records,
            &c.mode,
            [RateLimit {
                window_ns: 60 * UNIT,
                capacity: 60,
                emergency_reserve: 8,
            }; 2],
            tx,
        )?;
        let failed = broker.failed.clone();
        let dir = c.namespace();
        let (ptx, prx) = crossbeam_channel::bounded(1024);
        let pf = failed.clone();
        std::thread::Builder::new()
            .name("execution-projection".into())
            .spawn(move || {
                crate::scheduling::background();
                while let Ok(e) = prx.recv() {
                    let result = match e {
                        Event::Update(u) => live_state::persist_update(&dir, &u),
                        Event::Submitted(i) => {
                            crate::telemetry::public_intent(&dir, "submitted_intent", i)
                        }
                        _ => Ok(()),
                    };
                    if result.is_err() {
                        pf.store(true, Ordering::Release);
                    }
                }
            })?;
        std::thread::Builder::new()
            .name("execution-updates".into())
            .spawn(move || {
                while let Ok(e) = rx.recv() {
                    let cold = match &e {
                        Event::Prepared(p) => Some(Background::Prepared(p.clone())),
                        Event::Update(u) => {
                            if utx.try_send(u.clone()).is_err() {
                                failed.store(true, Ordering::Release);
                            }
                            Some(Background::Update(u.clone()))
                        }
                        Event::Observation(o) => Some(Background::Observation(o.clone())),
                        Event::Failure { .. } => {
                            failed.store(true, Ordering::Release);
                            None
                        }
                        _ => None,
                    };
                    if cold.is_some_and(|c| background.try_send(c).is_err())
                        || ptx.try_send(e).is_err()
                    {
                        failed.store(true, Ordering::Release);
                    }
                }
            })?;
        Ok(Self {
            broker,
            updates,
            markets: HashMap::new(),
            generation: Arc::new(AtomicU64::new(0)),
        })
    }
    pub fn add_market(&mut self, m: [Market; 2]) {
        self.markets.insert(m[0].window, m.map(Arc::new));
    }
    pub fn submit(&self, engine: &mut Engine, i: Intent) -> Result<()> {
        let m = self
            .markets
            .get(&i.key.window)
            .ok_or_else(|| anyhow::anyhow!("market context absent"))?;
        self.generation.fetch_add(1, Ordering::AcqRel);
        if let Err(e) = self.broker.try_submit(i, m.clone()) {
            engine.paused = true;
            return Err(e);
        }
        Ok(())
    }
    pub fn poll(&self, engine: &mut Engine, now: u64, utc: u64, out: &mut IntentBatch) {
        // A flood of confirmations cannot monopolize the quote thread.
        for u in self.updates.try_iter().take(32) {
            self.generation.fetch_add(1, Ordering::AcqRel);
            broker::apply_update(engine, &u);
        }
        if self.broker.is_failed() {
            engine.paused = true;
        }
        engine.poll_exits(now, utc, out);
    }
    pub fn retire(&mut self, utc: u64) {
        self.markets.retain(|w, _| w + 330 >= utc / UNIT);
    }
}

/// Loads known metadata before ledger replay; no file access from the hot loop.
pub fn recovered_engine(c: &Config, records: &[Record]) -> Result<Engine> {
    let mut e = Engine::new(c.strategy.clone());
    e.cash = [0; 2];
    e.balance_ns = 0;
    let claims = broker::recover(records, &c.mode)?.claims;
    let mut windows = claims.iter().map(|k| k.window).collect::<Vec<_>>();
    windows.sort_unstable();
    windows.dedup();
    for w in windows {
        e.add_window(load_markets(&c.data_dir, w)?)?;
    }
    let ledger = live_state::restore(&mut e, records, &c.mode)?;
    for a in ledger.accounts.values() {
        crate::telemetry::atomic_json(
            &c.namespace().join("pairs").join(format!("{}.json", a.key)),
            a,
        )?;
    }
    Ok(e)
}
pub fn load_markets(dir: &std::path::Path, w: u64) -> Result<[Market; 2]> {
    let load = |v: &str| -> Result<Market> {
        Ok(serde_json::from_slice(&std::fs::read(
            dir.join("markets").join(format!("{v}-{w}.json")),
        )?)?)
    };
    Ok([load("predict")?, load("poly")?])
}

/// Admission is deliberately evidence-based; collector defaults cannot authorize trading.
pub fn validate_admission(
    c: &Config,
    markets: &[Market; 2],
    account_reports: &[serde_json::Value; 2],
    now: u64,
) -> Result<()> {
    anyhow::ensure!(c.mode == "live", "live mode required");
    for (v, m) in markets.iter().enumerate() {
        m.validate()?;
        anyhow::ensure!(
            m.venue.index() == v && m.window <= now && now < m.end,
            "wrong current market"
        );
        anyhow::ensure!(
            m.trading_verified,
            "market rules unverified; no live order permitted"
        );
        anyhow::ensure!(
            account_reports[v]["account_checks_passed"] == true,
            "account check failed"
        );
        anyhow::ensure!(
            account_reports[v]["markets"]
                .as_array()
                .is_some_and(|a| a
                    .iter()
                    .any(|r| r["market_id"] == m.market_id
                        && r["market_trading_rules_verified"] == true)),
            "account evidence does not cover this market"
        );
    }
    anyhow::ensure!(
        markets[0].window == markets[1].window,
        "different market windows"
    );
    Ok(())
}

pub struct ColdBalance {
    pub generation: u64,
    pub cash: [u64; 2],
    pub sampled_ns: u64,
}
pub fn start_balances(
    c: Config,
    generation: Arc<AtomicU64>,
) -> Result<crossbeam_channel::Receiver<ColdBalance>> {
    let (tx, rx) = crossbeam_channel::bounded(2);
    std::thread::Builder::new()
        .name("execution-balances".into())
        .spawn(move || {
            crate::scheduling::background();
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("balance runtime");
            let client = crate::venues::http().expect("balance client");
            loop {
                let g = generation.load(Ordering::Acquire);
                let start = mono_ns();
                let b = rt.block_on(crate::balances::snapshot(&client, &c.accounts));
                if let (Some(a), Some(b)) = (b[0].cash, b[1].cash) {
                    let _ = tx.try_send(ColdBalance {
                        generation: g,
                        cash: [a.0, b.0],
                        sampled_ns: start,
                    });
                }
                std::thread::sleep(std::time::Duration::from_secs(10));
            }
        })?;
    Ok(rx)
}

pub fn account_paths(c: &Config) -> [PathBuf; 2] {
    [c.predict_credentials.clone(), c.poly_credentials.clone()]
}
