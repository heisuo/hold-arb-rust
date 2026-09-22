//! Exercise production Dispatch + Session warmups; its order adapter cannot POST.
use anyhow::{Result, ensure};
use async_trait::async_trait;
use hold_arb::{
    config::Config,
    execution::{Dispatch, RateLimit, Submit},
    journal::Journal,
    session::Session,
    types::*,
    venues::{self, Observation, Secrets, SignedLeg},
};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
struct ReadOnly {
    session: Arc<Session>,
    samples: crossbeam_channel::Sender<serde_json::Value>,
    attempted: Arc<AtomicU64>,
}
#[async_trait]
impl Submit for ReadOnly {
    async fn once(&self, o: &SignedLeg) -> Observation {
        self.attempted.fetch_add(1, Ordering::Relaxed);
        let mut r = hold_arb::deadline::rejected(o);
        r.response =
            serde_json::json!({"error":"diagnostic refuses all orders","http_attempted":false});
        r
    }
    async fn warm(&self) -> Result<()> {
        let start = mono_ns();
        let result = Submit::warm(self.session.as_ref()).await;
        let item = serde_json::json!({"venue":self.session.venue,"elapsed_ms":(mono_ns()-start)/1_000_000,"success":result.is_ok(),"error":result.as_ref().err().map(|e|format!("{e:#}")),"runtime":tokio::runtime::Handle::current().id().to_string(),"thread":std::thread::current().name(),"utc_ns":utc_ns()});
        self.samples.try_send(item)?;
        result
    }
}
fn main() -> Result<()> {
    let path = std::env::args()
        .nth(1)
        .ok_or_else(|| anyhow::anyhow!("CONFIG required"))?;
    let c = Config::load(Path::new(&path))?;
    hold_arb::read_budget::init(&c.ipc_dir)?;
    let startup = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut sessions = Vec::new();
    for (v, path) in [Venue::Predict, Venue::Poly]
        .into_iter()
        .zip(hold_arb::live::account_paths(&c))
    {
        let s = Arc::new(startup.block_on(venues::authenticate(Secrets::load(&path, v)?, v))?);
        sessions.push(Arc::new(Session::new(v, s)?));
    }
    drop(startup);
    let dir = c
        .data_dir
        .join("diagnostics")
        .join(format!("sendpool-{}", utc_ns()));
    std::fs::create_dir_all(&dir)?;
    let (journal, _) = Journal::start(&dir.join("probe.wal"))?;
    let (tx, rx) = crossbeam_channel::bounded(16);
    let (orders, _results) = crossbeam_channel::bounded(2);
    let attempted = Arc::new(AtomicU64::new(0));
    let transports: [Arc<dyn Submit>; 2] = std::array::from_fn(|v| {
        Arc::new(ReadOnly {
            session: sessions[v].clone(),
            samples: tx.clone(),
            attempted: attempted.clone(),
        }) as Arc<dyn Submit>
    });
    let dispatch = Dispatch::start(
        transports,
        journal,
        orders,
        [RateLimit {
            window_ns: 60 * UNIT,
            capacity: 60,
            emergency_reserve: 8,
        }; 2],
    )?;
    let end = std::time::Instant::now() + Duration::from_secs(38);
    let mut samples = Vec::new();
    let mut counts = [0; 2];
    while counts.iter().any(|n| *n < 2) {
        let Some(left) = end.checked_duration_since(std::time::Instant::now()) else {
            break;
        };
        let Ok(sample) = rx.recv_timeout(left) else {
            break;
        };
        let v = if sample["venue"] == "predict" { 0 } else { 1 };
        counts[v] += 1;
        samples.push(sample);
    }
    drop(dispatch);
    let passed = counts.iter().all(|n| *n >= 2)
        && samples.iter().all(|s| s["success"] == true)
        && attempted.load(Ordering::Acquire) == 0;
    let report = serde_json::json!({"read_only":true,"orders_submitted":0,"order_methods_called":attempted.load(Ordering::Acquire),"startup_runtime_dropped":true,"production_dispatch":true,"samples":samples,"passed":passed});
    hold_arb::telemetry::atomic_json(&dir.join("report.json"), &report)?;
    println!("{report}");
    ensure!(passed, "send pool verification failed");
    Ok(())
}
