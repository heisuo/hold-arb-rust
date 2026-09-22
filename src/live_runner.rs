//! Real execution entry point, admitted only with verified current market metadata.
//! Never launched by tests or the shadow deployment.
use crate::{
    broker::Sign,
    config::Config,
    execution::Submit,
    ipc::Ring,
    live,
    strategy::IntentBatch,
    types::*,
    venues::{self, Secrets},
};
use anyhow::{Result, ensure};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

enum Cold {
    Ring(usize, Ring),
    Reset(usize),
    Markets(Box<[Market; 2]>),
}
pub fn run(c: Config, duration: u64) -> Result<()> {
    crate::read_budget::init(&c.ipc_dir)?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let preflight = rt.block_on(venues::public_preflight())?;
    ensure!(preflight.allowed, "venue geography preflight denied");
    let mut sessions = Vec::new();
    for (v, p) in [Venue::Predict, Venue::Poly]
        .into_iter()
        .zip(live::account_paths(&c))
    {
        let secret = Arc::new(rt.block_on(venues::authenticate(Secrets::load(&p, v)?, v))?);
        let public = if v == Venue::Predict {
            &c.accounts.predict_address
        } else {
            &c.accounts.poly_address
        };
        ensure!(
            public.parse::<alloy::primitives::Address>()? == secret.account,
            "balance account differs from authenticated account"
        );
        sessions.push(Arc::new(crate::session::Session::new(v, secret)?));
    }
    let sessions: [Arc<crate::session::Session>; 2] = sessions
        .try_into()
        .map_err(|_| anyhow::anyhow!("session count"))?;
    let initial = rt.block_on(crate::session::refresh(
        &c,
        &sessions,
        &[utc_ns() / UNIT / 300 * 300],
    ))?;
    ensure!(initial.len() == 1, "current market could not be admitted");
    // No send connections were opened here. Release startup-only I/O tasks.
    drop(rt);
    let signers: [Arc<dyn Sign>; 2] = sessions.clone().map(|s| s as Arc<dyn Sign>);
    let (journal, records) = crate::journal::Journal::start(&c.namespace().join("intent.wal"))?;
    let mut engine = live::recovered_engine(&c, &records)?;
    let (btx, brx) = crossbeam_channel::bounded(1024);
    let mut execution = live::Runtime::start(
        &c,
        journal,
        &records,
        signers,
        sessions.clone().map(|t| t as Arc<dyn Submit>),
        btx,
    )?;
    for w in engine.windows.values() {
        execution.add_market(w.markets.clone());
    }
    crate::live_recovery::start(
        c.clone(),
        execution.broker.clone(),
        sessions.clone(),
        records,
        brx,
    )?;
    let balances = live::start_balances(c.clone(), execution.generation.clone())?;
    let (tx, rx) = crossbeam_channel::bounded(32);
    let cold = c.clone();
    let health = crate::task_health::TaskHealth::new();
    health.heartbeat(c.namespace(), "live-maintenance")?;
    let maintenance = c.clone();
    let mt = tx.clone();
    let ms = sessions.clone();
    std::thread::Builder::new()
        .name("live-maintenance".into())
        .spawn(move || {
            crate::scheduling::background();
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("maintenance runtime");
            loop {
                health.begin();
                let w = utc_ns() / UNIT / 300 * 300;
                let mut windows = vec![w];
                if live::load_markets(&maintenance.data_dir, w + 300).is_ok() {
                    windows.push(w + 300);
                }
                let result = rt.block_on(tokio_timeout_refresh(&maintenance, &ms, &windows));
                match result {
                    Ok(markets) => {
                        for mut m in markets {
                            for market in &mut m {
                                market.raw = serde_json::Value::Null;
                            }
                            if mt.send(Cold::Markets(Box::new(m))).is_err() {
                                return;
                            }
                        }
                        health.finish(true);
                    }
                    Err(_) => health.finish(false),
                }
                std::thread::sleep(Duration::from_secs(15));
            }
        })?;
    for m in initial {
        execution.add_market(m.clone());
        engine.add_window(m)?;
    }

    std::thread::Builder::new()
        .name("live-metadata".into())
        .spawn(move || {
            use std::os::unix::fs::MetadataExt;
            let mut identities = [None; 2];
            let mut attached = [None; 2];
            crate::scheduling::background();
            loop {
                for v in 0..2 {
                    let path = cold
                        .ipc_dir
                        .join(if v == 0 { "predict.ring" } else { "poly.ring" });
                    let identity = std::fs::metadata(&path).ok().map(|m| (m.dev(), m.ino()));
                    if identities[v] != identity {
                        if tx.send(Cold::Reset(v)).is_err() {
                            return;
                        }
                        identities[v] = identity;
                        attached[v] = None;
                    }
                    if identity.is_some()
                        && attached[v] != identity
                        && let Ok(r) = Ring::open(&path)
                    {
                        if tx.send(Cold::Ring(v, r)).is_err() {
                            return;
                        }
                        attached[v] = identity;
                    }
                }
                std::thread::sleep(Duration::from_millis(250));
            }
        })?;
    let (ht, hr) = crossbeam_channel::bounded::<(u64, u64, bool, usize, [u64; 2], usize, bool)>(2);
    let hd = c.namespace();
    let settlement_only = c.strategy.settlement_only;
    let retry_missing_entry = c.strategy.retry_missing_entry;
    std::thread::Builder::new().name("live-health-writer".into()).spawn(move||while let Ok((frames,signals,paused,pending,cash,waiting,expected_wait))=hr.recv(){
        let _=crate::telemetry::heartbeat(&hd,"arbd",serde_json::json!({"mode":"LIVE","frames":frames,"signals":signals,"paused":paused,"unresolved_orders":pending,"cash":cash,"settlement_only":settlement_only,"retry_missing_entry":retry_missing_entry,"waiting_entry_pairs":waiting,"expected_entry_wait":expected_wait}));
    })?;
    let start = mono_ns();
    let mut health = 0;
    let mut frames = 0;
    let mut signals = 0;
    let mut rings: [Option<Ring>; 2] = [None, None];
    let mut drops = [0; 2];
    loop {
        let now = mono_ns();
        let utc = utc_ns();
        if duration > 0 && now - start >= duration * UNIT {
            break;
        }
        for message in rx.try_iter().take(8) {
            match message {
                Cold::Reset(v) => {
                    engine.invalidate(v);
                    rings[v] = None;
                }
                Cold::Ring(v, r) => {
                    drops[v] = r.stats().0;
                    rings[v] = Some(r);
                }
                Cold::Markets(m) => {
                    execution.add_market(*m.clone());
                    engine.add_window(*m)?;
                }
            }
        }
        for b in balances.try_iter().take(2) {
            crate::live_state::accept_balance(
                &mut engine,
                b.generation,
                execution.generation.load(Ordering::Acquire),
                b.cash,
                b.sampled_ns,
                now,
            );
        }
        engine.admission_paused = !sessions
            .iter()
            .all(|s| s.ready(utc / UNIT / 300 * 300, now, utc));
        let mut out = IntentBatch::new();
        execution.poll(&mut engine, now, utc, &mut out);
        for i in out {
            let _ = execution.submit(&mut engine, i);
            signals += 1;
        }
        let mut received = false;
        for v in 0..2 {
            let Some(r) = rings[v].as_mut() else {
                continue;
            };
            let stats = r.stats();
            if stats.0 != drops[v] {
                engine.paused = true;
                engine.invalidate(v);
                drops[v] = stats.0;
            }
            if now.saturating_sub(stats.1) > 50 * UNIT {
                engine.invalidate(v);
                continue;
            }
            for _ in 0..128 {
                let Some(f) = r.pop() else {
                    break;
                };
                received = true;
                frames += 1;
                let mut out = IntentBatch::new();
                engine.on_frame(f, mono_ns(), utc_ns(), &mut out);
                for i in out {
                    let _ = execution.submit(&mut engine, i);
                    signals += 1;
                }
            }
        }
        if now - health >= 3 * UNIT {
            let _ = ht.try_send((
                frames,
                signals,
                engine.paused
                    || engine.exposure_paused()
                    || engine.recovery_paused
                    || engine.admission_paused,
                execution.broker.pending_orders(),
                engine.cash,
                engine.waiting_entry_count(),
                engine.expected_entry_wait(),
            ));
            health = now;
            engine.retire_ended(utc);
            execution.retire(utc);
        }
        if !received {
            std::thread::sleep(Duration::from_micros(50));
        }
    }
    Ok(())
}

async fn tokio_timeout_refresh(
    c: &Config,
    s: &[Arc<crate::session::Session>; 2],
    windows: &[u64],
) -> Result<Vec<[Market; 2]>> {
    tokio::time::timeout(
        Duration::from_secs(40),
        crate::session::refresh(c, s, windows),
    )
    .await?
}
