use anyhow::Result;
use hold_arb::{
    config::Config,
    ipc::Ring,
    journal::{Journal, record},
    strategy::{Engine, IntentBatch},
    telemetry,
    types::*,
};
use std::{collections::HashSet, path::PathBuf, time::Duration};

enum Control {
    Markets(Box<[Market; 2]>),
    CollectorRestart(usize),
    Attached(usize, Ring),
    Tick,
}
struct Health {
    signals: u64,
    frames: u64,
    paused: bool,
    reserved: [u64; 2],
    cash: [u64; 2],
    skips: [u64; 8],
    timings: Vec<u64>,
}
fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let c = Config::load(&PathBuf::from(
        args.get(1)
            .map(String::as_str)
            .unwrap_or("config.local.toml"),
    ))?;
    let duration = args.get(2).and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    let dir = c.namespace();
    std::fs::create_dir_all(&dir)?;
    if c.mode == "live" {
        return hold_arb::live_runner::run(c, duration);
    }
    anyhow::ensure!(
        c.mode == "shadow",
        "use replay binary for historical simulation"
    );
    let (journal, recovered) = Journal::start(&dir.join("intent.wal"))?;
    let claims: Vec<PairKey> = recovered
        .iter()
        .filter(|r| r.kind == "shadow_intent")
        .filter_map(|r| {
            serde_json::from_value::<Intent>(r.body.clone())
                .ok()
                .map(|i| i.key)
        })
        .collect();
    let (control_tx, control_rx) = crossbeam_channel::bounded::<Control>(64);
    let cc = c.clone();
    std::thread::Builder::new()
        .name("metadata-control".into())
        .spawn(move || {
            hold_arb::scheduling::background();
            use std::os::unix::fs::MetadataExt;
            let mut loaded = HashSet::new();
            let mut generations = [None; 2];
            let mut attached = [None; 2];
            loop {
                let now = utc_ns() / UNIT / 300 * 300;
                // File identity checks stay on this cold thread. A fresh producer inode
                // invalidates cached books and lets the reader attach to the new ring.
                for (v, generation) in generations.iter_mut().enumerate() {
                    let path = cc
                        .ipc_dir
                        .join(if v == 0 { "predict.ring" } else { "poly.ring" });
                    let current = std::fs::metadata(&path).ok().map(|m| (m.dev(), m.ino()));
                    if current != *generation {
                        if control_tx.send(Control::CollectorRestart(v)).is_err() {
                            return;
                        }
                        *generation = current;
                        attached[v] = None;
                    }
                    if current.is_some()
                        && attached[v] != current
                        && let Ok(r) = Ring::open(&path)
                    {
                        if control_tx.send(Control::Attached(v, r)).is_err() {
                            return;
                        }
                        attached[v] = current;
                    }
                }
                loaded.retain(|w| *w + 600 >= now);
                for w in [now.saturating_sub(300), now, now + 300] {
                    if loaded.contains(&w) {
                        continue;
                    }
                    let load = |v: Venue| -> Result<Market> {
                        Ok(serde_json::from_slice(&std::fs::read(
                            cc.data_dir
                                .join("markets")
                                .join(format!("{}-{w}.json", v.name())),
                        )?)?)
                    };
                    if let (Ok(a), Ok(b)) = (load(Venue::Predict), load(Venue::Poly)) {
                        if control_tx.send(Control::Markets(Box::new([a, b]))).is_err() {
                            return;
                        }
                        loaded.insert(w);
                    }
                }
                if control_tx.send(Control::Tick).is_err() {
                    return;
                }
                std::thread::sleep(Duration::from_secs(2));
            }
        })?;
    let (tx, rx) = crossbeam_channel::bounded::<Intent>(128);
    let (ack_tx, ack_rx) = crossbeam_channel::bounded::<Intent>(128);
    let jd = journal.clone();
    let reportdir = dir.clone();
    std::thread::Builder::new()
        .name("shadow-intent-writer".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            while let Ok(i) = rx.recv() {
                if rt
                    .block_on(jd.append(record(i.id(), "shadow_intent", i).unwrap()))
                    .is_err()
                {
                    return;
                }
                let _ = telemetry::public_intent(&reportdir, "shadow_intent", i);
                if ack_tx.send(i).is_err() {
                    return;
                }
                let _ = telemetry::heartbeat(
                    &reportdir,
                    "shadow-writer",
                    serde_json::json!({"last_signal":i.key,"real_orders":0}),
                );
            }
        })?;
    let mut engine = Engine::new(c.strategy.clone());
    let mut rings: [Option<Ring>; 2] = [None, None];
    let mut drops = [0; 2];
    let started = mono_ns();
    let mut last_health = 0;
    let mut intents = 0u64;
    let mut frames = 0u64;
    let (health_tx, health_rx) = crossbeam_channel::bounded::<Health>(4);
    let (buffer_tx, buffer_rx) = crossbeam_channel::bounded::<Vec<u64>>(4);
    for _ in 0..3 {
        buffer_tx.send(Vec::with_capacity(10000))?;
    }
    let hd = dir.clone();
    let active_strategy = serde_json::json!({"version":c.strategy.version,"shares":c.strategy.shares,
        "strict_entry_threshold":c.strategy.strict_entry_threshold,"single_shot_exit":c.strategy.single_shot_exit,
        "enabled_tiers":c.strategy.tiers.iter().filter(|t| t.enabled).collect::<Vec<_>>()});
    std::thread::Builder::new().name("health-writer".into()).spawn(move||while let Ok(mut h)=health_rx.recv(){
      let stats=telemetry::percentiles(h.timings.clone());
      let body=serde_json::json!({"mode":"SHADOW","signals":h.signals,"frames":h.frames,"paused":h.paused,"reserved":h.reserved,"cash":h.cash,"skip_counts":h.skips,"real_orders":0,"strategy_ns":stats,"strategy":active_strategy});
      let _=telemetry::heartbeat(&hd,"arbd",body);h.timings.clear();if buffer_tx.send(h.timings).is_err(){return;}
    })?;
    let mut timings = buffer_rx.recv()?;
    loop {
        let now = mono_ns();
        if duration > 0 && now - started >= duration * UNIT {
            break;
        }
        for ctrl in control_rx.try_iter().take(16) {
            match ctrl {
                Control::CollectorRestart(v) => {
                    engine.invalidate(v);
                    rings[v] = None;
                }
                Control::Attached(v, r) => {
                    drops[v] = r.stats().0;
                    rings[v] = Some(r);
                    engine.invalidate(v);
                }
                Control::Markets(m) => {
                    let w = m[0].window;
                    engine.add_window(*m)?;
                    for k in &claims {
                        if k.window == w {
                            engine.restore_claim(*k);
                        }
                    }
                }
                Control::Tick => {
                    engine.balance_ns = now;
                    engine.retire_ended(utc_ns());
                }
            }
        }
        for i in ack_rx.try_iter().take(32) {
            // Shadow records signals only: no fabricated matched fills or real account profits.
            engine.entry_terminal(&i, [0; 2], [0; 2], false);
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
            // Bounded round-robin drains prevent a busy venue starving the other.
            for _ in 0..256 {
                let Some(f) = r.pop() else {
                    break;
                };
                received = true;
                frames += 1;
                let start = mono_ns();
                let mut out = IntentBatch::new();
                engine.on_frame(f, start, utc_ns(), &mut out);
                let elapsed = mono_ns() - start;
                if timings.len() < 10000 {
                    timings.push(elapsed);
                }
                for i in out {
                    if tx.try_send(i).is_err() {
                        engine.paused = true;
                    } else {
                        intents += 1;
                    }
                }
            }
        }
        if now - last_health > 5 * UNIT {
            if let Ok(buffer) = buffer_rx.try_recv() {
                let data = std::mem::replace(&mut timings, buffer);
                let _ = health_tx.try_send(Health {
                    signals: intents,
                    frames,
                    paused: engine.paused || engine.exposure_paused(),
                    reserved: engine.reserved,
                    cash: engine.cash,
                    skips: engine.skip_counts,
                    timings: data,
                });
            }
            last_health = now;
        }
        if !received {
            if let Some(r) = rings[0].as_ref() {
                r.wait(100);
            } else {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }
    println!("SHADOW complete: frames={frames}, signals={intents}, real orders=0");
    Ok(())
}
