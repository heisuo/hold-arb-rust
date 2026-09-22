use crate::types::*;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::{
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Event {
    pub utc_ns: u64,
    pub component: String,
    pub code: String,
    pub severity: u8,
    pub detail: serde_json::Value,
}
#[derive(Clone)]
pub struct Telemetry {
    tx: crossbeam_channel::Sender<Event>,
    pub dropped: Arc<AtomicU64>,
}
impl Telemetry {
    pub fn start(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let p = dir.join("events.jsonl");
        let (tx, rx) = crossbeam_channel::bounded::<Event>(4096);
        let dropped = Arc::new(AtomicU64::new(0));
        let d = dropped.clone();
        std::thread::Builder::new()
            .name("telemetry-writer".into())
            .spawn(move || {
                let mut f = match std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(p)
                {
                    Ok(f) => f,
                    Err(_) => {
                        d.fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                };
                while let Ok(e) = rx.recv() {
                    if serde_json::to_writer(&mut f, &e)
                        .and_then(|_| f.write_all(b"\n").map_err(serde_json::Error::io))
                        .is_err()
                    {
                        d.fetch_add(1, Ordering::Relaxed);
                    }
                }
            })?;
        Ok(Self { tx, dropped })
    }
    pub fn event(&self, component: &str, code: &str, severity: u8, detail: serde_json::Value) {
        let e = Event {
            utc_ns: utc_ns(),
            component: component.into(),
            code: code.into(),
            severity,
            detail,
        };
        if self.tx.try_send(e).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}
pub fn atomic_json(path: &Path, v: &impl Serialize) -> Result<()> {
    if let Some(p) = path.parent() {
        std::fs::create_dir_all(p)?;
    }
    let tmp = PathBuf::from(format!("{}.tmp", path.display()));
    std::fs::write(&tmp, serde_json::to_vec_pretty(v)?)?;
    std::fs::rename(tmp, path)?;
    Ok(())
}
pub fn heartbeat(dir: &Path, component: &str, detail: serde_json::Value) -> Result<()> {
    atomic_json(
        &dir.join(format!("{component}.health.json")),
        &serde_json::json!({"component":component,"pid":std::process::id(),"utc_ns":utc_ns(),"mono_ns":mono_ns(),"detail":detail}),
    )
}
pub fn percentiles(mut a: Vec<u64>) -> Option<[u64; 4]> {
    if a.is_empty() {
        return None;
    }
    a.sort_unstable();
    Some([
        a[(a.len() - 1) * 50 / 100],
        a[(a.len() - 1) * 95 / 100],
        a[(a.len() - 1) * 99 / 100],
        *a.last().unwrap(),
    ])
}
/// Whitelisted projection for notifyd; never copy signed payloads or auth headers here.
pub fn public_intent(dir: &Path, kind: &str, intent: Intent) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o640)
        .open(dir.join("public-intents.jsonl"))?;
    serde_json::to_writer(&mut f, &crate::journal::record(intent.id(), kind, intent)?)?;
    f.write_all(b"\n")?;
    Ok(())
}
