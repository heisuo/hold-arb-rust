//! Independent process heartbeat and task-progress clock. No network on heartbeat thread.
use crate::types::*;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
#[derive(Default)]
pub struct TaskHealth {
    running: AtomicBool,
    progress: AtomicU64,
    success: AtomicU64,
    failures: AtomicU64,
}
impl TaskHealth {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            progress: AtomicU64::new(mono_ns()),
            success: AtomicU64::new(mono_ns()),
            ..Default::default()
        })
    }
    pub fn begin(&self) {
        self.running.store(true, Ordering::Release);
        self.progress();
    }
    pub fn progress(&self) {
        self.progress.store(mono_ns(), Ordering::Release);
    }
    pub fn finish(&self, ok: bool) {
        if ok {
            self.success.store(mono_ns(), Ordering::Release);
            self.failures.store(0, Ordering::Release);
        } else {
            self.failures.fetch_add(1, Ordering::AcqRel);
        }
        self.running.store(false, Ordering::Release);
    }
    pub fn snapshot(&self) -> serde_json::Value {
        let now = mono_ns();
        serde_json::json!({"running":self.running.load(Ordering::Acquire),
            "progress_age_seconds":now.saturating_sub(self.progress.load(Ordering::Acquire))/UNIT,
            "success_age_seconds":now.saturating_sub(self.success.load(Ordering::Acquire))/UNIT,
            "failures":self.failures.load(Ordering::Acquire)})
    }
    pub fn heartbeat(
        self: &Arc<Self>,
        dir: std::path::PathBuf,
        component: &'static str,
    ) -> anyhow::Result<()> {
        let task = self.clone();
        std::thread::Builder::new()
            .name(format!("{component}-heartbeat"))
            .spawn(move || {
                crate::scheduling::background();
                loop {
                    let _ = crate::telemetry::heartbeat(
                        &dir,
                        component,
                        serde_json::json!({"task":task.snapshot(),"cash_claims_submitted":0}),
                    );
                    std::thread::sleep(std::time::Duration::from_secs(3));
                }
            })?;
        Ok(())
    }
}
