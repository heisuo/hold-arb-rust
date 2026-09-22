//! Cross-process Predict REST read pacing. Order submission never accesses this map.
//! At most 121 reads in any rolling minute, leaving headroom for the separate
//! 60/min order lane. Covers this deployment, not other users of the API key.
use crate::types::*;
use anyhow::{Result, ensure};
use memmap2::MmapMut;
use std::{
    path::Path,
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};
static BUDGET: OnceLock<ReadBudget> = OnceLock::new();
const GAP: u64 = UNIT / 2;
pub struct ReadBudget {
    map: MmapMut,
}
impl ReadBudget {
    pub fn open(path: &Path) -> Result<Self> {
        use fs2::FileExt;
        use std::os::unix::fs::OpenOptionsExt;
        let f = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o660)
            .open(path)?;
        f.lock_exclusive()?; // Initialization only, never from a receiver/sender.
        if f.metadata()?.len() == 0 {
            f.set_len(4096)?;
        }
        ensure!(f.metadata()?.len() == 4096, "invalid Predict read budget");
        let map = unsafe { MmapMut::map_mut(&f)? };
        fs2::FileExt::unlock(&f)?;
        Ok(Self { map })
    }
    pub fn try_acquire(&self, now: u64) -> std::result::Result<(), u64> {
        // mmap is page aligned; the 8-byte word is atomic across Linux processes.
        let clock = unsafe { &*self.map.as_ptr().cast::<AtomicU64>() };
        let old = clock.load(Ordering::Acquire);
        if old > now {
            return Err((old - now).min(GAP));
        }
        clock
            .compare_exchange(
                old,
                now.saturating_add(GAP),
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .map(|_| ())
            .map_err(|_| GAP / 10)
    }
}
pub fn init(dir: &Path) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    let b = ReadBudget::open(&dir.join("predict-rest-read-budget.v1"))?;
    ensure!(BUDGET.set(b).is_ok(), "read budget initialized twice");
    Ok(())
}
pub async fn acquire() {
    // Standalone fixtures/diagnostics without init never gain order permission.
    if let Some(b) = BUDGET.get() {
        while let Err(wait) = b.try_acquire(mono_ns()) {
            tokio::time::sleep(std::time::Duration::from_nanos(wait)).await;
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn independent_mappings_share_one_pacer() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("budget");
        let a = ReadBudget::open(&p).unwrap();
        let b = ReadBudget::open(&p).unwrap();
        assert!(a.try_acquire(UNIT).is_ok());
        assert!(b.try_acquire(UNIT).is_err());
        assert!(b.try_acquire(UNIT + GAP).is_ok());
        assert!(a.try_acquire(UNIT + GAP).is_err());
    }
}
