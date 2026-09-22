use anyhow::{Result, ensure};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::oneshot;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Record {
    pub id: String,
    pub kind: String,
    pub utc_ns: u64,
    pub body: serde_json::Value,
}
struct Request {
    record: Record,
    ack: oneshot::Sender<std::result::Result<(), String>>,
}
#[derive(Clone)]
pub struct Journal {
    tx: crossbeam_channel::Sender<Request>,
    control_tx: crossbeam_channel::Sender<Request>,
    pub path: Arc<PathBuf>,
}
fn lock(path: &Path) -> Result<File> {
    let f = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path.with_extension("lockfile"))?;
    f.try_lock_exclusive()?;
    Ok(f)
}
impl Journal {
    pub fn start(path: &Path) -> Result<(Self, Vec<Record>)> {
        std::fs::create_dir_all(path.parent().unwrap())?;
        let guard = lock(path)?;
        let records = recover(path, true)?;
        let mut options = OpenOptions::new();
        options.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(path)?;
        file.sync_all()?;
        File::open(path.parent().unwrap())?.sync_all()?;
        let (tx, rx) = crossbeam_channel::bounded::<Request>(256);
        let (control_tx, controls) = crossbeam_channel::bounded::<Request>(1024);
        std::thread::Builder::new()
            .name("intent-journal".into())
            .spawn(move || {
                let _guard = guard;
                let mut failed = false;
                loop {
                    let ready = if rx.is_empty() && controls.is_empty() {
                        crossbeam_channel::select_biased! { recv(rx) -> r => r, recv(controls) -> r => r }
                    } else {
                        rx.try_recv().or_else(|_| controls.try_recv()).map_err(|_| crossbeam_channel::RecvError)
                    };
                    let Ok(req) = ready else { break; };
                    if failed {
                        let _ = req.ack.send(Err("journal failed closed".into()));
                        continue;
                    }
                    let mut batch = Vec::with_capacity(64);
                    batch.push(req);
                    batch.extend(rx.try_iter().take(63));
                    // Never append routine records behind ready order intents in
                    // the same fsync. Process at most one routine record per turn.
                    // An fsync already executing cannot be preempted.
                    let result = (|| -> Result<()> {
                        for req in &batch {
                            let b = serde_json::to_vec(&req.record)?;
                            ensure!(b.len() < 16 * 1024 * 1024, "record too large");
                            file.write_all(&(b.len() as u32).to_le_bytes())?;
                            file.write_all(&Sha256::digest(&b))?;
                            file.write_all(&b)?;
                        }
                        file.sync_data()?;
                        Ok(())
                    })();
                    if result.is_err() {
                        failed = true;
                    }
                    for req in batch {
                        let _ = req.ack.send(if result.is_ok() {
                            Ok(())
                        } else {
                            Err("journal persistence failed".into())
                        });
                    }
                }
            })?;
        Ok((
            Self {
                tx,
                control_tx,
                path: Arc::new(path.to_owned()),
            },
            records,
        ))
    }
    pub async fn append(&self, record: Record) -> Result<()> {
        let (ack, rx) = oneshot::channel();
        let tx = if matches!(
            record.kind.as_str(),
            "durable_intent" | "shadow_intent" | "claimed_intent"
        ) {
            &self.tx
        } else {
            &self.control_tx
        };
        tx.try_send(Request { record, ack })
            .map_err(|_| anyhow::anyhow!("journal queue full or stopped"))?;
        rx.await
            .map_err(|_| anyhow::anyhow!("journal writer stopped"))?
            .map_err(anyhow::Error::msg)
    }
}
/// Only a writer holding the instance lock may truncate an incomplete final record.
pub fn recover(path: &Path, repair_tail: bool) -> Result<Vec<Record>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let mut f = OpenOptions::new()
        .read(true)
        .write(repair_tail)
        .open(path)?;
    let mut result = Vec::new();
    let mut valid = 0;
    loop {
        let mut len = [0; 4];
        let n = f.read(&mut len)?;
        if n == 0 {
            break;
        }
        if n < 4 {
            if repair_tail {
                f.set_len(valid)?;
            }
            break;
        }
        let len = u32::from_le_bytes(len) as usize;
        ensure!(len < 16 * 1024 * 1024, "corrupt journal length");
        let mut digest = [0; 32];
        let mut b = vec![0; len];
        if f.read_exact(&mut digest).is_err() || f.read_exact(&mut b).is_err() {
            if repair_tail {
                f.set_len(valid)?;
            }
            break;
        }
        ensure!(
            Sha256::digest(&b)[..] == digest,
            "journal checksum mismatch; manual recovery required"
        );
        result.push(serde_json::from_slice(&b)?);
        valid = f.stream_position()?;
    }
    if repair_tail {
        f.seek(SeekFrom::End(0))?;
        f.sync_all()?;
    }
    Ok(result)
}
pub fn record(id: String, kind: &str, body: impl Serialize) -> Result<Record> {
    Ok(Record {
        id,
        kind: kind.into(),
        utc_ns: crate::types::utc_ns(),
        body: serde_json::to_value(body)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn durable_before_ack_and_torn_tail() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("j.wal");
        let (j, _) = Journal::start(&p).unwrap();
        j.append(record("a".into(), "intent", 1).unwrap())
            .await
            .unwrap();
        assert_eq!(recover(&p, false).unwrap().len(), 1);
        assert!(Journal::start(&p).is_err());
        drop(j);
        std::thread::sleep(std::time::Duration::from_millis(10));
        let mut f = OpenOptions::new().append(true).open(&p).unwrap();
        f.write_all(&[5, 0]).unwrap();
        drop(f);
        assert_eq!(recover(&p, true).unwrap().len(), 1);
    }
}
