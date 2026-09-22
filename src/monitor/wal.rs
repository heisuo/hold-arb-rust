//! Incremental, read-only projection. Signed request bodies are discarded, never serialized.
use crate::{coordinator::Fact, exact::ExactFill, journal::Record, reconcile::Status, types::*};
use anyhow::{Result, ensure};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::File,
    os::unix::fs::{FileExt, MetadataExt},
    path::Path,
};

#[derive(Default, Clone)]
pub struct Flows {
    pub emergency_sold: bool,
    pub gross: [u128; 2],
    pub net: [u128; 2],
    pub principal: [u128; 2],
    pub cost: [u128; 2],
    pub sold: [u128; 2],
    pub proceeds: [u128; 2],
    pub payout: [Option<u64>; 2],
    pub invalid: bool,
}
#[derive(Default)]
pub struct Index {
    pub entries: HashMap<PairKey, Intent>,
    pub flows: HashMap<PairKey, Flows>,
    orders: HashMap<String, (PairKey, usize, IntentKind)>,
    seen: HashMap<(String, String, u32), ExactFill>,
    statuses: HashMap<String, Status>,
}
impl Index {
    pub fn apply(&mut self, record: Record) -> Result<()> {
        if record.kind == "durable_intent" {
            let intent: Intent = serde_json::from_value(record.body["intent"].clone())?;
            if intent.kind == IntentKind::Entry {
                self.entries.insert(intent.key, intent);
            }
            for (vi, order) in record.body["orders"]
                .as_array()
                .into_iter()
                .flatten()
                .enumerate()
            {
                if let Some(hash) = order["hash"].as_str() {
                    ensure!(vi < 2, "unexpected venue index");
                    self.orders
                        .insert(hash.to_owned(), (intent.key, vi, intent.kind));
                }
            }
        } else if record.kind == "verified_fact" {
            match serde_json::from_value::<Fact>(record.body)? {
                Fact::Fill(f) if f.confirmed => {
                    let Some(&(key, vi, kind)) = self.orders.get(&f.order_hash) else {
                        anyhow::bail!("unattributed confirmed fill");
                    };
                    let x = f.exact_amounts();
                    x.validate()?;
                    let id = (f.order_hash, f.trade_id, f.log_index);
                    let flow = self.flows.entry(key).or_default();
                    if let Some(old) = self.seen.get(&id) {
                        if old != &x {
                            flow.invalid = true;
                        }
                        return Ok(());
                    }
                    if kind.is_buy() {
                        flow.gross[vi] += x.gross.0;
                        flow.net[vi] += x.net().0;
                        flow.cost[vi] += x.cash_debit.0;
                        if x.fee_cash.0 > x.cash_debit.0 {
                            flow.invalid = true;
                        }
                        flow.principal[vi] += x.cash_debit.0.saturating_sub(x.fee_cash.0);
                    } else {
                        if kind == IntentKind::Emergency && x.gross.0 > 0 {
                            flow.emergency_sold = true;
                        }
                        flow.sold[vi] += x.gross.0;
                        flow.proceeds[vi] += x.cash_credit.0;
                        if flow.sold[vi] > flow.net[vi] {
                            flow.invalid = true;
                        }
                    }
                    self.seen.insert(id, x);
                }
                Fact::Resolution { key, venue, payout } => {
                    ensure!(payout <= UNIT, "invalid settlement");
                    self.flows.entry(key).or_default().payout[venue.index()] = Some(payout);
                }
                Fact::Status { hash, status, .. } => {
                    if !self
                        .statuses
                        .get(&hash)
                        .is_some_and(|old| old.terminal() && !status.terminal())
                    {
                        self.statuses.insert(hash, status);
                    }
                }
                Fact::Invalidated { hash, .. } => {
                    self.statuses.insert(hash, Status::Rejected);
                }
                _ => {}
            }
        }
        Ok(())
    }
    pub fn pending(&self, key: PairKey) -> bool {
        self.orders.iter().any(|(hash, (k, _, _))| {
            *k == key && !self.statuses.get(hash).is_some_and(|s| s.terminal())
        })
    }
}

#[derive(Default)]
pub struct Tail {
    offset: u64,
    inode: Option<(u64, u64)>,
    pub index: Index,
    pub caught_up: bool,
}
impl Tail {
    pub fn poll(&mut self, path: &Path) -> Result<()> {
        let file = File::open(path)?;
        let meta = file.metadata()?;
        let id = (meta.dev(), meta.ino());
        if self.inode != Some(id) || meta.len() < self.offset {
            *self = Self {
                inode: Some(id),
                ..Self::default()
            };
        }
        self.caught_up = false;
        let start = self.offset;
        while self.offset + 36 <= meta.len() && self.offset - start < 4 * 1024 * 1024 {
            let mut header = [0u8; 36];
            file.read_exact_at(&mut header, self.offset)?;
            let n = u32::from_le_bytes(header[..4].try_into()?) as usize;
            ensure!(n < 16 * 1024 * 1024, "journal record too large");
            if self.offset + 36 + n as u64 > meta.len() {
                break;
            }
            let mut bytes = vec![0; n];
            file.read_exact_at(&mut bytes, self.offset + 36)?;
            ensure!(
                Sha256::digest(&bytes)[..] == header[4..],
                "journal checksum mismatch"
            );
            self.index.apply(serde_json::from_slice(&bytes)?)?;
            self.offset += 36 + n as u64;
        }
        self.caught_up = self.offset == meta.len();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    fn encoded() -> Vec<u8> {
        let bytes =
            serde_json::to_vec(&crate::journal::record("x".into(), "ignored", 0).unwrap()).unwrap();
        [
            ((bytes.len() as u32).to_le_bytes()).to_vec(),
            Sha256::digest(&bytes).to_vec(),
            bytes,
        ]
        .concat()
    }
    #[test]
    fn incomplete_tail_never_truncated_and_resumes() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("wal");
        let bytes = encoded();
        std::fs::write(&p, &bytes[..40]).unwrap();
        let mut tail = Tail::default();
        tail.poll(&p).unwrap();
        assert!(!tail.caught_up);
        assert_eq!(std::fs::metadata(&p).unwrap().len(), 40);
        File::options()
            .append(true)
            .open(&p)
            .unwrap()
            .write_all(&bytes[40..])
            .unwrap();
        tail.poll(&p).unwrap();
        assert!(tail.caught_up);
        assert_eq!(tail.offset, bytes.len() as u64);
        tail.poll(&p).unwrap();
        assert_eq!(tail.offset, bytes.len() as u64);
    }
    #[test]
    fn corrupt_checksum_is_not_silently_skipped() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("wal");
        let mut b = encoded();
        b[10] ^= 1;
        std::fs::write(&p, b).unwrap();
        assert!(Tail::default().poll(&p).is_err());
    }
}
