//! Observer only: no mmap mutation, consumer lock, tail update or futex operation.
use crate::types::{Frame, SCHEMA};
use anyhow::{Result, ensure};
use std::{collections::HashMap, fs::File, mem::size_of, os::unix::fs::FileExt, path::Path};

const HEADER: u64 = 128;
const MAGIC: u64 = 0x4841524252494e47;
#[derive(Default)]
pub struct Quotes {
    pub frames: HashMap<(u64, u64), Frame>,
    boots: [u64; 2],
}
fn word(b: &[u8], offset: usize) -> u64 {
    u64::from_ne_bytes(b[offset..offset + 8].try_into().unwrap())
}
impl Quotes {
    pub fn poll(&mut self, path: &Path, venue: usize) -> Result<()> {
        let file = File::open(path)?;
        let mut h = [0; HEADER as usize];
        file.read_exact_at(&mut h, 0)?;
        let cap = word(&h, 16);
        let boot = word(&h, 24);
        let head = word(&h, 32);
        ensure!(word(&h, 0) == MAGIC && word(&h, 8) == SCHEMA, "ring schema");
        ensure!(
            cap.is_power_of_two() && (64..=1_048_576).contains(&cap),
            "ring capacity"
        );
        ensure!(
            file.metadata()?.len() == HEADER + cap * size_of::<Frame>() as u64,
            "ring length"
        );
        if self.boots[venue] != boot {
            self.frames.retain(|(v, _), _| *v != venue as u64);
            self.boots[venue] = boot;
        }
        // Bounded ~384 KiB per venue/second. A missed/old book is unknown, never fabricated.
        let start = head.saturating_sub(cap.min(2048));
        let count = (head - start) as usize;
        let first = count.min((cap - (start & (cap - 1))) as usize);
        let mut bytes = vec![0u8; count * size_of::<Frame>()];
        file.read_exact_at(
            &mut bytes[..first * size_of::<Frame>()],
            HEADER + (start & (cap - 1)) * size_of::<Frame>() as u64,
        )?;
        if first < count {
            file.read_exact_at(&mut bytes[first * size_of::<Frame>()..], HEADER)?;
        }
        let mut after = [0; 8];
        file.read_exact_at(&mut after, 32)?;
        let after = u64::from_ne_bytes(after);
        ensure!(after >= head, "ring head reversed");
        for (offset, bytes) in bytes
            .as_chunks::<{ size_of::<Frame>() }>()
            .0
            .iter()
            .enumerate()
        {
            let n = start + offset as u64;
            let f = bytemuck::pod_read_unaligned::<Frame>(bytes);
            // Writer may be modifying its next unpublished slot at `after`.
            // Strict < cap excludes this slot as well as all potentially overwritten copies.
            if after - n >= cap
                || f.boot != boot
                || f.schema != SCHEMA
                || f.venue != venue as u64
                || f.end != f.window + 300
            {
                continue;
            }
            self.frames.insert((f.venue, f.window), f);
        }
        let now = crate::types::utc_ns() / 1_000_000_000;
        self.frames.retain(|(_, w), _| *w + 600 >= now);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ipc::Ring, types::*};
    #[test]
    fn observer_leaves_consumer_and_bytes_untouched_and_handles_restart() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("test.ring");
        let mut producer = Ring::create(&p, 64).unwrap();
        let mut consumer = Ring::open(&p).unwrap();
        let window = utc_ns() / UNIT / 300 * 300;
        let f = Frame {
            schema: SCHEMA,
            window,
            end: window + 300,
            ..Frame::default()
        };
        assert!(producer.push(f));
        let before = std::fs::read(&p).unwrap();
        let mut observer = Quotes::default();
        observer.poll(&p, 0).unwrap();
        assert_eq!(before, std::fs::read(&p).unwrap());
        assert_eq!(consumer.pop().unwrap().window, window);
        assert!(observer.frames.contains_key(&(0, window)));
        drop(producer);
        let _new = Ring::create(&p, 64).unwrap();
        observer.poll(&p, 0).unwrap();
        assert!(observer.frames.is_empty());
    }
}
