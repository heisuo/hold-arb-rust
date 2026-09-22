//! Single producer/single consumer shared-memory ring. File locks enforce role exclusivity.
//! Shared FUTEX_WAKE/FUTEX_WAIT works across independent systemd processes (no inherited fd).
use crate::types::{Frame, SCHEMA, mono_ns};
use anyhow::{Result, ensure};
use fs2::FileExt;
use memmap2::{MmapMut, MmapOptions};
use std::{
    fs::{File, OpenOptions},
    mem::size_of,
    path::Path,
    sync::atomic::{AtomicU32, AtomicU64, Ordering},
};

const MAGIC: u64 = 0x4841524252494e47;
#[repr(C, align(64))]
struct Header {
    magic: AtomicU64,
    schema: u64,
    capacity: u64,
    boot: u64,
    head: AtomicU64,
    tail: AtomicU64,
    dropped: AtomicU64,
    heartbeat: AtomicU64,
    wake: AtomicU32,
    _pad: [u8; 60],
}
pub struct Ring {
    map: MmapMut,
    _lock: File,
    producer: bool,
    capacity: u64,
    pub boot: u64,
}
// Ownership moves to one thread; not Sync. No aliasing to payload while it is being written.
unsafe impl Send for Ring {}
impl Ring {
    pub fn create(path: &Path, capacity: usize) -> Result<Self> {
        ensure!(
            capacity.is_power_of_two() && capacity >= 64,
            "invalid capacity"
        );
        std::fs::create_dir_all(path.parent().unwrap())?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.with_extension("producer.lockfile"))?;
        lock.try_lock_exclusive()?;
        // Publish a fresh inode: a restarted producer never mutates the consumer's old mapping.
        let tmp = path.with_extension("new");
        let f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&tmp)?;
        f.set_len((size_of::<Header>() + capacity * size_of::<Frame>()) as u64)?;
        let mut map = unsafe { MmapOptions::new().map_mut(&f)? };
        let boot = (uuid::Uuid::new_v4().as_u128() as u64).max(1);
        let h = Header {
            magic: AtomicU64::new(0),
            schema: SCHEMA,
            capacity: capacity as u64,
            boot,
            head: AtomicU64::new(0),
            tail: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            heartbeat: AtomicU64::new(mono_ns()),
            wake: AtomicU32::new(0),
            _pad: [0; 60],
        };
        // mmap is page aligned and zero-initialized; Header is initialized before publication.
        unsafe {
            std::ptr::write(map.as_mut_ptr().cast::<Header>(), h);
        }
        let ring = Self {
            map,
            _lock: lock,
            producer: true,
            capacity: capacity as u64,
            boot,
        };
        ring.header().magic.store(MAGIC, Ordering::Release);
        std::fs::rename(tmp, path)?;
        Ok(ring)
    }
    pub fn open(path: &Path) -> Result<Self> {
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.with_extension("consumer.lockfile"))?;
        lock.try_lock_exclusive()?;
        let f = OpenOptions::new().read(true).write(true).open(path)?;
        ensure!(
            f.metadata()?.len() >= size_of::<Header>() as u64,
            "short ring"
        );
        let map = unsafe { MmapOptions::new().map_mut(&f)? };
        let h = unsafe { &*map.as_ptr().cast::<Header>() };
        ensure!(
            h.magic.load(Ordering::Acquire) == MAGIC && h.schema == SCHEMA,
            "ring schema mismatch"
        );
        let capacity = h.capacity;
        let boot = h.boot;
        ensure!(
            capacity.is_power_of_two()
                && capacity >= 64
                && map.len() as u64
                    == size_of::<Header>() as u64 + capacity * size_of::<Frame>() as u64,
            "ring length mismatch"
        );
        // Restarting a reader skips the stale backlog. New live snapshots must be seen again.
        h.tail
            .store(h.head.load(Ordering::Acquire), Ordering::Release);
        Ok(Self {
            map,
            _lock: lock,
            producer: false,
            capacity,
            boot,
        })
    }
    fn header(&self) -> &Header {
        unsafe { &*self.map.as_ptr().cast::<Header>() }
    }
    pub fn push(&mut self, mut f: Frame) -> bool {
        assert!(self.producer);
        let h = self.header();
        let head = h.head.load(Ordering::Relaxed);
        let tail = h.tail.load(Ordering::Acquire);
        h.heartbeat.store(mono_ns(), Ordering::Release);
        if head.wrapping_sub(tail) >= self.capacity {
            h.dropped.fetch_add(1, Ordering::Release);
            return false;
        }
        f.boot = self.boot;
        let offset =
            size_of::<Header>() + (head & (self.capacity - 1)) as usize * size_of::<Frame>();
        // Producer owns this unpublished slot until head.store(Release).
        unsafe {
            std::ptr::write(self.map.as_mut_ptr().add(offset).cast::<Frame>(), f);
        }
        let h = self.header();
        h.head.store(head.wrapping_add(1), Ordering::Release);
        h.wake.fetch_add(1, Ordering::Release);
        unsafe {
            libc::syscall(
                libc::SYS_futex,
                &h.wake as *const AtomicU32,
                libc::FUTEX_WAKE,
                1,
            );
        }
        true
    }
    pub fn pop(&mut self) -> Option<Frame> {
        assert!(!self.producer);
        let h = self.header();
        let tail = h.tail.load(Ordering::Relaxed);
        let head = h.head.load(Ordering::Acquire);
        if tail == head {
            return None;
        }
        let offset =
            size_of::<Header>() + (tail & (self.capacity - 1)) as usize * size_of::<Frame>();
        // Release/acquire ownership ensures this read cannot race a producer write.
        let f = unsafe { std::ptr::read(self.map.as_ptr().add(offset).cast::<Frame>()) };
        h.tail.store(tail.wrapping_add(1), Ordering::Release);
        Some(f)
    }
    pub fn stats(&self) -> (u64, u64, u64) {
        let h = self.header();
        (
            h.dropped.load(Ordering::Acquire),
            h.heartbeat.load(Ordering::Acquire),
            h.head
                .load(Ordering::Acquire)
                .wrapping_sub(h.tail.load(Ordering::Acquire)),
        )
    }
    pub fn wait(&self, micros: i64) {
        let h = self.header();
        let before = h.wake.load(Ordering::Acquire);
        if h.head.load(Ordering::Acquire) != h.tail.load(Ordering::Acquire) {
            return;
        }
        let t = libc::timespec {
            tv_sec: 0,
            tv_nsec: micros * 1000,
        };
        unsafe {
            libc::syscall(
                libc::SYS_futex,
                &h.wake as *const AtomicU32,
                libc::FUTEX_WAIT,
                before,
                &t,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ordered_overflow_and_roles() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("p.ring");
        let mut w = Ring::create(&p, 64).unwrap();
        let mut r = Ring::open(&p).unwrap();
        assert!(Ring::open(&p).is_err());
        assert!(Ring::create(&p, 64).is_err());
        for n in 0..64 {
            assert!(w.push(Frame {
                seq: n,
                ..Default::default()
            }));
        }
        assert!(!w.push(Frame::default()));
        assert_eq!(r.stats().0, 1);
        for n in 0..64 {
            assert_eq!(r.pop().unwrap().seq, n);
        }
        assert!(r.pop().is_none());
    }
    #[test]
    fn concurrent_wrap() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("p.ring");
        let mut w = Ring::create(&p, 1024).unwrap();
        let mut r = Ring::open(&p).unwrap();
        let t = std::thread::spawn(move || {
            for n in 0..20_000 {
                while !w.push(Frame {
                    seq: n,
                    ..Default::default()
                }) {
                    std::thread::yield_now();
                }
            }
        });
        for n in 0..20_000 {
            let f = loop {
                if let Some(f) = r.pop() {
                    break f;
                }
                std::thread::yield_now();
            };
            assert_eq!(f.seq, n);
        }
        t.join().unwrap();
    }
}
