use crate::types::*;
use anyhow::{Result, ensure};
use rusqlite::{Connection, params};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap},
    fs::File,
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

#[derive(Clone)]
pub enum ArchiveEvent {
    Market(Box<Market>),
    Frame(Frame),
    Event {
        venue: String,
        slug: String,
        kind: String,
        detail: String,
    },
}
#[derive(Clone)]
pub struct Recorder {
    tx: crossbeam_channel::Sender<ArchiveEvent>,
    pub dropped: Arc<AtomicU64>,
    pub failed: Arc<AtomicU64>,
    join: Arc<std::sync::Mutex<Option<std::thread::JoinHandle<()>>>>,
}
impl Recorder {
    pub fn send(&self, e: ArchiveEvent) {
        if self.tx.try_send(e).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub fn start(dir: &Path, capacity: usize, round_limit: usize, min_free: u64) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let (tx, rx) = crossbeam_channel::bounded(capacity);
        let dropped = Arc::new(AtomicU64::new(0));
        let d = dropped.clone();
        let failed = Arc::new(AtomicU64::new(0));
        let failure = failed.clone();
        let dir = dir.to_owned();
        let join = std::thread::Builder::new()
            .name("history-writer".into())
            .spawn(move || {
                let run = || -> Result<()> {
                    let mut w = Writer::open(&dir, round_limit, min_free)?;
                    let mut seen_drop = 0;
                    loop {
                        match rx.recv_timeout(std::time::Duration::from_millis(200)) {
                            Ok(e) => w.write(e)?,
                            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {}
                            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                                w.flush()?;
                                return Ok(());
                            }
                        }
                        let n = d.load(Ordering::Relaxed);
                        if n != seen_drop {
                            w.event(
                                "system",
                                "",
                                "archive_gap",
                                &format!("dropped_events={}", n - seen_drop),
                            )?;
                            seen_drop = n;
                        }
                        w.maintain()?;
                        if w.compression_failed.load(Ordering::Acquire) > 0 {
                            // Keep collecting/writing; report background compression failures.
                            failure.store(1, Ordering::Release);
                        }
                    }
                };
                if let Err(e) = run() {
                    failure.store(1, Ordering::Release);
                    eprintln!("archive stopped: {e}");
                }
            })?;
        Ok(Self {
            tx,
            dropped,
            failed,
            join: Arc::new(std::sync::Mutex::new(Some(join))),
        })
    }
    pub fn finish(self) -> Result<()> {
        let Self { tx, join, .. } = self;
        drop(tx);
        if let Some(j) = join.lock().unwrap().take() {
            j.join()
                .map_err(|_| anyhow::anyhow!("history writer panic"))?;
        }
        Ok(())
    }
}
type LastQuotes = HashMap<(usize, u64, usize), (u64, u64, u64, u64)>;
pub struct Writer {
    dir: PathBuf,
    path: PathBuf,
    db: Connection,
    rounds: BTreeSet<u64>,
    limit: usize,
    markets: HashMap<(usize, u64), Market>,
    last: LastQuotes,
    compress: crossbeam_channel::Sender<PathBuf>,
    last_flush: u64,
    min_free: u64,
    pending: usize,
    compression_failed: Arc<AtomicU64>,
}
const SCHEMA_SQL: &str = "CREATE TABLE IF NOT EXISTS rounds(window_start INTEGER PRIMARY KEY); CREATE TABLE IF NOT EXISTS quotes(id INTEGER PRIMARY KEY,venue TEXT,slug TEXT,market_id TEXT,window_start INTEGER,window_end INTEGER,outcome TEXT,token_id TEXT,source_ts_ms INTEGER,recv_ts_ns INTEGER,recv_mono_ns INTEGER,connection_id TEXT,bid_price TEXT,bid_size TEXT,ask_price TEXT,ask_size TEXT,derived INTEGER,in_window INTEGER,trigger TEXT); CREATE INDEX IF NOT EXISTS quotes_lookup ON quotes(venue,slug,outcome,recv_ts_ns); CREATE TABLE IF NOT EXISTS markets(venue TEXT,slug TEXT,metadata TEXT,PRIMARY KEY(venue,slug)); CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY,recv_ts_ns INTEGER,venue TEXT,slug TEXT,kind TEXT,detail TEXT);";
fn open_db(p: &Path) -> Result<Connection> {
    let c = Connection::open(p)?;
    c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
    c.execute_batch(SCHEMA_SQL)?;
    c.execute_batch("BEGIN IMMEDIATE")?;
    Ok(c)
}
impl Writer {
    pub fn open(dir: &Path, limit: usize, min_free: u64) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join("active.sqlite");
        let db = open_db(&path)?;
        let rounds = db
            .prepare("SELECT window_start FROM rounds")?
            .query_map([], |r| r.get::<_, u64>(0))?
            .collect::<std::result::Result<BTreeSet<_>, _>>()?;
        let (tx, rx) = crossbeam_channel::bounded::<PathBuf>(8);
        let errdir = dir.to_owned();
        let compression_failed = Arc::new(AtomicU64::new(0));
        let compressor_status = compression_failed.clone();
        std::thread::Builder::new()
            .name("gzip-archive".into())
            .spawn(move || {
                while let Ok(p) = rx.recv() {
                    if let Err(e) = compress_file(&p) {
                        compressor_status.fetch_add(1, Ordering::Release);
                        let _ = std::fs::write(
                            errdir.join("compression-error.txt"),
                            format!("{}: {e}", p.display()),
                        );
                    }
                }
            })?;
        for e in std::fs::read_dir(dir)? {
            let p = e?.path();
            if p.to_string_lossy().ends_with(".sealed.sqlite") {
                tx.try_send(p)
                    .map_err(|_| anyhow::anyhow!("too many unfinished archives"))?;
            }
        }
        Ok(Self {
            dir: dir.to_owned(),
            path,
            db,
            rounds,
            limit,
            markets: HashMap::new(),
            last: HashMap::new(),
            compress: tx,
            last_flush: mono_ns(),
            min_free,
            pending: 0,
            compression_failed,
        })
    }
    pub fn event(&mut self, v: &str, s: &str, k: &str, d: &str) -> Result<()> {
        self.db.execute(
            "INSERT INTO events(recv_ts_ns,venue,slug,kind,detail) VALUES(?,?,?,?,?)",
            params![utc_ns(), v, s, k, d],
        )?;
        self.pending += 1;
        Ok(())
    }
    fn metadata(&self, m: &Market) -> Result<()> {
        let tokens = serde_json::json!({"YES":m.tokens[0],"NO":m.tokens[1]});
        let metadata = serde_json::json!({"venue":m.venue.name(),"slug":m.slug,"market_id":m.market_id,"window_start":m.window,"window_end":m.end,"tokens":tokens,"raw":m.raw});
        self.db.execute(
            "INSERT OR REPLACE INTO markets VALUES(?,?,?)",
            params![m.venue.name(), m.slug, serde_json::to_string(&metadata)?],
        )?;
        Ok(())
    }
    pub fn write(&mut self, e: ArchiveEvent) -> Result<()> {
        match e {
            ArchiveEvent::Market(m) => {
                self.metadata(&m)?;
                self.markets.insert((m.venue.index(), m.window), *m);
            }
            ArchiveEvent::Event {
                venue,
                slug,
                kind,
                detail,
            } => self.event(&venue, &slug, &kind, &detail)?,
            ArchiveEvent::Frame(f) => {
                let now = f.books.iter().map(|b| b.recv_ns).max().unwrap_or(0) / UNIT;
                let active = f.window <= now && now < f.end;
                if active && !self.rounds.contains(&f.window) {
                    if self.rounds.len() >= self.limit {
                        self.rotate()?;
                    }
                    self.rounds.insert(f.window);
                    self.db
                        .execute("INSERT OR IGNORE INTO rounds VALUES(?)", [f.window])?;
                }
                let Some(m) = self.markets.get(&(f.venue as usize, f.window)) else {
                    return Ok(());
                };
                for (i, b) in f.books.iter().enumerate() {
                    let key = (f.venue as usize, f.window, i);
                    if b.valid == 0 {
                        if self.last.remove(&key).is_some() {
                            self.db.execute("INSERT INTO events(recv_ts_ns,venue,slug,kind,detail) VALUES(?,?,?,?,?)",params![utc_ns(),m.venue.name(),m.slug,"quote_invalid",format!("outcome={i},boot={},epoch={},seq={},last_valid_recv_ns={}",f.boot,f.epoch,f.seq,b.recv_ns)])?;
                            self.pending += 1;
                        }
                        continue;
                    }
                    let value = (b.bid, b.bid_size, b.ask, b.ask_size);
                    if self.last.get(&key) == Some(&value) {
                        continue;
                    }
                    self.last.insert(key, value);
                    self.db.execute("INSERT INTO quotes(venue,slug,market_id,window_start,window_end,outcome,token_id,source_ts_ms,recv_ts_ns,recv_mono_ns,connection_id,bid_price,bid_size,ask_price,ask_size,derived,in_window,trigger) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",params![m.venue.name(),m.slug,m.market_id,f.window,f.end,if i==0{"YES"}else{"NO"},m.tokens[i],b.source_ms,b.recv_ns,b.mono_ns,format!("{}-{}",f.boot,f.epoch),Fixed(b.bid).to_string(),Fixed(b.bid_size).to_string(),Fixed(b.ask).to_string(),Fixed(b.ask_size).to_string(),i64::from(f.venue==0&&i==1),i64::from(active),"bbo_change"])?;
                    self.pending += 1;
                }
            }
        }
        Ok(())
    }
    pub fn flush(&mut self) -> Result<()> {
        self.db.execute_batch("COMMIT;BEGIN IMMEDIATE")?;
        self.pending = 0;
        self.last_flush = mono_ns();
        Ok(())
    }
    pub fn maintain(&mut self) -> Result<()> {
        if mono_ns().saturating_sub(self.last_flush) > UNIT || self.pending >= 500 {
            ensure!(
                fs2::available_space(&self.dir)? > self.min_free,
                "disk reserve reached"
            );
            self.flush()?;
        }
        if self.rounds.len() >= self.limit
            && self
                .rounds
                .last()
                .is_some_and(|s| utc_ns() / UNIT >= s + 300)
        {
            self.rotate()?;
        }
        Ok(())
    }
    pub fn rotate(&mut self) -> Result<()> {
        if self.rounds.is_empty() {
            return Ok(());
        }
        self.db
            .execute_batch("COMMIT; PRAGMA wal_checkpoint(TRUNCATE);")?;
        let sealed = self.dir.join(format!(
            "quotes-{}-{}-{}.sealed.sqlite",
            self.rounds.first().unwrap(),
            self.rounds.last().unwrap(),
            uuid::Uuid::new_v4().simple()
        ));
        // Close before renaming, then switch writer before handing off compression.
        let dummy = Connection::open_in_memory()?;
        let old = std::mem::replace(&mut self.db, dummy);
        drop(old);
        std::fs::rename(&self.path, &sealed)?;
        self.db = open_db(&self.path)?;
        self.rounds.clear();
        self.last.clear();
        for m in self.markets.values() {
            self.metadata(m)?;
        }
        self.compress
            .try_send(sealed)
            .map_err(|_| anyhow::anyhow!("compression backlog; sealed source retained"))?;
        Ok(())
    }
}
pub fn compress_file(path: &Path) -> Result<()> {
    let final_path = PathBuf::from(format!("{}.gz", path.display()));
    let tmp = PathBuf::from(format!("{}.partial", final_path.display()));
    let mut input = File::open(path)?;
    let mut encoder =
        flate2::write::GzEncoder::new(File::create(&tmp)?, flate2::Compression::new(6));
    let mut hash = Sha256::new();
    let mut buf = [0; 65536];
    loop {
        let n = input.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
        encoder.write_all(&buf[..n])?;
    }
    encoder.finish()?.sync_all()?;
    let expected = hash.finalize();
    let mut check = flate2::read::GzDecoder::new(File::open(&tmp)?);
    let mut hash = Sha256::new();
    loop {
        let n = check.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
    }
    ensure!(hash.finalize() == expected, "archive verification failed");
    let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let integrity: String = db.query_row("PRAGMA quick_check", [], |r| r.get(0))?;
    ensure!(integrity == "ok", "SQLite integrity failed");
    let rows: u64 = db.query_row("SELECT count(*) FROM quotes", [], |r| r.get(0))?;
    let rounds: u64 = db.query_row("SELECT count(*) FROM rounds", [], |r| r.get(0))?;
    drop(db);
    std::fs::rename(&tmp, &final_path)?;
    let manifest = serde_json::json!({"sha256_uncompressed":hex::encode(expected),"quotes":rows,"rounds":rounds,"verified":true});
    let mp = PathBuf::from(format!("{}.json", final_path.display()));
    std::fs::write(&mp, serde_json::to_vec_pretty(&manifest)?)?;
    File::open(&mp)?.sync_all()?;
    File::open(path.parent().unwrap())?.sync_all()?;
    std::fs::remove_file(path)?;
    Ok(())
}
