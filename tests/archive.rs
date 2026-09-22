use hold_arb::{
    archive::{ArchiveEvent, Writer, compress_file},
    types::*,
};
use rusqlite::Connection;
fn market(v: Venue, w: u64) -> Market {
    Market {
        venue: v,
        slug: format!("btc-updown-5m-{w}"),
        market_id: "1".into(),
        window: w,
        end: w + 300,
        tokens: ["1".into(), "2".into()],
        raw: serde_json::json!({}),
        tick: Fixed(10_000_000),
        min_size: Fixed(UNIT),
        min_cash: Fixed(0),
        size_step: Fixed(10_000_000),
        fee_rate: Fixed(0),
        neg_risk: false,
        yield_bearing: false,
        trading_verified: false,
    }
}
#[test]
fn quantities_and_prewarm_round_count() {
    let d = tempfile::tempdir().unwrap();
    let mut w = Writer::open(d.path(), 60, 0).unwrap();
    let start = utc_ns() / UNIT / 300 * 300;
    for v in [Venue::Predict, Venue::Poly] {
        w.write(ArchiveEvent::Market(Box::new(market(v, start))))
            .unwrap();
        w.write(ArchiveEvent::Market(Box::new(market(v, start + 300))))
            .unwrap();
    }
    let mut f = Frame {
        window: start,
        end: start + 300,
        books: [Bbo {
            bid: 400_000_000,
            ask: 500_000_000,
            bid_size: FIVE,
            ask_size: FIVE,
            valid: 1,
            recv_ns: utc_ns(),
            source_ms: utc_ns() / 1_000_000,
            ..Default::default()
        }; 2],
        ..Default::default()
    };
    w.write(ArchiveEvent::Frame(f)).unwrap();
    w.write(ArchiveEvent::Frame(f)).unwrap();
    f.books[0].bid_size += UNIT;
    w.write(ArchiveEvent::Frame(f)).unwrap();
    f.venue = 1;
    w.write(ArchiveEvent::Frame(f)).unwrap();
    f.window += 300;
    f.end += 300;
    w.write(ArchiveEvent::Frame(f)).unwrap();
    w.flush().unwrap();
    let db = Connection::open(d.path().join("active.sqlite")).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM rounds", [], |r| r.get::<_, u64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM quotes", [], |r| r.get::<_, u64>(0))
            .unwrap(),
        7
    );
}
#[test]
fn invalid_gap_forces_same_price_recovery_record() {
    let d = tempfile::tempdir().unwrap();
    let mut w = Writer::open(d.path(), 60, 0).unwrap();
    let start = utc_ns() / UNIT / 300 * 300;
    w.write(ArchiveEvent::Market(Box::new(market(Venue::Poly, start))))
        .unwrap();
    let mut f = Frame {
        venue: 1,
        window: start,
        end: start + 300,
        books: [Bbo {
            bid: 400_000_000,
            ask: 500_000_000,
            bid_size: FIVE,
            ask_size: FIVE,
            valid: 1,
            recv_ns: utc_ns(),
            ..Default::default()
        }; 2],
        ..Default::default()
    };
    w.write(ArchiveEvent::Frame(f)).unwrap();
    f.books[0].valid = 0;
    w.write(ArchiveEvent::Frame(f)).unwrap();
    w.write(ArchiveEvent::Frame(f)).unwrap();
    f.books[0].valid = 1;
    w.write(ArchiveEvent::Frame(f)).unwrap();
    w.flush().unwrap();
    let db = Connection::open(d.path().join("active.sqlite")).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM events WHERE kind='quote_invalid'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM quotes", [], |r| r.get::<_, u64>(0))
            .unwrap(),
        3
    );
}

#[test]
fn incomplete_compression_restarts_from_sealed_source() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("recovery.sealed.sqlite");
    let db = Connection::open(&p).unwrap();
    db.execute_batch("CREATE TABLE quotes(id INTEGER);CREATE TABLE rounds(window_start INTEGER);INSERT INTO quotes VALUES(9);INSERT INTO rounds VALUES(1);").unwrap();
    drop(db);
    std::fs::write(
        d.path().join("recovery.sealed.sqlite.gz.partial"),
        b"interrupted output",
    )
    .unwrap();
    let _writer = Writer::open(d.path(), 60, 0).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while p.exists() {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let mut decoder = flate2::read::GzDecoder::new(
        std::fs::File::open(d.path().join("recovery.sealed.sqlite.gz")).unwrap(),
    );
    let mut data = Vec::new();
    std::io::Read::read_to_end(&mut decoder, &mut data).unwrap();
    assert!(data.starts_with(b"SQLite format 3"));
    assert!(d.path().join("recovery.sealed.sqlite.gz.json").exists());
}

#[test]
fn disk_reserve_and_compression_errors_are_observable() {
    use hold_arb::archive::Recorder;
    use std::sync::atomic::Ordering;
    let d = tempfile::tempdir().unwrap();
    let rec = Recorder::start(d.path(), 8, 60, u64::MAX).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(4);
    while rec.failed.load(Ordering::Acquire) == 0 {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    rec.finish().unwrap();
    let d = tempfile::tempdir().unwrap();
    let source = d.path().join("invalid.sealed.sqlite");
    std::fs::write(&source, b"not sqlite").unwrap();
    let rec = Recorder::start(d.path(), 8, 60, 0).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(4);
    while rec.failed.load(Ordering::Acquire) == 0 {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(source.exists());
    assert!(d.path().join("compression-error.txt").exists());
    rec.finish().unwrap();
}
#[test]
fn gzip_verified_against_source() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("t.sealed.sqlite");
    let db = Connection::open(&p).unwrap();
    db.execute_batch("CREATE TABLE quotes(id INTEGER);CREATE TABLE rounds(window_start INTEGER);INSERT INTO quotes VALUES(1);INSERT INTO rounds VALUES(1);").unwrap();
    drop(db);
    let source = std::fs::read(&p).unwrap();
    compress_file(&p).unwrap();
    assert!(!p.exists());
    let gz = std::fs::read(d.path().join("t.sealed.sqlite.gz")).unwrap();
    let mut reader = flate2::read::GzDecoder::new(&gz[..]);
    let mut output = Vec::new();
    std::io::Read::read_to_end(&mut reader, &mut output).unwrap();
    assert_eq!(source, output);
}
#[test]
fn sixty_rounds_then_switch_while_compressing() {
    let d = tempfile::tempdir().unwrap();
    let mut w = Writer::open(d.path(), 60, 0).unwrap();
    for n in 0..61 {
        let start = 1000 + n * 300;
        for v in [Venue::Predict, Venue::Poly] {
            w.write(ArchiveEvent::Market(Box::new(market(v, start))))
                .unwrap();
            w.write(ArchiveEvent::Frame(Frame {
                venue: v.index() as u64,
                window: start,
                end: start + 300,
                books: [Bbo {
                    bid: UNIT / 3,
                    ask: UNIT / 2,
                    bid_size: FIVE,
                    ask_size: FIVE,
                    valid: 1,
                    recv_ns: (start + 1) * UNIT,
                    ..Default::default()
                }; 2],
                ..Default::default()
            }))
            .unwrap();
        }
        if n == 58 || n == 59 {
            w.flush().unwrap();
            let db = Connection::open(d.path().join("active.sqlite")).unwrap();
            assert_eq!(
                db.query_row("SELECT count(*) FROM rounds", [], |r| r.get::<_, u64>(0))
                    .unwrap(),
                n + 1
            );
        }
    }
    w.flush().unwrap();
    let db = Connection::open(d.path().join("active.sqlite")).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM rounds", [], |r| r.get::<_, u64>(0))
            .unwrap(),
        1
    );
    let mut ready = false;
    for _ in 0..100 {
        ready = std::fs::read_dir(d.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .any(|e| e.path().to_string_lossy().ends_with(".gz.json"));
        if ready {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(ready);
}
