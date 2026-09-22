//! Real localhost keep-alive HTTP: no venue credentials and no exchange requests.
use anyhow::Result;
use async_trait::async_trait;
use hold_arb::{
    execution::{Dispatch, PreparedPair, RateLimit, Submit},
    journal::Journal,
    reconcile::Status,
    types::*,
    venues::{Observation, SignedLeg},
};
use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

fn local_http() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .no_proxy()
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(5))
        .build()?)
}
struct Server {
    url: String,
    requests: crossbeam_channel::Receiver<(u64, String)>,
    release: Arc<AtomicBool>,
    close_posts: Arc<AtomicBool>,
}
impl Server {
    fn start(block_warm: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (tx, requests) = crossbeam_channel::unbounded();
        let release = Arc::new(AtomicBool::new(!block_warm));
        let gate = release.clone();
        let close_posts = Arc::new(AtomicBool::new(false));
        let close = close_posts.clone();
        std::thread::spawn(move || {
            for (id, s) in listener.incoming().enumerate() {
                let Ok(mut s) = s else { break };
                let tx = tx.clone();
                let gate = gate.clone();
                let close = close.clone();
                std::thread::spawn(move || {
                    loop {
                        let mut head = Vec::new();
                        let mut byte = [0];
                        while !head.ends_with(b"\r\n\r\n") {
                            if s.read_exact(&mut byte).is_err() {
                                return;
                            }
                            head.push(byte[0]);
                        }
                        let head = String::from_utf8(head).unwrap();
                        let line = head.lines().next().unwrap().to_owned();
                        let n = head
                            .lines()
                            .find_map(|l| {
                                l.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .and_then(|s| s.trim().parse::<usize>().ok())
                            })
                            .unwrap_or(0);
                        let mut body = vec![0; n];
                        if s.read_exact(&mut body).is_err() {
                            return;
                        }
                        if tx.send((id as u64, line.clone())).is_err() {
                            return;
                        }
                        if line.starts_with("POST /order") && close.load(Ordering::Acquire) {
                            return;
                        }
                        if line.contains("/warm ") {
                            while !gate.load(Ordering::Acquire) {
                                std::thread::sleep(Duration::from_millis(2));
                            }
                        }
                        if s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok").is_err(){return;}
                    }
                });
            }
        });
        Self {
            url,
            requests,
            release,
            close_posts,
        }
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.release.store(true, Ordering::Release);
    }
}
struct HttpSubmit {
    client: hold_arb::http_owner::OwnedClient,
    url: String,
    warmed: AtomicU64,
}
#[async_trait]
impl Submit for HttpSubmit {
    async fn warm(&self) -> Result<()> {
        self.client
            .client()?
            .get(format!("{}/warm", self.url))
            .send()
            .await?
            .bytes()
            .await?;
        self.warmed.fetch_add(1, Ordering::Release);
        Ok(())
    }
    async fn once(&self, o: &SignedLeg) -> Observation {
        let send_ns = mono_ns();
        let r = self
            .client
            .client()
            .unwrap()
            .post(format!("{}/order", self.url))
            .body("{}")
            .send()
            .await;
        let (status, http) = match r {
            Ok(r) => (Status::Accepted, Some(r.status().as_u16())),
            Err(_) => (Status::Unknown, None),
        };
        Observation {
            venue: o.venue,
            hash: o.hash.clone(),
            status,
            send_ns,
            response_ns: mono_ns(),
            http,
            response: serde_json::json!({}),
        }
    }
}
fn pair(t: u8) -> PreparedPair {
    let i = Intent {
        key: PairKey {
            window: utc_ns() / UNIT / 300 * 300,
            direction: Direction::PredictYes,
            tier: t,
        },
        kind: IntentKind::Entry,
        attempt: 0,
        legs: std::array::from_fn(|v| {
            Some(Leg {
                venue: if v == 0 { Venue::Predict } else { Venue::Poly },
                outcome: 0,
                quantity: FIVE,
                price: UNIT / 2,
                cash_reserved: 3 * UNIT,
                entry_cash: None,
            })
        }),
        policy: ExitPolicy::Settlement,
        config_version: 1,
        signal_ns: mono_ns(),
        fill_based_tp: false,
        retry_missing_entry: false,
        signal_utc_ns: utc_ns(),
    };
    PreparedPair {
        intent: i,
        orders: std::array::from_fn(|v| {
            Some(SignedLeg {
                venue: i.legs[v].unwrap().venue,
                hash: format!("test-{t}-{v}"),
                body: "{}".into(),
                intent: i,
                leg: i.legs[v].unwrap(),
                signed_ns: mono_ns(),
                deadline_ns: mono_ns() + 10 * UNIT,
                deadline_utc_ns: utc_ns() + 10 * UNIT,
            })
        }),
    }
}
fn start(
    s: &Server,
) -> (
    Dispatch,
    Arc<HttpSubmit>,
    crossbeam_channel::Receiver<Observation>,
    tempfile::TempDir,
) {
    let tmp = tempfile::tempdir().unwrap();
    let (j, _) = Journal::start(&tmp.path().join("probe.wal")).unwrap();
    let (tx, rx) = crossbeam_channel::bounded(16);
    let a = Arc::new(HttpSubmit {
        client: hold_arb::http_owner::OwnedClient::with_factory(local_http),
        url: s.url.clone(),
        warmed: AtomicU64::new(0),
    });
    let b = Arc::new(HttpSubmit {
        client: hold_arb::http_owner::OwnedClient::with_factory(local_http),
        url: s.url.clone(),
        warmed: AtomicU64::new(0),
    });
    let d = Dispatch::start(
        [a.clone(), b],
        j,
        tx,
        [RateLimit {
            window_ns: 60 * UNIT,
            capacity: 60,
            emergency_reserve: 8,
        }; 2],
    )
    .unwrap();
    (d, a, rx, tmp)
}
#[test]
fn dispatch_warms_its_own_pool_and_reuses_after_creator_runtime_dropped() {
    let s = Server::start(false);
    let creator = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (d, a, rx, _tmp) = creator.block_on(async { start(&s) });
    drop(creator);
    let first = s
        .requests
        .recv_timeout(Duration::from_secs(2))
        .expect("dispatcher never started warm GET");
    assert!(first.1.starts_with("GET /warm"));
    let second = s.requests.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(second.1.starts_with("GET /warm"));
    let until = std::time::Instant::now() + Duration::from_secs(2);
    while a.warmed.load(Ordering::Acquire) == 0 {
        assert!(std::time::Instant::now() < until);
        std::thread::sleep(Duration::from_millis(2));
    }
    let caller = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    caller.block_on(d.submit(pair(1))).unwrap();
    for _ in 0..2 {
        let o = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(o.http, Some(200));
    }
    let posts = [
        s.requests.recv_timeout(Duration::from_secs(2)).unwrap(),
        s.requests.recv_timeout(Duration::from_secs(2)).unwrap(),
    ];
    assert!(posts.iter().all(|p| p.1.starts_with("POST /order")));
    assert!(posts.iter().all(|p| p.0 == first.0 || p.0 == second.0));
}
#[test]
fn slow_warmup_does_not_block_two_later_order_groups() {
    let s = Server::start(true);
    let (d, _a, rx, _tmp) = start(&s);
    for _ in 0..2 {
        assert!(
            s.requests
                .recv_timeout(Duration::from_secs(2))
                .expect("warmup absent")
                .1
                .starts_with("GET /warm")
        );
    }
    let caller = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    caller.block_on(async {
        d.submit(pair(1)).await.unwrap();
        d.submit(pair(2)).await.unwrap();
    });
    for _ in 0..4 {
        let o = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(o.http, Some(200));
    }
    assert!(!s.release.load(Ordering::Acquire));
    assert!(!d.failed.load(Ordering::Acquire));
}

#[test]
fn foreign_runtime_is_rejected_before_network_and_owner_remains_usable() {
    let s = Server::start(false);
    let pool = hold_arb::http_owner::OwnedClient::with_factory(local_http);
    let owner = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    owner.block_on(async {
        pool.client()
            .unwrap()
            .get(format!("{}/warm", s.url))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
    });
    let socket = s.requests.recv_timeout(Duration::from_secs(2)).unwrap().0;
    let other = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    other.block_on(async {
        assert!(pool.client().is_err());
    });
    assert!(s.requests.try_recv().is_err());
    owner.block_on(async {
        pool.client()
            .unwrap()
            .get(format!("{}/warm", s.url))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
    });
    assert_eq!(
        s.requests.recv_timeout(Duration::from_secs(2)).unwrap().0,
        socket
    );
}

#[test]
fn failed_http_response_is_unknown_and_never_reposts() {
    let s = Server::start(false);
    s.close_posts.store(true, Ordering::Release);
    let (d, _a, rx, tmp) = start(&s);
    for _ in 0..2 {
        assert!(
            s.requests
                .recv_timeout(Duration::from_secs(2))
                .unwrap()
                .1
                .starts_with("GET /warm")
        );
    }
    let caller = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    caller.block_on(d.submit(pair(1))).unwrap();
    for _ in 0..2 {
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(2)).unwrap().status,
            Status::Unknown
        );
    }
    for _ in 0..2 {
        assert!(
            s.requests
                .recv_timeout(Duration::from_secs(2))
                .unwrap()
                .1
                .starts_with("POST /order")
        );
    }
    assert!(caller.block_on(d.submit(pair(1))).is_err());
    assert!(s.requests.try_recv().is_err());
    let rows = hold_arb::journal::recover(&tmp.path().join("probe.wal"), false).unwrap();
    assert_eq!(
        rows.iter().filter(|r| r.kind == "durable_intent").count(),
        1
    );
    assert_eq!(rows.iter().filter(|r| r.kind == "observation").count(), 2);
}
