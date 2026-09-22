//! Real local signing + fsync + actor scheduling, with an in-memory transport.
//! This binary contains NO real transport construction and reads NO credentials.
use alloy::primitives::U256;
use async_trait::async_trait;
use hold_arb::{
    broker::{Broker, Event, LocalSign},
    execution::{RateLimit, Submit},
    journal::Journal,
    reconcile::Status,
    telemetry::percentiles,
    types::*,
    venues::{Observation, Secrets, SignedLeg},
};
use std::{collections::HashMap, sync::Arc, time::Duration};
struct NoNetwork {
    tx: crossbeam_channel::Sender<(String, usize, u64, u64, u64)>,
}
#[async_trait]
impl Submit for NoNetwork {
    async fn once(&self, o: &SignedLeg) -> Observation {
        let now = mono_ns();
        self.tx
            .send((
                o.intent.id(),
                o.venue.index(),
                o.intent.signal_ns,
                o.signed_ns,
                now,
            ))
            .unwrap();
        Observation {
            venue: o.venue,
            hash: o.hash.clone(),
            status: Status::Rejected,
            send_ns: now,
            response_ns: mono_ns(),
            http: None,
            response: serde_json::json!({"mock_transport":true}),
        }
    }
}
fn main() {
    let dir = tempfile::tempdir().unwrap();
    let (j, r) = Journal::start(&dir.path().join("bench.wal")).unwrap();
    let secret = Arc::new(Secrets {
        signer: "1111111111111111111111111111111111111111111111111111111111111111"
            .parse()
            .unwrap(),
        account: "0x2222222222222222222222222222222222222222"
            .parse()
            .unwrap(),
        api_key: "public-test-fixture".into(),
        api_secret: String::new(),
        passphrase: String::new(),
        jwt: String::new(),
    });
    let (tx, rx) = crossbeam_channel::bounded(128);
    let (et, er) = crossbeam_channel::bounded(1024);
    let b = Broker::start(
        [
            Arc::new(LocalSign {
                secrets: secret.clone(),
                nonce: U256::ZERO,
            }),
            Arc::new(LocalSign {
                secrets: secret,
                nonce: U256::ZERO,
            }),
        ],
        [
            Arc::new(NoNetwork { tx: tx.clone() }),
            Arc::new(NoNetwork { tx }),
        ],
        j,
        &r,
        "BENCH_MOCK",
        [RateLimit {
            window_ns: 1,
            capacity: 10000,
            emergency_reserve: 2,
        }; 2],
        et,
    )
    .unwrap();
    let mut times = Vec::new();
    let mut skews = Vec::new();
    let mut before_signed = Vec::new();
    let mut after_signed = Vec::new();
    let base_window = utc_ns() / UNIT;
    for burst in 0..30 {
        let window = base_window - burst; // Distinct synthetic, currently open windows.
        let markets: [Arc<Market>; 2] = std::array::from_fn(|v| {
            Arc::new(Market {
                venue: if v == 0 { Venue::Predict } else { Venue::Poly },
                slug: "public-fixture".into(),
                market_id: "1".into(),
                window,
                end: window + 300,
                tokens: ["123456789".into(), "9".into()],
                raw: serde_json::json!({}),
                tick: Fixed(10_000_000),
                min_size: Fixed(UNIT / 100),
                min_cash: Fixed(0),
                size_step: Fixed(UNIT / 100),
                fee_rate: Fixed(20_000_000),
                neg_risk: false,
                yield_bearing: false,
                trading_verified: true,
            })
        });
        for d in [Direction::PredictYes, Direction::PredictNo] {
            for tier in 0..10 {
                let i = Intent {
                    key: PairKey {
                        window,
                        direction: d,
                        tier,
                    },
                    kind: IntentKind::Entry,
                    attempt: 0,
                    legs: std::array::from_fn(|v| {
                        Some(Leg {
                            venue: markets[v].venue,
                            outcome: d.outcomes()[v],
                            quantity: FIVE,
                            price: 400_000_000,
                            cash_reserved: 2 * UNIT + 100_000_000,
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
                b.try_submit(i, markets.clone()).unwrap();
            }
        }
        let mut pair: HashMap<String, [u64; 2]> = HashMap::new();
        for _ in 0..40 {
            let (id, v, start, signed, end) = rx.recv_timeout(Duration::from_secs(10)).unwrap();
            if burst > 0 {
                times.push(end - start);
                before_signed.push(signed - start);
                after_signed.push(end - signed);
            }
            pair.entry(id).or_default()[v] = end;
        }
        if burst > 0 {
            for p in pair.values() {
                skews.push(p[0].abs_diff(p[1]));
            }
        }
        let mut closed = 0;
        while closed < 20 {
            match er.recv_timeout(Duration::from_secs(10)).unwrap() {
                Event::Failure { code, .. } => panic!("pipeline failure: {code}"),
                Event::Update(hold_arb::coordinator::Update::EntryTerminal { .. }) => closed += 1,
                _ => {}
            }
        }
    }
    println!("{}",serde_json::to_string_pretty(&serde_json::json!({"mode":"MOCK_NO_NETWORK","public_fixture_signer_only":true,"real_orders":0,"measured_groups":580,"burst_groups":20,"signal_to_mock_transport_ns_p50_p95_p99_max":percentiles(times),"signal_to_signed_ns_p50_p95_p99_max":percentiles(before_signed),"signed_to_mock_transport_ns_p50_p95_p99_max":percentiles(after_signed),"leg_dispatch_skew_ns_p50_p95_p99_max":percentiles(skews),"includes":["dedicated signing pools","claim and both signed legs in one fsync","dispatch scheduling"],"excludes":["market WS and IPC","HTTP TLS socket send","exchange acceptance or matching","real key rate limits"]})).unwrap());
}
