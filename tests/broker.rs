//! Full local actor integration. Mock transports never contact either exchange.
use anyhow::Result;
use async_trait::async_trait;
use hold_arb::{
    broker::{self, Broker, Event, Sign},
    coordinator::{Fact, Update},
    execution::{RateLimit, Submit},
    journal::{self, Journal},
    reconcile::{Fill, Status},
    types::*,
    venues::{Observation, SignedLeg},
};
use std::{sync::Arc, time::Duration};

struct Signer;
impl Sign for Signer {
    fn sign(&self, m: &Market, i: Intent) -> Result<SignedLeg> {
        Ok(SignedLeg {
            venue: m.venue,
            hash: format!("{}-{}", i.id(), m.venue.index()),
            body: "{}".into(),
            intent: i,
            leg: i.legs[m.venue.index()].unwrap(),
            signed_ns: mono_ns(),
            deadline_ns: 0,
            deadline_utc_ns: 0,
        })
    }
}
struct Mock {
    starts: crossbeam_channel::Sender<(SignedLeg, u64)>,
}
#[async_trait]
impl Submit for Mock {
    async fn once(&self, o: &SignedLeg) -> Observation {
        let send_ns = mono_ns();
        self.starts.send((o.clone(), send_ns)).unwrap();
        if o.intent.key.tier == 0 && o.intent.kind == IntentKind::Entry {
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        Observation {
            venue: o.venue,
            hash: o.hash.clone(),
            status: Status::Accepted,
            send_ns,
            response_ns: mono_ns(),
            http: Some(200),
            response: serde_json::json!({"mock":true}),
        }
    }
}
fn markets() -> [Arc<Market>; 2] {
    std::array::from_fn(|v| {
        Arc::new(Market {
            venue: if v == 0 { Venue::Predict } else { Venue::Poly },
            slug: "test".into(),
            market_id: "1".into(),
            window: 1000,
            end: 1300,
            tokens: ["1".into(), "2".into()],
            raw: serde_json::json!({}),
            tick: Fixed(10_000_000),
            min_size: Fixed(UNIT / 100),
            min_cash: Fixed(0),
            size_step: Fixed(UNIT / 100),
            fee_rate: Fixed(0),
            neg_risk: false,
            yield_bearing: false,
            trading_verified: true,
        })
    })
}
fn intent(tier: u8, direction: Direction) -> Intent {
    Intent {
        key: PairKey {
            window: 1000,
            direction,
            tier,
        },
        kind: IntentKind::Entry,
        attempt: 0,
        legs: std::array::from_fn(|v| {
            Some(Leg {
                venue: if v == 0 { Venue::Predict } else { Venue::Poly },
                outcome: direction.outcomes()[v],
                quantity: FIVE,
                price: 400_000_000,
                cash_reserved: 2 * UNIT,
                entry_cash: None,
            })
        }),
        policy: ExitPolicy::TakeProfit {
            bid_sum: Fixed(UNIT),
        },
        config_version: 1,
        signal_ns: mono_ns(),
        fill_based_tp: false,
        retry_missing_entry: false,
        signal_utc_ns: 1100 * UNIT,
    }
}
fn status(o: &SignedLeg, s: Status, filled: u64) -> Fact {
    Fact::Status {
        hash: o.hash.clone(),
        status: s,
        filled: Some(filled),
    }
}
fn fill(o: &SignedLeg) -> Fact {
    let buy = o.intent.kind == IntentKind::Entry;
    let fee = if buy && o.venue == Venue::Predict {
        90_000_000
    } else {
        0
    };
    Fact::Fill(Fill {
        anchor: None,
        exact: None,
        order_hash: o.hash.clone(),
        trade_id: o.hash.clone(),
        log_index: 0,
        gross: o.leg.quantity,
        fee_shares: fee,
        cash_debit: if buy {
            mul(o.leg.quantity, o.leg.price)
        } else {
            0
        },
        cash_credit: if buy {
            0
        } else {
            mul(o.leg.quantity, o.leg.price)
        },
        fee_cash: 0,
        confirmed: true,
        observed_ns: 1101 * UNIT,
    })
}
fn drain_until(rx: &crossbeam_channel::Receiver<Event>, mut done: impl FnMut(&Event) -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let e = rx
            .recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
            .unwrap();
        assert!(!matches!(&e,Event::Failure{code,..} if {eprintln!("failure: {code}");true}));
        if done(&e) {
            return;
        }
    }
}

#[test]
fn runtime_entry_fill_exit_and_restart_preserves_single_shot() {
    use hold_arb::{
        config::Config,
        live::Runtime,
        strategy::{Engine, IntentBatch},
    };
    let dir = tempfile::tempdir().unwrap();
    let mut c: Config = toml::from_str(include_str!("../config.080-tp097.toml")).unwrap();
    c.mode = "live".into();
    c.data_dir = dir.path().into();
    let path = c.namespace().join("intent.wal");
    let (j, records) = Journal::start(&path).unwrap();
    let (st, sr) = crossbeam_channel::bounded(16);
    let (ct, _cr) = crossbeam_channel::bounded(128);
    let mut runtime = Runtime::start(
        &c,
        j,
        &records,
        [Arc::new(Signer), Arc::new(Signer)],
        [
            Arc::new(Mock { starts: st.clone() }),
            Arc::new(Mock { starts: st }),
        ],
        ct,
    )
    .unwrap();
    let m = markets().map(|m| (*m).clone());
    runtime.add_market(m.clone());
    let mut engine = Engine::new(c.strategy.clone());
    engine.add_window(m.clone()).unwrap();
    engine.inflight = 1;
    engine.reserved = [2 * UNIT; 2];
    let i = intent(3, Direction::PredictYes);
    runtime.submit(&mut engine, i).unwrap();
    for _ in 0..2 {
        let (o, _) = sr.recv_timeout(Duration::from_secs(2)).unwrap();
        runtime.broker.fact(fill(&o), utc_ns()).unwrap();
        runtime
            .broker
            .fact(status(&o, Status::Filled, FIVE), utc_ns())
            .unwrap();
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while engine.held.is_empty() {
        runtime.poll(&mut engine, mono_ns(), utc_ns(), &mut IntentBatch::new());
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(engine.held[0].remaining, [4_910_000_000, FIVE]);
    let mut close = i;
    close.kind = IntentKind::TakeProfit;
    close.attempt = 1;
    for v in 0..2 {
        close.legs[v].as_mut().unwrap().quantity = engine.held[0].remaining[v];
    }
    runtime.submit(&mut engine, close).unwrap();
    for _ in 0..2 {
        let (o, _) = sr.recv_timeout(Duration::from_secs(2)).unwrap();
        runtime.broker.fact(fill(&o), utc_ns()).unwrap();
        runtime
            .broker
            .fact(status(&o, Status::Filled, o.leg.quantity), utc_ns())
            .unwrap();
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while engine.held[0].remaining != [0; 2] {
        runtime.poll(&mut engine, mono_ns(), utc_ns(), &mut IntentBatch::new());
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(1));
    }
    let records = journal::recover(&path, false).unwrap();
    let mut restored = Engine::new(c.strategy);
    restored.add_window(m).unwrap();
    let ledger = hold_arb::live_state::restore(&mut restored, &records, "live").unwrap();
    assert!(ledger.unresolved_hashes().is_empty());
    assert!(restored.windows[&1000].claims[0][3]);
    assert_eq!(restored.held[0].remaining, [0; 2]);
    assert_eq!(restored.held[0].exit_attempt, 1);
    assert!(sr.try_recv().is_err()); // Recovery did not produce another POST.
}

#[test]
fn signal_deadline_and_balance_race_are_rejected_locally() {
    use hold_arb::{config::Config, deadline, strategy::Engine};
    let m = markets();
    let mut i = intent(3, Direction::PredictYes);
    i.signal_ns = 100 * UNIT;
    i.signal_utc_ns = 1100 * UNIT;
    assert!(
        deadline::validate_signal(
            &m[0],
            i,
            100 * UNIT + 100_000_000,
            1100 * UNIT + 100_000_000
        )
        .is_ok()
    );
    assert!(
        deadline::validate_signal(
            &m[0],
            i,
            100 * UNIT + 500_000_000,
            1100 * UNIT + 500_000_000
        )
        .is_err()
    );
    assert!(deadline::validate_signal(&m[0], i, 100 * UNIT, 1300 * UNIT).is_err());
    let c: Config = toml::from_str(include_str!("../config.080-tp097.toml")).unwrap();
    let mut e = Engine::new(c.strategy);
    e.cash = [0; 2];
    assert!(!hold_arb::live_state::accept_balance(
        &mut e,
        0,
        1,
        [100 * UNIT; 2],
        100 * UNIT,
        100 * UNIT
    ));
    assert_eq!(e.cash, [0; 2]);
    assert!(hold_arb::live_state::accept_balance(
        &mut e,
        1,
        1,
        [100 * UNIT; 2],
        100 * UNIT,
        100 * UNIT
    ));
}
#[test]
fn twenty_groups_send_while_first_responses_wait_and_recover_without_resend() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("intent.wal");
    let (j, records) = Journal::start(&path).unwrap();
    let (st, sr) = crossbeam_channel::bounded(64);
    let (et, er) = crossbeam_channel::bounded(512);
    let b = Broker::start(
        [Arc::new(Signer), Arc::new(Signer)],
        [
            Arc::new(Mock { starts: st.clone() }),
            Arc::new(Mock { starts: st }),
        ],
        j,
        &records,
        "test",
        [RateLimit {
            window_ns: UNIT,
            capacity: 64,
            emergency_reserve: 4,
        }; 2],
        et,
    )
    .unwrap();
    for d in [Direction::PredictYes, Direction::PredictNo] {
        for t in 0..10 {
            b.try_submit(intent(t, d), markets()).unwrap();
        }
    }
    let mut starts = Vec::new();
    for _ in 0..40 {
        starts.push(sr.recv_timeout(Duration::from_secs(3)).unwrap());
    }
    let first = starts.iter().map(|x| x.1).min().unwrap();
    let last = starts.iter().map(|x| x.1).max().unwrap();
    assert!(
        last - first < 3 * UNIT,
        "later tiers serialized behind slow HTTP"
    );
    let mut accepted = 0;
    drain_until(&er, |e| {
        accepted += usize::from(matches!(e, Event::Observation(_)));
        accepted == 40
    });
    for (o, _) in &starts {
        b.fact(fill(o), 1101 * UNIT).unwrap();
        b.fact(status(o, Status::Filled, FIVE), 1101 * UNIT)
            .unwrap();
    }
    let mut terminal = 0;
    drain_until(&er, |e| {
        terminal += usize::from(matches!(
            e,
            Event::Update(Update::EntryTerminal { full: true, .. })
        ));
        terminal == 20
    });
    let r = broker::recover(&journal::recover(&path, false).unwrap(), "test").unwrap();
    assert_eq!(r.claims.len(), 20);
    assert_eq!(r.consumed.len(), 20);
    assert!(r.ledger.unresolved_hashes().is_empty());
    assert!(sr.try_recv().is_err()); // Replaying the journal has no transport.
}
#[test]
fn unknown_waits_then_one_sided_fill_unwinds_exact_net_and_accounts_once() {
    let dir = tempfile::tempdir().unwrap();
    let (j, r) = Journal::start(&dir.path().join("j")).unwrap();
    let (st, sr) = crossbeam_channel::bounded(16);
    let (et, er) = crossbeam_channel::bounded(64);
    let b = Broker::start(
        [Arc::new(Signer), Arc::new(Signer)],
        [
            Arc::new(Mock { starts: st.clone() }),
            Arc::new(Mock { starts: st }),
        ],
        j,
        &r,
        "test",
        [RateLimit {
            window_ns: UNIT,
            capacity: 64,
            emergency_reserve: 4,
        }; 2],
        et,
    )
    .unwrap();
    let i = intent(1, Direction::PredictYes);
    b.try_submit(i, markets()).unwrap();
    let mut orders = [
        sr.recv_timeout(Duration::from_secs(3)).unwrap().0,
        sr.recv_timeout(Duration::from_secs(3)).unwrap().0,
    ];
    orders.sort_by_key(|o| o.venue.index());
    let mut accepted = 0;
    drain_until(&er, |e| {
        accepted += usize::from(matches!(e, Event::Observation(_)));
        accepted == 2
    });
    b.fact(fill(&orders[0]), 1101 * UNIT).unwrap();
    b.fact(status(&orders[0], Status::Filled, FIVE), 1101 * UNIT)
        .unwrap();
    b.fact(
        Fact::Status {
            hash: orders[1].hash.clone(),
            status: Status::Unknown,
            filled: None,
        },
        1101 * UNIT,
    )
    .unwrap();
    drain_until(&er, |e| {
        matches!(e, Event::Update(Update::RecoveryPause(true)))
    });
    assert!(sr.try_recv().is_err());
    b.fact(status(&orders[1], Status::Cancelled, 0), 1102 * UNIT)
        .unwrap();
    let c: hold_arb::config::Config =
        toml::from_str(include_str!("../config.example.toml")).unwrap();
    let mut engine = hold_arb::strategy::Engine::new(c.strategy);
    engine.paused = true;
    engine.inflight = 1;
    engine.reserved = [2 * UNIT; 2];
    let ms = markets();
    engine
        .add_window([(*ms[0]).clone(), (*ms[1]).clone()])
        .unwrap();
    let now = mono_ns();
    let cached = Bbo {
        bid: 400_000_000,
        ask: 410_000_000,
        bid_size: 100 * UNIT,
        ask_size: 100 * UNIT,
        valid: 1,
        source_ms: 1_102_000,
        recv_ns: 1102 * UNIT,
        mono_ns: now,
    };
    let mut exits = hold_arb::strategy::IntentBatch::new();
    for v in 0..2 {
        engine.on_frame(
            Frame {
                schema: SCHEMA,
                boot: 1,
                epoch: 1,
                seq: 1,
                venue: v,
                window: 1000,
                end: 1300,
                published_ns: now,
                books: [cached; 2],
            },
            now,
            1102 * UNIT,
            &mut exits,
        );
    }
    assert!(exits.is_empty());
    let mut owned = [0; 2];
    drain_until(&er, |e| {
        if let Event::Update(u @ Update::EntryTerminal { net, full, .. }) = e {
            assert!(!full);
            owned = *net;
            // No additional frame is delivered after this confirmed exposure update.
            broker::apply_update_and_poll(&mut engine, u, mono_ns(), 1102 * UNIT, &mut exits);
            true
        } else {
            false
        }
    });
    assert_eq!(owned, [4_910_000_000, 0]);
    assert_eq!(exits.len(), 1);
    let exit = exits[0];
    assert_eq!(exit.kind, IntentKind::Emergency);
    assert_eq!(exit.legs[0].unwrap().quantity, owned[0]);
    assert!(exit.legs[1].is_none());
    let mut repeated = hold_arb::strategy::IntentBatch::new();
    engine.poll_exits(mono_ns(), 1102 * UNIT, &mut repeated);
    assert!(repeated.is_empty());
    b.try_submit(exit, markets()).unwrap();
    let close = sr.recv_timeout(Duration::from_secs(3)).unwrap().0;
    assert_eq!(close.leg.quantity, owned[0]);
    assert!(sr.try_recv().is_err());
    drain_until(
        &er,
        |e| matches!(e,Event::Observation(o) if o.hash==close.hash),
    );
    b.fact(fill(&close), 1103 * UNIT).unwrap();
    b.fact(status(&close, Status::Filled, owned[0]), 1103 * UNIT)
        .unwrap();
    drain_until(
        &er,
        |e| matches!(e,Event::Update(Update::Accounting(a)) if {if a.completed_ns.is_some(){assert_eq!(a.exit_class,"unwind");assert_eq!(a.pnl(),Some([-1_950_900_000,0]));true}else{false}}),
    );
}

#[test]
fn confirmed_entry_then_strategy_take_profit_closes_and_preserves_claim() {
    use hold_arb::{
        config::Config,
        strategy::{Engine, IntentBatch},
    };
    let dir = tempfile::tempdir().unwrap();
    let (j, r) = Journal::start(&dir.path().join("j")).unwrap();
    let (st, sr) = crossbeam_channel::bounded(16);
    let (et, er) = crossbeam_channel::bounded(128);
    let b = Broker::start(
        [Arc::new(Signer), Arc::new(Signer)],
        [
            Arc::new(Mock { starts: st.clone() }),
            Arc::new(Mock { starts: st }),
        ],
        j,
        &r,
        "test",
        [RateLimit {
            window_ns: UNIT,
            capacity: 64,
            emergency_reserve: 4,
        }; 2],
        et,
    )
    .unwrap();
    let c: Config = toml::from_str(include_str!("../config.example.toml")).unwrap();
    let mut engine = Engine::new(c.strategy);
    let ms = markets();
    engine
        .add_window([(*ms[0]).clone(), (*ms[1]).clone()])
        .unwrap();
    let i = intent(1, Direction::PredictYes);
    engine.restore_claim(i.key);
    engine.inflight = 1;
    engine.reserved = [2 * UNIT; 2];
    engine.paused = true;
    b.try_submit(i, ms.clone()).unwrap();
    let entry = [
        sr.recv_timeout(Duration::from_secs(3)).unwrap().0,
        sr.recv_timeout(Duration::from_secs(3)).unwrap().0,
    ];
    let mut acks = 0;
    drain_until(&er, |e| {
        acks += usize::from(matches!(e, Event::Observation(_)));
        acks == 2
    });
    for o in &entry {
        b.fact(fill(o), 1101 * UNIT).unwrap();
        b.fact(status(o, Status::Filled, FIVE), 1101 * UNIT)
            .unwrap();
    }
    drain_until(&er, |e| {
        if let Event::Update(u @ Update::EntryTerminal { .. }) = e {
            broker::apply_update(&mut engine, u);
            true
        } else {
            false
        }
    });
    let mut out = IntentBatch::new();
    let now = mono_ns();
    for v in 0..2 {
        let book = Bbo {
            bid: 600_000_000,
            ask: 610_000_000,
            bid_size: 100 * UNIT,
            ask_size: 100 * UNIT,
            valid: 1,
            source_ms: 1_102_000,
            recv_ns: 1102 * UNIT,
            mono_ns: now,
        };
        engine.on_frame(
            Frame {
                schema: SCHEMA,
                boot: 1,
                epoch: 1,
                seq: 1,
                venue: v,
                window: 1000,
                end: 1300,
                published_ns: now,
                books: [book; 2],
            },
            now,
            1102 * UNIT,
            &mut out,
        );
    }
    assert_eq!(out.len(), 1);
    let exit = out[0];
    assert_eq!(exit.kind, IntentKind::TakeProfit);
    assert_eq!(exit.legs[0].unwrap().quantity, 4_910_000_000);
    b.try_submit(exit, ms).unwrap();
    let sales = [
        sr.recv_timeout(Duration::from_secs(3)).unwrap().0,
        sr.recv_timeout(Duration::from_secs(3)).unwrap().0,
    ];
    let mut acks = 0;
    drain_until(&er, |e| {
        acks += usize::from(matches!(e, Event::Observation(_)));
        acks == 2
    });
    for o in &sales {
        b.fact(fill(o), 1103 * UNIT).unwrap();
        b.fact(status(o, Status::Filled, o.leg.quantity), 1103 * UNIT)
            .unwrap();
    }
    drain_until(&er, |e| {
        if let Event::Update(u) = e {
            broker::apply_update(&mut engine, u);
            matches!(u,Update::Accounting(a) if a.completed_ns.is_some() && a.exit_class=="take_profit")
        } else {
            false
        }
    });
    assert_eq!(engine.held[0].remaining, [0; 2]);
    assert!(engine.windows[&1000].claims[0][1]);
}

#[test]
fn unknown_resolved_without_fill_reopens_only_new_slots() {
    let dir = tempfile::tempdir().unwrap();
    let (j, r) = Journal::start(&dir.path().join("j")).unwrap();
    let (st, sr) = crossbeam_channel::bounded(16);
    let (et, er) = crossbeam_channel::bounded(64);
    let b = Broker::start(
        [Arc::new(Signer), Arc::new(Signer)],
        [
            Arc::new(Mock { starts: st.clone() }),
            Arc::new(Mock { starts: st }),
        ],
        j,
        &r,
        "test",
        [RateLimit {
            window_ns: UNIT,
            capacity: 64,
            emergency_reserve: 4,
        }; 2],
        et,
    )
    .unwrap();
    let i = intent(1, Direction::PredictYes);
    b.try_submit(i, markets()).unwrap();
    let a = sr.recv_timeout(Duration::from_secs(3)).unwrap().0;
    let z = sr.recv_timeout(Duration::from_secs(3)).unwrap().0;
    b.fact(
        Fact::Status {
            hash: a.hash.clone(),
            status: Status::Unknown,
            filled: None,
        },
        utc_ns(),
    )
    .unwrap();
    drain_until(&er, |e| {
        matches!(e, Event::Update(Update::RecoveryPause(true)))
    });
    assert!(
        b.try_submit(intent(2, Direction::PredictYes), markets())
            .is_err()
    );
    b.fact(status(&a, Status::Rejected, 0), utc_ns()).unwrap();
    b.fact(status(&z, Status::Rejected, 0), utc_ns()).unwrap();
    drain_until(&er, |e| {
        matches!(
            e,
            Event::Update(Update::EntryTerminal {
                full: false,
                net: [0, 0],
                ..
            })
        )
    });
    drain_until(&er, |e| {
        matches!(e, Event::Update(Update::RecoveryPause(false)))
    });
    assert!(!b.recovery_pending() && !b.is_failed());
    b.try_submit(intent(2, Direction::PredictYes), markets())
        .unwrap();
    assert_eq!(
        sr.recv_timeout(Duration::from_secs(3))
            .unwrap()
            .0
            .intent
            .key
            .tier,
        2
    );
    assert_eq!(
        sr.recv_timeout(Duration::from_secs(3))
            .unwrap()
            .0
            .intent
            .key
            .tier,
        2
    );
}
