//! Offline missing-side retry regression: fixture signatures, no exchange access.
use alloy::primitives::U256;
use hold_arb::{
    broker,
    config::Config,
    coordinator::{Coordinator, Fact},
    execution::PreparedPair,
    journal::{self, Record},
    live_state,
    monitor::{self, quotes::Quotes, wal::Index},
    reconcile::{Fill, Status},
    strategy::{Engine, IntentBatch},
    types::*,
    venues::{self, Secrets},
};

fn markets() -> [Market; 2] {
    std::array::from_fn(|v| Market {
        venue: if v == 0 { Venue::Predict } else { Venue::Poly },
        slug: "fixture".into(),
        market_id: "1".into(),
        window: 1000,
        end: 1300,
        tokens: ["1".into(), "2".into()],
        raw: serde_json::Value::Null,
        tick: Fixed(10_000_000),
        min_size: Fixed(10_000_000),
        min_cash: Fixed(UNIT),
        size_step: Fixed(10_000_000),
        fee_rate: Fixed(20_000_000),
        neg_risk: false,
        yield_bearing: false,
        trading_verified: true,
    })
}
fn engine() -> Engine {
    let mut c: Config = toml::from_str(include_str!("../config.080-tp097.toml")).unwrap();
    c.strategy.retry_missing_entry = true;
    let mut e = Engine::new(c.strategy);
    e.add_window(markets()).unwrap();
    e.balance_ns = 10 * UNIT;
    e
}
fn intent() -> Intent {
    Intent {
        key: PairKey {
            window: 1000,
            direction: Direction::PredictYes,
            tier: 3,
        },
        kind: IntentKind::Entry,
        attempt: 0,
        legs: std::array::from_fn(|v| {
            Some(Leg {
                venue: markets()[v].venue,
                outcome: [0, 1][v],
                quantity: FIVE,
                price: 400_000_000,
                cash_reserved: 2 * UNIT + 100_000_000,
                entry_cash: Some(2 * UNIT),
            })
        }),
        policy: ExitPolicy::TakeProfit {
            bid_sum: Fixed(970_000_000),
        },
        fill_based_tp: true,
        retry_missing_entry: true,
        config_version: 6,
        signal_ns: 10 * UNIT,
        signal_utc_ns: 1010 * UNIT,
    }
}
fn prepare(i: Intent) -> PreparedPair {
    let s = Secrets {
        signer: "11".repeat(32).parse().unwrap(),
        account: "0x2222222222222222222222222222222222222222"
            .parse()
            .unwrap(),
        api_key: "fixture".into(),
        api_secret: String::new(),
        passphrase: String::new(),
        jwt: String::new(),
    };
    PreparedPair {
        intent: i,
        orders: std::array::from_fn(|v| {
            i.legs[v].map(|_| {
                venues::prepare(
                    &s,
                    &markets()[v],
                    i,
                    100 + 10 * i.attempt as u64 + v as u64,
                    1010000,
                    U256::ZERO,
                )
                .unwrap()
            })
        }),
    }
}
fn status(p: &PreparedPair, vi: usize, status: Status, n: u64) -> Fact {
    Fact::Status {
        hash: p.orders[vi].as_ref().unwrap().hash.clone(),
        status,
        filled: Some(n),
    }
}
fn fill(p: &PreparedPair, vi: usize, qty: u64) -> Fact {
    Fact::Fill(Fill {
        anchor: None,
        exact: None,
        order_hash: p.orders[vi].as_ref().unwrap().hash.clone(),
        trade_id: format!("fill-{}-{vi}", p.intent.id()),
        log_index: 0,
        gross: qty,
        cash_debit: 2 * UNIT + if vi == 1 { 20_000_000 } else { 0 },
        cash_credit: 0,
        fee_cash: if vi == 1 { 20_000_000 } else { 0 },
        fee_shares: if vi == 0 { 10_000_000 } else { 0 },
        confirmed: true,
        observed_ns: 1010 * UNIT,
    })
}
struct Harness {
    e: Engine,
    c: Coordinator,
    index: Index,
    rows: Vec<Record>,
}
impl Harness {
    fn new() -> Self {
        Self {
            e: engine(),
            c: Coordinator::default(),
            index: Index::default(),
            rows: vec![],
        }
    }
    fn record(&mut self, kind: &str, value: impl serde::Serialize) {
        let mut r = journal::record(format!("test-{}", self.rows.len()), kind, value).unwrap();
        r.utc_ns = 1010 * UNIT;
        self.index.apply(r.clone()).unwrap();
        self.rows.push(r);
    }
    fn register(&mut self, i: Intent) -> PreparedPair {
        let p = prepare(i);
        self.c.register(p.clone(), "test").unwrap();
        self.record("durable_intent", &p);
        p
    }
    fn fact(&mut self, f: Fact) {
        for u in self.c.apply(f.clone(), 1010 * UNIT).unwrap() {
            broker::apply_update(&mut self.e, &u);
        }
        self.record("verified_fact", f);
    }
    fn single(&mut self, missing: usize) -> PreparedPair {
        let i = intent();
        self.e.inflight = 1;
        self.e.reserved = i.legs.map(|l| l.unwrap().cash_reserved);
        self.e.restore_claim(i.key);
        let p = self.register(i);
        self.fact(fill(&p, 1 - missing, FIVE));
        self.fact(status(&p, 1 - missing, Status::Filled, FIVE));
        self.fact(status(&p, missing, Status::Cancelled, 0));
        p
    }
    fn quote(&mut self, vi: usize, ask: u64, seq: u64) -> IntentBatch {
        let mut out = IntentBatch::new();
        let mut f = Frame {
            schema: SCHEMA,
            boot: 1,
            epoch: 1,
            seq,
            venue: vi as u64,
            window: 1000,
            end: 1300,
            ..Frame::default()
        };
        f.books[[0, 1][vi]] = Bbo {
            ask,
            ask_size: UNIT / 100,
            valid: 3,
            mono_ns: 10 * UNIT,
            recv_ns: 1010 * UNIT,
            source_ms: 1010000,
            ..Bbo::default()
        };
        self.e.on_frame(f, 10 * UNIT, 1010 * UNIT, &mut out);
        out
    }
    fn restored(&self) -> Engine {
        let mut e = engine();
        live_state::restore(&mut e, &self.rows, "test").unwrap();
        e
    }
}

#[test]
fn waits_for_missing_ask_and_signs_one_buy_with_original_cash_on_either_venue() {
    for vi in 0..2 {
        let mut h = Harness::new();
        let original = h.single(vi);
        assert_eq!(
            h.c.paired_action(&original.intent.id()),
            Some(hold_arb::reconcile::PairAction::WaitEntry(vi))
        );
        assert_eq!(h.e.waiting_entry_count(), 1);
        assert!(h.e.exposure_paused());
        assert!(h.e.expected_entry_wait());
        assert!(!h.e.held[0].emergency);
        assert!(h.quote(vi, 410_000_000, 1).is_empty());
        let batch = h.quote(vi, 400_000_000, 2);
        assert_eq!(batch.len(), 1);
        let i = batch[0];
        assert_eq!(i.kind, IntentKind::EntryRetry);
        assert_eq!(i.attempt, 1);
        assert!(i.legs[1 - vi].is_none());
        assert_eq!(i.legs[vi], original.intent.legs[vi]);
        let p = h.register(i);
        let o = p.orders[vi].as_ref().unwrap();
        assert_eq!(o.buy_budget().unwrap(), Some(2 * UNIT));
        let body: serde_json::Value = serde_json::from_str(&o.body).unwrap();
        if vi == 0 {
            assert_eq!(body["data"]["order"]["side"], 0);
            assert_eq!(body["data"]["isFillOrKill"], true);
        } else {
            assert_eq!(body["order"]["side"], "BUY");
            assert_eq!(body["orderType"], "FOK");
        }
        assert!(h.quote(vi, 100_000_000, 3).is_empty()); // leased despite cheaper ask
        assert_eq!(h.e.inflight, 1);
        assert_eq!(h.e.reserved[1 - vi], 0);
    }
}

#[test]
fn confirmed_zero_fill_retries_on_new_quote_without_changing_budget_or_depth() {
    let mut h = Harness::new();
    h.single(0);
    let i = h.quote(0, 390_000_000, 1)[0];
    let p = h.register(i);
    h.fact(status(&p, 0, Status::Unknown, 0));
    assert!(h.quote(0, 380_000_000, 2).is_empty());
    h.fact(status(&p, 0, Status::Cancelled, 0));
    // Runtime sends RecoveryPause(false) after all unknown hashes are resolved.
    assert!(h.e.recovery_paused);
    broker::apply_update(
        &mut h.e,
        &hold_arb::coordinator::Update::RecoveryPause(false),
    );
    assert_eq!(h.e.inflight, 0);
    assert_eq!(h.e.reserved, [0; 2]);
    assert!(h.c.accounts[&i.key].completed_ns.is_none());
    // Below the initial entry floor and with <5 shares visible: still admissible.
    let again = h.quote(0, 100_000_000, 3);
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].attempt, 2);
    assert_eq!(again[0].legs[0].unwrap().entry_cash, Some(2 * UNIT));
    h.register(again[0]);
    assert!(h.quote(0, 400_000_000, 4).is_empty());
}

#[test]
fn no_tight_loop_on_same_quote_and_no_retry_for_stale_invalid_or_paused_state() {
    let mut h = Harness::new();
    h.single(0);
    for barrier in 0..3 {
        h.e.paused = barrier == 0;
        h.e.admission_paused = barrier == 1;
        h.e.recovery_paused = barrier == 2;
        assert!(!h.e.expected_entry_wait());
        assert!(h.quote(0, 400_000_000, barrier + 1).is_empty());
    }
    h.e.recovery_paused = false;
    let mut out = IntentBatch::new();
    h.e.poll_exits(20 * UNIT, 1020 * UNIT, &mut out);
    assert!(out.is_empty());
    assert!(h.quote(0, 0, 4).is_empty());
    let i = h.quote(0, 400_000_000, 5)[0];
    let p = h.register(i);
    h.fact(status(&p, 0, Status::Rejected, 0));
    h.e.poll_exits(10 * UNIT, 1010 * UNIT, &mut out);
    assert!(out.is_empty());
    assert_eq!(h.quote(0, 400_000_000, 6).len(), 1);
}

#[test]
fn retry_fills_accumulate_costs_inventory_fees_and_dynamic_tp_without_emergency() {
    for vi in 0..2 {
        let mut h = Harness::new();
        h.single(vi);
        let i = h.quote(vi, 400_000_000, 1)[0];
        let p = h.register(i);
        // Status alone must not release the lease or credit ownership.
        h.fact(status(&p, vi, Status::Filled, 4 * UNIT));
        assert!(h.e.held[0].leased);
        h.fact(fill(&p, vi, 4 * UNIT));
        h.fact(fill(&p, vi, 4 * UNIT)); // duplicate receipt ignored
        assert_eq!(h.e.waiting_entry_count(), 0);
        assert!(!h.e.exposure_paused());
        assert!(!h.e.held[0].emergency);
        assert_eq!(h.e.inflight, 0);
        assert_eq!(h.e.reserved, [0; 2]);
        assert_eq!(
            h.e.held[0].remaining[vi],
            4 * UNIT - if vi == 0 { 10_000_000 } else { 0 }
        );
        assert_eq!(
            h.e.held[0].remaining[1 - vi],
            FIVE - if vi == 1 { 10_000_000 } else { 0 }
        );
        assert_eq!(
            h.e.held[0].policy,
            ExitPolicy::TakeProfit {
                bid_sum: Fixed(UNIT)
            }
        ); // .4 + .5 + .1
        let a = &h.c.accounts[&i.key];
        assert_eq!(a.cash_cost, [2 * UNIT, 2 * UNIT + 20_000_000]);
        assert_eq!(a.sale_net, [0; 2]);
        assert!(a.exit_class.is_empty());
        let row = monitor::pair_view(
            i.key,
            &h.index,
            Some(a),
            &Quotes::default(),
            1010 * UNIT,
            10 * UNIT,
        );
        assert_eq!(row.status, "持仓中");
        assert_eq!(row.tp, Some(1.0));
        assert!((row.cost - 4.02).abs() < 1e-9);
        assert_eq!(row.legs[vi].gross_shares, 4.0);
        assert_eq!(row.legs[1 - vi].gross_shares, 5.0);
        assert!(row.legs.iter().all(|l| l.sold_shares == 0.0));
        let restored = h.restored();
        assert_eq!(restored.waiting_entry_count(), 0);
        assert_eq!(restored.held.len(), 1);
        assert_eq!(restored.held[0].remaining, h.e.held[0].remaining);
        assert_eq!(restored.held[0].policy, h.e.held[0].policy);
    }
}

#[test]
fn restart_reconstructs_waiting_claimed_pending_and_zero_fill_attempts() {
    let mut h = Harness::new();
    h.single(0);
    let i = h.quote(0, 400_000_000, 1)[0];
    h.record("claimed_intent", i);
    let e = h.restored();
    assert_eq!(e.waiting_entry_count(), 1);
    assert!(!e.held[0].leased);
    h.e = e;
    let second = h.quote(0, 390_000_000, 1)[0];
    assert_eq!(second.attempt, 2);
    let p = h.register(second);
    h.e = h.restored();
    assert!(h.e.held[0].leased && h.e.recovery_paused);
    assert_eq!(h.e.reserved[0], second.legs[0].unwrap().cash_reserved);
    assert!(h.quote(0, 390_000_000, 2).is_empty());
    h.fact(status(&p, 0, Status::Cancelled, 0));
    h.e = h.restored();
    assert!(!h.e.recovery_paused && !h.e.held[0].leased);
    assert_eq!(h.e.reserved, [0; 2]);
    assert_eq!(h.quote(0, 390_000_000, 3)[0].attempt, 3);
}

#[test]
fn end_of_window_keeps_single_side_for_settlement_and_never_sends_a_sell() {
    let mut h = Harness::new();
    let p = h.single(0);
    let row = monitor::pair_view(
        p.intent.key,
        &h.index,
        Some(&h.c.accounts[&p.intent.key]),
        &Quotes::default(),
        1010 * UNIT,
        10 * UNIT,
    );
    assert_eq!(row.status, "单边持仓 · 等待补买");
    assert_eq!(row.tp, None);
    let mut out = IntentBatch::new();
    h.e.poll_exits(10 * UNIT, 1300 * UNIT, &mut out);
    assert!(out.is_empty());
    for v in [Venue::Predict, Venue::Poly] {
        h.fact(Fact::Resolution {
            key: p.intent.key,
            venue: v,
            payout: if v == Venue::Poly { UNIT } else { 0 },
        });
    }
    assert_eq!(h.e.waiting_entry_count(), 0);
    assert!(!h.e.exposure_paused());
    let a = &h.c.accounts[&p.intent.key];
    assert_eq!(a.exit_class, "settlement");
    assert_eq!(a.pnl(), Some([0, 2_980_000_000]));
    let retry = Intent {
        kind: IntentKind::EntryRetry,
        attempt: 1,
        legs: [p.intent.legs[0], None],
        ..p.intent
    };
    assert!(h.c.register(prepare(retry), "test").is_err());
}

#[test]
fn ledger_rejects_wrong_side_changed_budget_overlapping_and_repeated_retries() {
    let mut h = Harness::new();
    h.single(0);
    let i = h.quote(0, 400_000_000, 1)[0];
    let mut wrong = i;
    wrong.legs = [None, intent().legs[1]];
    assert!(h.c.register(prepare(wrong), "test").is_err());
    wrong = i;
    let l = wrong.legs[0].as_mut().unwrap();
    l.price = 300_000_000;
    l.entry_cash = Some(1_500_000_000);
    assert!(h.c.register(prepare(wrong), "test").is_err());
    let p = h.register(i);
    wrong = i;
    wrong.attempt += 1;
    assert!(h.c.register(prepare(wrong), "test").is_err());
    h.fact(status(&p, 0, Status::Filled, FIVE));
    assert!(h.c.register(prepare(wrong), "test").is_err());
    h.fact(fill(&p, 0, FIVE));
    assert!(h.c.register(prepare(wrong), "test").is_err());
    assert!(h.c.register(p, "test").is_err());
}

#[test]
fn original_entry_captures_retry_policy_both_empty_and_both_filled_do_not_retry() {
    let mut h = Harness::new();
    h.e.config.settlement_only = true;
    // Real admission still needs five shares depth; retries deliberately do not.
    let mut f = Frame {
        schema: SCHEMA,
        boot: 1,
        seq: 1,
        venue: 0,
        window: 1000,
        end: 1300,
        ..Frame::default()
    };
    f.books[0] = Bbo {
        ask: 350_000_000,
        ask_size: 10 * UNIT,
        valid: 3,
        mono_ns: 10 * UNIT,
        source_ms: 1010000,
        ..Bbo::default()
    };
    let mut out = IntentBatch::new();
    h.e.on_frame(f, 10 * UNIT, 1010 * UNIT, &mut out);
    f.venue = 1;
    f.books.swap(0, 1);
    h.e.on_frame(f, 10 * UNIT, 1010 * UNIT, &mut out);
    assert_eq!(out.len(), 1);
    assert!(out[0].retry_missing_entry);
    assert_eq!(out[0].policy, ExitPolicy::Settlement);
    h.e.entry_terminal(&out[0], [0; 2], [0; 2], false);
    assert_eq!(h.e.waiting_entry_count(), 0);
    let mut e = engine();
    e.entry_terminal(&intent(), [FIVE; 2], [2 * UNIT; 2], true);
    assert_eq!(e.waiting_entry_count(), 0);
    assert!(!e.exposure_paused());
}

#[test]
fn new_config_is_opt_in_and_old_wal_retains_emergency_policy() {
    let c: Config = toml::from_str(include_str!("../config.080-retry-settlement.toml")).unwrap();
    c.validate().unwrap();
    assert!(c.strategy.retry_missing_entry && c.strategy.settlement_only);
    assert_eq!(c.mode, "shadow");
    let mut old = serde_json::to_value(intent()).unwrap();
    old.as_object_mut().unwrap().remove("retry_missing_entry");
    let old: Intent = serde_json::from_value(old).unwrap();
    assert!(!old.retry_missing_entry);
    let mut e = engine();
    e.entry_terminal(&old, [FIVE, 0], [2 * UNIT, 0], false);
    assert_eq!(e.waiting_entry_count(), 0);
    assert!(e.held[0].emergency);
}

#[test]
fn broker_sends_only_missing_buy_and_recovers_combined_pair() {
    use async_trait::async_trait;
    use hold_arb::{
        broker::{Broker, Event, Sign},
        execution::{RateLimit, Submit},
        venues::{Observation, SignedLeg},
    };
    use std::{
        sync::Arc,
        time::{Duration, Instant},
    };
    struct Signer;
    impl Sign for Signer {
        fn sign(&self, m: &Market, i: Intent) -> anyhow::Result<SignedLeg> {
            let mut order = prepare(i).orders[m.venue.index()].take().unwrap();
            // Synthetic historical window; this test exercises actors, not deadline validation.
            order.deadline_ns = 0;
            order.deadline_utc_ns = 0;
            Ok(order)
        }
    }
    struct Mock(crossbeam_channel::Sender<SignedLeg>);
    #[async_trait]
    impl Submit for Mock {
        async fn once(&self, o: &SignedLeg) -> Observation {
            self.0.send(o.clone()).unwrap();
            Observation {
                venue: o.venue,
                hash: o.hash.clone(),
                status: Status::Accepted,
                send_ns: mono_ns(),
                response_ns: mono_ns(),
                http: Some(201),
                response: serde_json::json!({}),
            }
        }
    }
    let mut h = Harness::new();
    h.single(0);
    let i = h.quote(0, 400_000_000, 1)[0];
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal");
    let (j, _) = journal::Journal::start(&path).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for row in &h.rows {
        rt.block_on(j.append(row.clone())).unwrap();
    }
    let (st, sr) = crossbeam_channel::bounded(8);
    let (et, er) = crossbeam_channel::bounded(64);
    let broker = Broker::start(
        [Arc::new(Signer), Arc::new(Signer)],
        [Arc::new(Mock(st.clone())), Arc::new(Mock(st))],
        j,
        &h.rows,
        "test",
        [RateLimit {
            window_ns: UNIT,
            capacity: 24,
            emergency_reserve: 2,
        }; 2],
        et,
    )
    .unwrap();
    broker.try_submit(i, markets().map(Arc::new)).unwrap();
    let order = sr.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(order.venue, Venue::Predict);
    assert_eq!(order.intent.kind, IntentKind::EntryRetry);
    assert_eq!(order.buy_budget().unwrap(), Some(2 * UNIT));
    let p = prepare(i);
    broker
        .fact(status(&p, 0, Status::Filled, 4 * UNIT), utc_ns())
        .unwrap();
    broker.fact(fill(&p, 0, 4 * UNIT), utc_ns()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let event = er
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap();
        assert!(!matches!(event, Event::Failure { .. }));
        if matches!(
            event,
            Event::Update(hold_arb::coordinator::Update::EntryTerminal { full: true, .. })
        ) {
            break;
        }
    }
    assert!(sr.try_recv().is_err());
    assert!(!broker.is_failed());
    let records = journal::recover(&path, false).unwrap();
    let mut restored = engine();
    let ledger = live_state::restore(&mut restored, &records, "test").unwrap();
    assert_eq!(restored.waiting_entry_count(), 0);
    assert_eq!(restored.held[0].remaining, [3_990_000_000, FIVE]);
    assert_eq!(ledger.accounts[&i.key].cash_cost, [2 * UNIT, 2_020_000_000]);
    assert!(ledger.unresolved_hashes().is_empty());
}
