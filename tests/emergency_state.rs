use hold_arb::{
    broker,
    config::Config,
    coordinator::{Coordinator, Fact, Update},
    execution::PreparedPair,
    journal::Record,
    reconcile::Status,
    strategy::{Engine, IntentBatch},
    types::*,
};

fn records() -> Vec<Record> {
    serde_json::from_str(include_str!("fixtures/incident-20260922.json")).unwrap()
}

fn market(v: Venue, window: u64) -> Market {
    Market {
        venue: v,
        window,
        end: window + 300,
        slug: "fixture".into(),
        market_id: "1".into(),
        tokens: ["1".into(), "2".into()],
        raw: serde_json::Value::Null,
        tick: Fixed(10_000_000),
        min_size: Fixed(FIVE),
        min_cash: Fixed(UNIT),
        size_step: Fixed(10_000_000),
        fee_rate: Fixed(0),
        neg_risk: false,
        yield_bearing: false,
        trading_verified: true,
    }
}

fn engine() -> Engine {
    let c: Config = toml::from_str(include_str!("../config.080-tp097.toml")).unwrap();
    let mut e = Engine::new(c.strategy);
    e.add_window([
        market(Venue::Predict, 1790009700),
        market(Venue::Poly, 1790009700),
    ])
    .unwrap();
    e
}

#[test]
fn recorded_incident_replays_without_false_conflict_and_preserves_loss() {
    let rows = records();
    let r = broker::recover(&rows, "live").unwrap();
    assert!(r.ledger.unresolved_hashes().is_empty());
    let mut e = engine();
    let mut ledger = hold_arb::live_state::restore(&mut e, &rows, "live").unwrap();
    assert!(e.exposure_paused()); // Poly resolution not yet in original WAL.
    assert!(!e.paused && !e.recovery_paused);
    let key = *ledger.accounts.keys().next().unwrap();
    // Independent confirmed Poly settlement file: Up wins, held Poly NO pays 0.
    let updates = ledger
        .apply(
            Fact::Resolution {
                key,
                venue: Venue::Poly,
                payout: 0,
            },
            1790010383422745477,
        )
        .unwrap();
    for u in updates {
        broker::apply_update(&mut e, &u);
    }
    assert!(!e.exposure_paused());
    assert!(!e.paused);
    let a = &ledger.accounts[&key];
    assert_eq!(a.cash_cost, [3_350_000_000, 0]);
    assert_eq!(a.sale_net, [0, 0]);
    assert_eq!(a.pnl(), Some([-3_350_000_000, 0]));
    assert!(a.integrity_error.is_none());
    let mut out = IntentBatch::new();
    e.poll_exits(10 * UNIT, 1790010400 * UNIT, &mut out);
    assert!(out.is_empty()); // Replay/ended market never resubmits an exit.
}

#[test]
fn zero_terminal_aliases_are_idempotent_but_unknown_or_positive_totals_conflict() {
    let p: PreparedPair = serde_json::from_value(records()[0].body.clone()).unwrap();
    for (first, second) in [
        (Status::Rejected, Status::Cancelled),
        (Status::Cancelled, Status::Rejected),
    ] {
        let mut c = Coordinator::default();
        c.register(p.clone(), "test").unwrap();
        let hash = p.orders[0].as_ref().unwrap().hash.clone();
        c.apply(
            Fact::Status {
                hash: hash.clone(),
                status: first,
                filled: Some(0),
            },
            1,
        )
        .unwrap();
        assert!(
            c.apply(
                Fact::Status {
                    hash: hash.clone(),
                    status: second,
                    filled: None
                },
                2
            )
            .is_err()
        );
        assert!(
            c.apply(
                Fact::Status {
                    hash: hash.clone(),
                    status: second,
                    filled: Some(UNIT)
                },
                2
            )
            .is_err()
        );
        c.apply(
            Fact::Status {
                hash: hash.clone(),
                status: second,
                filled: Some(0),
            },
            3,
        )
        .unwrap();
        c.apply(
            Fact::Status {
                hash: hash.clone(),
                status: Status::Accepted,
                filled: Some(0),
            },
            4,
        )
        .unwrap();
        assert!(
            c.apply(
                Fact::Status {
                    hash,
                    status: Status::Filled,
                    filled: Some(FIVE)
                },
                5
            )
            .is_err()
        );
    }
}

#[test]
fn emergency_both_venues_uses_lowest_tick_without_waiting_for_quotes_and_only_once() {
    let p: PreparedPair = serde_json::from_value(records()[0].body.clone()).unwrap();
    for vi in 0..2 {
        let mut e = engine();
        let mut net = [0; 2];
        net[vi] = 4_955_671_641;
        e.entry_terminal(&p.intent, net, [0; 2], false);
        let mut out = IntentBatch::new();
        // No quote was ever received; metadata and confirmed ownership suffice.
        e.poll_exits(100 * UNIT, 1790009800 * UNIT, &mut out);
        assert_eq!(out.len(), 1);
        let i = out[0];
        let l = i.legs[vi].unwrap();
        assert_eq!(l.price, 10_000_000);
        assert_eq!(l.quantity, 4_950_000_000);
        assert!(i.legs[1 - vi].is_none());
        e.exit_terminal(&i, [0; 2]);
        assert!(e.exposure_paused());
        let mut again = IntentBatch::new();
        e.poll_exits(101 * UNIT, 1790009801 * UNIT, &mut again);
        assert!(again.is_empty());
    }
}

#[test]
fn completed_exposure_never_clears_unrelated_fatal_pause() {
    let rows = records();
    let mut e = engine();
    let mut ledger = hold_arb::live_state::restore(&mut e, &rows, "live").unwrap();
    e.paused = true;
    let key = *ledger.accounts.keys().next().unwrap();
    for u in ledger
        .apply(
            Fact::Resolution {
                key,
                venue: Venue::Poly,
                payout: 0,
            },
            1790010400 * UNIT,
        )
        .unwrap()
    {
        broker::apply_update(&mut e, &u);
    }
    assert!(e.paused && !e.exposure_paused());
    broker::apply_update(&mut e, &Update::RecoveryPause(true));
    assert!(e.recovery_paused);
}

#[test]
fn emergency_signed_bodies_use_floor_and_partial_immediate_order_types() {
    use alloy::primitives::U256;
    use hold_arb::venues::{Secrets, prepare};
    let s = Secrets {
        signer: "1111111111111111111111111111111111111111111111111111111111111111"
            .parse()
            .unwrap(),
        account: "0x2222222222222222222222222222222222222222"
            .parse()
            .unwrap(),
        api_key: "fixture".into(),
        api_secret: String::new(),
        passphrase: String::new(),
        jwt: String::new(),
    };
    let p: PreparedPair = serde_json::from_value(records()[0].body.clone()).unwrap();
    for v in [Venue::Predict, Venue::Poly] {
        let m = market(v, p.intent.key.window);
        let mut i = p.intent;
        i.kind = IntentKind::Emergency;
        i.legs = [None, None];
        i.legs[v.index()] = Some(Leg {
            venue: v,
            outcome: 0,
            quantity: 4_950_000_000,
            price: m.tick.0,
            cash_reserved: 0,
            entry_cash: None,
        });
        let signed = prepare(&s, &m, i, 1, 1790009800000, U256::ZERO).unwrap();
        let b: serde_json::Value = serde_json::from_str(&signed.body).unwrap();
        if v == Venue::Predict {
            assert_eq!(b["data"]["isFillOrKill"], false);
            assert_eq!(b["data"]["strategy"], "MARKET");
            assert_eq!(b["data"]["pricePerShare"], "10000000000000000");
            assert_eq!(b["data"]["order"]["makerAmount"], "4950000000000000000");
            assert_eq!(b["data"]["order"]["takerAmount"], "49500000000000000");
        } else {
            assert_eq!(b["orderType"], "FAK");
            assert_eq!(b["order"]["makerAmount"], "4950000");
            assert_eq!(b["order"]["takerAmount"], "49500");
        }
        i.legs[v.index()].as_mut().unwrap().price = 580_000_000;
        assert!(prepare(&s, &m, i, 1, 1790009800000, U256::ZERO).is_err());
        i.kind = IntentKind::TakeProfit;
        assert!(prepare(&s, &m, i, 1, 1790009800000, U256::ZERO).is_ok());
    }
}

#[test]
fn failure_diagnostics_keep_reason_without_credentials_and_notice_keeps_remaining() {
    let e = serde_json::json!({"type":"orderNotAccepted", "orderHash":"fixture",
        "topic":"secret-jwt", "signature":"secret-signature", "details": {
            "reason":"INSUFFICIENT_LIQUIDITY", "quantityFilled":"0", "apiKey":"secret-key" }});
    let d = hold_arb::wallet_events::failure_detail(&e).unwrap();
    let text = d.to_string();
    assert!(text.contains("INSUFFICIENT_LIQUIDITY"));
    assert!(!text.contains("secret"));
    let p: PreparedPair = serde_json::from_value(
        records()
            .into_iter()
            .find(|r| r.kind == "durable_intent" && r.body["intent"]["kind"] == "emergency")
            .unwrap()
            .body,
    )
    .unwrap();
    let notice = hold_arb::live_state::exit_failure_notice(&Update::ExitTerminal {
        intent: p.intent,
        sold: [2 * UNIT, 0],
    })
    .unwrap();
    assert!(notice.content.contains("2.95"));
    assert!(notice.content.contains("不自动补卖"));
    let dir = tempfile::tempdir().unwrap();
    let update = Update::ExitTerminal {
        intent: p.intent,
        sold: [2 * UNIT, 0],
    };
    hold_arb::live_state::persist_update(dir.path(), &update).unwrap();
    assert!(!dir.path().join("notifications.sqlite").exists());
    let out = hold_arb::notify::Outbox::open(&dir.path().join("notifications.sqlite"), 3).unwrap();
    assert_eq!(
        hold_arb::notify::consume_runtime_notices(dir.path(), &out).unwrap(),
        1
    );
    assert_eq!(out.count().unwrap(), 1);
    // Producer replay/consumer restart must not duplicate an alert.
    hold_arb::live_state::persist_update(dir.path(), &update).unwrap();
    assert_eq!(
        hold_arb::notify::consume_runtime_notices(dir.path(), &out).unwrap(),
        1
    );
    assert_eq!(out.count().unwrap(), 1);
    assert_eq!(
        hold_arb::notify::consume_runtime_notices(dir.path(), &out).unwrap(),
        0
    );
    assert!(
        hold_arb::live_state::exit_failure_notice(&Update::ExitTerminal {
            intent: p.intent,
            sold: [4_950_000_000, 0]
        })
        .is_none()
    );
}
