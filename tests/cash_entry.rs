use alloy::primitives::U256;
use hold_arb::{
    broker,
    config::Config,
    coordinator::{Coordinator, Fact, Update},
    execution::PreparedPair,
    journal,
    order_recovery::{self, ExpectedOrder},
    reconcile::{Fill, LegState, Status},
    strategy::{Engine, IntentBatch},
    types::*,
    venues::{self, Secrets},
};
use serde_json::json;

#[test]
fn recorded_5_2_receipt_and_settlement_replay_without_clearing_state() {
    let rows: Vec<journal::Record> =
        serde_json::from_str(include_str!("fixtures/cash-incident-20260922.json")).unwrap();
    let replay = broker::recover(&rows, "live").unwrap();
    assert!(replay.ledger.unresolved_hashes().is_empty());
    let a = replay.ledger.accounts.values().next().unwrap();
    assert!(a.integrity_error.is_none());
    assert_eq!(a.cash_cost, [0, 1_368_250_000]);
    assert_eq!(a.fee_cash, [0, 68_250_000]);
    assert_eq!(a.pnl(), Some([0, -1_368_250_000]));
    let restored: Coordinator =
        serde_json::from_slice(&serde_json::to_vec(&replay.ledger).unwrap()).unwrap();
    assert!(restored.unresolved_hashes().is_empty());
    assert_eq!(restored.accounts.values().next().unwrap().pnl(), a.pnl());
}

fn pair() -> (PreparedPair, [Market; 2]) {
    let records: Vec<journal::Record> =
        serde_json::from_str(include_str!("fixtures/incident-20260922.json")).unwrap();
    let mut p: PreparedPair = serde_json::from_value(records[0].body.clone()).unwrap();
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
    let markets = std::array::from_fn(|v| Market {
        venue: if v == 0 { Venue::Predict } else { Venue::Poly },
        window: p.intent.key.window,
        end: p.intent.key.window + 300,
        slug: "fixture".into(),
        market_id: "1".into(),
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
    });
    for v in 0..2 {
        let l = p.intent.legs[v].as_mut().unwrap();
        l.price = [400_000_000, 260_000_000][v];
        l.quantity = FIVE;
        l.entry_cash = Some(mul(l.price, FIVE));
        l.cash_reserved = l.entry_cash.unwrap() + UNIT / 10;
    }
    p.orders = std::array::from_fn(|v| {
        Some(
            venues::prepare(
                &s,
                &markets[v],
                p.intent,
                123456 + v as u64,
                p.intent.key.window * 1000,
                U256::ZERO,
            )
            .unwrap(),
        )
    });
    (p, markets)
}
fn fill(hash: &str, gross: u64, cash: u64, cash_fee: u64, share_fee: u64) -> Fill {
    Fill {
        anchor: None,
        exact: None,
        order_hash: hash.into(),
        trade_id: "test-receipt".into(),
        log_index: 1,
        gross,
        cash_debit: cash + cash_fee,
        cash_credit: 0,
        fee_cash: cash_fee,
        fee_shares: share_fee,
        confirmed: true,
        observed_ns: 1,
    }
}
fn status(hash: &str, s: Status, n: u64) -> Fact {
    Fact::Status {
        hash: hash.into(),
        status: s,
        filled: Some(n),
    }
}
fn engine(markets: [Market; 2]) -> Engine {
    let c: Config = toml::from_str(include_str!("../config.080-tp097.toml")).unwrap();
    let mut e = Engine::new(c.strategy);
    e.add_window(markets).unwrap();
    e
}

#[test]
fn signed_budgets_stay_at_signal_cash_with_fewer_minimum_shares() {
    let (p, _) = pair();
    for v in 0..2 {
        let o = p.orders[v].as_ref().unwrap();
        assert_eq!(o.buy_budget().unwrap(), Some([2 * UNIT, 1_300_000_000][v]));
        let body: serde_json::Value = serde_json::from_str(&o.body).unwrap();
        if v == 0 {
            assert_eq!(body["data"]["isMinAmountOut"], true);
            assert_eq!(body["data"]["slippageBps"], "5959");
            assert_eq!(body["data"]["order"]["makerAmount"], "2000000000000000000");
            assert_eq!(body["data"]["order"]["takerAmount"], "2020500000000000000");
            assert_eq!(o.original_quantity().unwrap(), FIVE);
        } else {
            assert_eq!(body["orderType"], "FOK");
            assert_eq!(body["order"]["makerAmount"], "1300000");
            assert_eq!(body["order"]["takerAmount"], "1313100");
            assert_eq!(o.original_quantity().unwrap(), 1_313_100_000);
        }
    }
}

#[test]
fn variable_sizes_are_full_entry_and_tp_sells_actual_net() {
    let (p, markets) = pair();
    let mut e = engine(markets);
    let mut c = Coordinator::default();
    c.register(p.clone(), "test").unwrap();
    let qty = [4_800_000_000, 5_200_000_000];
    for (v, q) in qty.into_iter().enumerate() {
        let o = p.orders[v].as_ref().unwrap();
        // Terminal observation before its receipt must not release inventory.
        c.apply(status(&o.hash, Status::Filled, q), 1).unwrap();
        let updates = c
            .apply(
                Fact::Fill(fill(
                    &o.hash,
                    q,
                    [2 * UNIT, 1_300_000_000][v],
                    if v == 1 { 10_000_000 } else { 0 },
                    if v == 0 { 30_000_000 } else { 0 },
                )),
                2,
            )
            .unwrap();
        if v == 0 {
            assert!(
                !updates
                    .iter()
                    .any(|u| matches!(u, Update::EntryTerminal { .. }))
            );
        } else {
            assert!(updates.iter().any(|u| matches!(
                u,
                Update::EntryTerminal {
                    full: true,
                    net: [4_770_000_000, 5_200_000_000],
                    ..
                }
            )));
        }
        for u in updates {
            broker::apply_update(&mut e, &u);
        }
    }
    assert!(!e.exposure_paused());
    // Exercise the exit engine with differing net holdings and original TP sum.
    for v in 0..2 {
        let w = e.windows.get_mut(&p.intent.key.window).unwrap();
        let outcome = p.intent.key.direction.outcomes()[v];
        w.frames[v] = Frame {
            window: p.intent.key.window,
            ..Frame::default()
        };
        w.frames[v].books[outcome] = Bbo {
            bid: [500_000_000, 480_000_000][v],
            bid_size: 10 * UNIT,
            source_ms: (p.intent.key.window + 20) * 1000,
            mono_ns: 10 * UNIT,
            valid: 2,
            ..Bbo::default()
        };
    }
    let mut out = IntentBatch::new();
    e.poll_exits(10 * UNIT, (p.intent.key.window + 20) * UNIT, &mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].kind, IntentKind::TakeProfit);
    assert_eq!(
        out[0].legs.map(|l| l.unwrap().quantity),
        [4_770_000_000, 5_200_000_000]
    );
    assert!(out[0].legs.iter().flatten().all(|l| l.entry_cash.is_none()));
}

#[test]
fn cash_buys_allow_larger_inventory_but_reject_overspend_duplicates_and_wrong_hash() {
    let mut l = LegState::new("own".into(), FIVE);
    l.cash_budget = Some(1_300_000_000);
    let f = fill("own", 5_200_000_000, 1_300_000_000, 18_000_000, 0);
    assert!(l.fill(f.clone()).unwrap());
    assert!(!l.fill(f.clone()).unwrap());
    l.observe(Status::Filled, Some(5_200_000_000)).unwrap();
    assert!(l.verified_terminal());
    let mut bad = f.clone();
    bad.trade_id = "another".into();
    assert!(l.fill(bad).is_err());
    let mut l = LegState::new("own".into(), FIVE);
    l.cash_budget = Some(1_300_000_000);
    let mut bad = f.clone();
    bad.cash_debit += 1;
    assert!(l.fill(bad).is_err());
    let mut bad = f.clone();
    bad.order_hash = "foreign".into();
    assert!(l.fill(bad).is_err());
    let mut sell = LegState::new("own".into(), FIVE);
    assert!(sell.fill(f).is_err());
}

#[test]
fn absent_order_requires_exact_confirmed_budget_spend_never_assumes_zero_fill() {
    let e = ExpectedOrder {
        hash: "own",
        account: "wallet",
        token: "2",
        sell: false,
        requested: FIVE,
        cash_budget: Some(1_300_000_000),
    };
    assert!(
        order_recovery::confirmed_cash_spent(&e, &[])
            .unwrap()
            .is_none()
    );
    let mut f = fill("own", 5_200_000_000, 1_300_000_000, 18_000_000, 0);
    f.confirmed = false;
    assert!(
        order_recovery::confirmed_cash_spent(&e, &[Fact::Fill(f.clone())])
            .unwrap()
            .is_none()
    );
    f.confirmed = true;
    assert!(matches!(
        order_recovery::confirmed_cash_spent(&e, &[Fact::Fill(f.clone())]).unwrap(),
        Some(Fact::Status {
            status: Status::Filled,
            filled: Some(5_200_000_000),
            ..
        })
    ));
    f.cash_debit -= 1; // A smaller spend does not prove a missing FOK order completed.
    assert!(
        order_recovery::confirmed_cash_spent(&e, &[Fact::Fill(f)])
            .unwrap()
            .is_none()
    );
}

#[test]
fn cash_predict_status_and_receipt_accept_fractional_actual_sizes() {
    let e = ExpectedOrder {
        hash: "own",
        account: "wallet",
        token: "2",
        sell: false,
        requested: FIVE,
        cash_budget: Some(2 * UNIT),
    };
    let order = json!({"success":true,"data":{"amount":"5000000000000000000",
        "amountFilled":"4800000000000000001","status":"FILLED",
        "order":{"hash":"own","maker":"wallet","tokenId":"2","side":0}}});
    assert!(matches!(
        order_recovery::parse(Venue::Predict, &order, &e).unwrap(),
        Fact::Status {
            status: Status::Filled,
            filled: Some(4_800_000_000),
            ..
        }
    ));
}

#[test]
fn historical_poly_5_2_rest_recovers_and_requires_all_confirmed_receipts() {
    let e = ExpectedOrder {
        hash: "own",
        account: "wallet",
        token: "2",
        sell: false,
        requested: FIVE,
        cash_budget: Some(1_300_000_000),
    };
    let order = json!({"id":"own","maker_address":"wallet","asset_id":"2","side":"BUY",
        "original_size":"5","size_matched":"5.2","status":"MATCHED","order_type":"FOK"});
    let mut f = fill("own", 5_200_000_000, 1_300_000_000, 18_000_000, 0);
    f.confirmed = false;
    assert!(order_recovery::parse(Venue::Poly, &order, &e).is_ok());
    assert!(
        order_recovery::confirmed_poly_status(&order, &e, &[])
            .unwrap()
            .is_none()
    );
    assert!(
        order_recovery::confirmed_poly_status(&order, &e, &[Fact::Fill(f.clone())])
            .unwrap()
            .is_none()
    );
    f.confirmed = true;
    assert!(matches!(
        order_recovery::confirmed_poly_status(&order, &e, &[Fact::Fill(f)]).unwrap(),
        Some(Fact::Status {
            status: Status::Filled,
            filled: Some(5_200_000_000),
            ..
        })
    ));
}

#[test]
fn historical_cash_buy_plus_cancelled_leg_unwinds_5_2_once_and_replays() {
    let (mut p, markets) = pair();
    // Historical Poly requests have no entry_cash metadata but are cash FOK.
    p.intent.legs[1].as_mut().unwrap().entry_cash = None;
    let o = p.orders[1].as_mut().unwrap();
    o.intent = p.intent;
    o.leg = p.intent.legs[1].unwrap();
    let mut body: serde_json::Value = serde_json::from_str(&o.body).unwrap();
    body["order"]["takerAmount"] = json!("5000000");
    o.body = body.to_string();
    p.orders[0].as_mut().unwrap().intent = p.intent;
    let hashes = p
        .orders
        .each_ref()
        .map(|o| o.as_ref().unwrap().hash.clone());
    let mut rows = vec![journal::record(p.intent.id(), "durable_intent", &p).unwrap()];
    for (n, fact) in [
        status(&hashes[0], Status::Cancelled, 0),
        Fact::Fill(fill(
            &hashes[1],
            5_200_000_000,
            1_300_000_000,
            18_000_000,
            0,
        )),
        status(&hashes[1], Status::Filled, 5_200_000_000),
    ]
    .into_iter()
    .enumerate()
    {
        rows.push(journal::record(format!("fact-{n}"), "verified_fact", fact).unwrap());
    }
    let mut e = engine(markets);
    let mut c = hold_arb::live_state::restore(&mut e, &rows, "test").unwrap();
    assert!(c.unresolved_hashes().is_empty());
    assert!(e.exposure_paused());
    assert!(!e.paused);
    let mut out = IntentBatch::new();
    e.poll_exits(10 * UNIT, (p.intent.key.window + 20) * UNIT, &mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].kind, IntentKind::Emergency);
    assert!(out[0].legs[0].is_none());
    assert_eq!(out[0].legs[1].unwrap().quantity, 5_200_000_000);
    assert_eq!(out[0].legs[1].unwrap().price, 10_000_000);
    out.clear();
    e.poll_exits(11 * UNIT, (p.intent.key.window + 21) * UNIT, &mut out);
    assert!(out.is_empty());
    for v in [Venue::Predict, Venue::Poly] {
        c.apply(
            Fact::Resolution {
                key: p.intent.key,
                venue: v,
                payout: if v == Venue::Poly { UNIT } else { 0 },
            },
            3,
        )
        .unwrap();
    }
    assert_eq!(c.accounts[&p.intent.key].pnl(), Some([0, 3_882_000_000]));
}
