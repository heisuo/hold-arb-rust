use hold_arb::{
    broker,
    config::Config,
    coordinator::{Coordinator, Fact},
    execution::PreparedPair,
    fill_pricing::take_profit_policy,
    journal::Record,
    live_state,
    monitor::{self, quotes::Quotes, wal::Index},
    reconcile::{Fill, Status},
    strategy::{Engine, Held, IntentBatch},
    types::*,
    venues::SignedLeg,
};
use serde_json::json;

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
                venue: if v == 0 { Venue::Predict } else { Venue::Poly },
                outcome: v,
                quantity: FIVE,
                price: 400_000_000,
                cash_reserved: 3 * UNIT,
                entry_cash: None,
            })
        }),
        policy: ExitPolicy::TakeProfit {
            bid_sum: Fixed(970_000_000),
        },
        fill_based_tp: true,
        retry_missing_entry: false,
        config_version: 4,
        signal_ns: 1,
        signal_utc_ns: 1100 * UNIT,
    }
}
fn engine() -> Engine {
    let c: Config = toml::from_str(include_str!("../config.080-tp097.toml")).unwrap();
    c.validate().unwrap();
    let mut e = Engine::new(c.strategy);
    e.add_window(std::array::from_fn(|v| Market {
        venue: if v == 0 { Venue::Predict } else { Venue::Poly },
        slug: "test".into(),
        market_id: "1".into(),
        window: 1000,
        end: 1300,
        tokens: ["1".into(), "2".into()],
        raw: json!({}),
        tick: Fixed(10_000_000),
        min_size: Fixed(10_000_000),
        min_cash: Fixed(UNIT),
        size_step: Fixed(10_000_000),
        fee_rate: Fixed(0),
        neg_risk: false,
        yield_bearing: false,
        trading_verified: true,
    }))
    .unwrap();
    e
}
fn quotes(e: &mut Engine, direction: Direction, predict_bid: u64, poly_bid: u64) {
    let w = e.windows.get_mut(&1000).unwrap();
    for v in 0..2 {
        let bid = [predict_bid, poly_bid][v];
        w.frames[v].books[direction.outcomes()[v]] = Bbo {
            bid,
            ask: bid + 10_000_000,
            bid_size: 20 * UNIT,
            ask_size: 20 * UNIT,
            source_ms: 1_100_000,
            recv_ns: 1100 * UNIT,
            mono_ns: 100 * UNIT,
            valid: 1,
        };
    }
}

#[test]
fn selected_predict_bid_gates_both_legs_but_keeps_slippage_floor() {
    for direction in [Direction::PredictYes, Direction::PredictNo] {
        let mut e = engine();
        let mut i = intent();
        i.key.direction = direction;
        e.held.push(Held {
            key: i.key,
            policy: i.policy,
            config_version: 4,
            remaining: [FIVE; 2],
            leased: false,
            exit_attempt: 0,
            last_attempt_ns: 0,
            emergency: false,
        });
        quotes(&mut e, direction, 190_000_000, 800_000_000);
        let mut out = IntentBatch::new();
        e.poll_exits(100 * UNIT, 1100 * UNIT, &mut out);
        assert!(out.is_empty());
        assert_eq!(e.held[0].exit_attempt, 0);
        assert!(!e.held[0].leased);
        quotes(&mut e, direction, 200_000_000, 770_000_000);
        e.poll_exits(100 * UNIT, 1100 * UNIT, &mut out);
        assert_eq!(out.len(), 1);
        assert!(out[0].legs.iter().all(Option::is_some));
        assert_eq!(out[0].legs[0].unwrap().price, 10_000_000); // NOT .20 limit.
        assert_eq!(out[0].kind, IntentKind::TakeProfit);
        out.clear();
        e.poll_exits(100 * UNIT, 1100 * UNIT, &mut out);
        assert!(out.is_empty());
    }
}

#[test]
fn emergency_ignores_predict_floor_and_missing_quotes() {
    let mut e = engine();
    let i = intent();
    e.held.push(Held {
        key: i.key,
        policy: i.policy,
        config_version: 4,
        remaining: [FIVE, 0],
        leased: false,
        exit_attempt: 0,
        last_attempt_ns: 0,
        emergency: true,
    });
    let mut out = IntentBatch::new();
    e.poll_exits(100 * UNIT, 1100 * UNIT, &mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].kind, IntentKind::Emergency);
    assert_eq!(out[0].legs[0].unwrap().price, 10_000_000);
}

#[test]
fn actual_price_threshold_is_exact_and_legacy_and_settlement_are_preserved() {
    let i = intent();
    let unit = 1_000_000_000_000_000_000u128;
    for (sum, target) in [
        (unit * 87 / 100 - 1, 970_000_000),
        (unit * 87 / 100, 970_000_000),
        (unit * 9 / 10, UNIT),
        (unit * 9 / 10 + 1, UNIT + 1),
    ] {
        let p = [unit * 4 / 10, sum - unit * 4 / 10];
        assert_eq!(
            take_profit_policy(&i, p, [unit; 2]).unwrap(),
            ExitPolicy::TakeProfit {
                bid_sum: Fixed(target)
            }
        );
    }
    let mut old = i;
    old.fill_based_tp = false;
    assert_eq!(
        take_profit_policy(&old, [unit; 2], [unit; 2]).unwrap(),
        old.policy
    );
    let mut settlement = i;
    settlement.policy = ExitPolicy::Settlement;
    assert_eq!(
        take_profit_policy(&settlement, [unit; 2], [unit; 2]).unwrap(),
        ExitPolicy::Settlement
    );
    assert_eq!(
        take_profit_policy(&i, [0, unit], [0, unit]).unwrap(),
        i.policy
    );
}

#[test]
fn confirmed_vwap_updates_strategy_replay_and_monitor_once_both_legs_finish() {
    let i = intent();
    let pair = PreparedPair {
        intent: i,
        orders: std::array::from_fn(|v| {
            Some(SignedLeg {
                venue: i.legs[v].unwrap().venue,
                hash: format!("hash-{v}"),
                body: String::new(),
                intent: i,
                leg: i.legs[v].unwrap(),
                signed_ns: 1,
                deadline_ns: 0,
                deadline_utc_ns: 0,
            })
        }),
    };
    let mut ledger = Coordinator::default();
    ledger.register(pair.clone(), "live").unwrap();
    let mut e = engine();
    let mut records = vec![Record {
        id: "entry".into(),
        kind: "durable_intent".into(),
        utc_ns: 1100 * UNIT,
        body: serde_json::to_value(pair).unwrap(),
    }];
    // Predict: 2 @ .30 + 3 @ .50 => .42; Poly: 5 @ .48 => .48.
    // Poly cash fee and Predict share fees must NOT change the execution VWAP.
    let fills = [
        (0, 2 * UNIT, 600_000_000, 0, 20_000_000),
        (0, 3 * UNIT, 1_500_000_000, 0, 30_000_000),
        (1, FIVE, 2_500_000_000, 100_000_000, 0),
    ];
    let mut facts = Vec::new();
    for (n, (v, gross, cash_debit, fee_cash, fee_shares)) in fills.into_iter().enumerate() {
        facts.push(Fact::Fill(Fill {
            anchor: None,
            exact: None,
            order_hash: format!("hash-{v}"),
            trade_id: format!("t{n}"),
            log_index: n as u32,
            gross,
            cash_debit,
            fee_cash,
            fee_shares,
            cash_credit: 0,
            confirmed: true,
            observed_ns: 1100 * UNIT,
        }));
    }
    facts.push(Fact::Status {
        hash: "hash-0".into(),
        status: Status::Filled,
        filled: Some(FIVE),
    });
    facts.push(Fact::Status {
        hash: "hash-1".into(),
        status: Status::Filled,
        filled: Some(FIVE),
    });
    for (n, fact) in facts.into_iter().enumerate() {
        for u in ledger.apply(fact.clone(), 1100 * UNIT).unwrap() {
            broker::apply_update(&mut e, &u);
        }
        if n < 4 {
            assert!(e.held.is_empty());
        }
        records.push(Record {
            id: format!("f{n}"),
            kind: "verified_fact".into(),
            utc_ns: 1100 * UNIT,
            body: serde_json::to_value(fact).unwrap(),
        });
    }
    let target = ExitPolicy::TakeProfit {
        bid_sum: Fixed(UNIT),
    };
    assert_eq!(e.held[0].policy, target);
    quotes(&mut e, Direction::PredictYes, 400_000_000, 590_000_000);
    let mut out = IntentBatch::new();
    e.poll_exits(100 * UNIT, 1100 * UNIT, &mut out);
    assert!(out.is_empty());
    quotes(&mut e, Direction::PredictYes, 400_000_000, 600_000_000);
    e.poll_exits(100 * UNIT, 1100 * UNIT, &mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].policy, target);
    let mut replayed = engine();
    live_state::restore(&mut replayed, &records, "live").unwrap();
    assert_eq!(replayed.held[0].policy, target);
    let mut settlement_replay = engine();
    settlement_replay.config.settlement_only = true;
    live_state::restore(&mut settlement_replay, &records, "live").unwrap();
    quotes(
        &mut settlement_replay,
        Direction::PredictYes,
        600_000_000,
        600_000_000,
    );
    let mut suppressed = IntentBatch::new();
    settlement_replay.poll_exits(100 * UNIT, 1100 * UNIT, &mut suppressed);
    assert!(suppressed.is_empty()); // Old TP intents remain auditable but cannot sell.
    let mut index = Index::default();
    for r in records {
        index.apply(r).unwrap();
    }
    let view = monitor::pair_view(
        i.key,
        &index,
        ledger.accounts.get(&i.key),
        &Quotes::default(),
        1100 * UNIT,
        100 * UNIT,
    );
    assert_eq!(view.tp, Some(1.0));
}

#[test]
fn emergency_dust_keeps_ownership_but_unblocks_and_survives_late_confirmation() {
    for vi in 0..2 {
        for late in [false, true] {
            let mut e = engine();
            e.config.settlement_only = true;
            let i = intent();
            let mut net = [0; 2];
            net[vi] = 5_135_136_000;
            e.entry_terminal(&i, net, [0; 2], false);
            assert!(e.exposure_paused());
            let mut out = IntentBatch::new();
            e.poll_exits(100 * UNIT, 1100 * UNIT, &mut out);
            assert_eq!(out.len(), 1);
            assert_eq!(out[0].kind, IntentKind::Emergency);
            assert_eq!(out[0].legs[vi].unwrap().quantity, 5_130_000_000);
            if late {
                e.retire_ended(1400 * UNIT);
                assert!(e.windows.contains_key(&1000));
                assert_eq!(e.held.len(), 1);
            }
            let mut sold = [0; 2];
            sold[vi] = 5_130_000_000;
            e.exit_terminal(&out[0], sold);
            assert!(!e.exposure_paused());
            assert_eq!(e.held[0].remaining[vi], 5_136_000);
            let mut retry = IntentBatch::new();
            e.poll_exits(102 * UNIT, 1102 * UNIT, &mut retry);
            assert!(retry.is_empty());
            e.retire_ended(1400 * UNIT);
            assert!(e.held.is_empty());
            assert!(e.windows.is_empty());
        }
    }
}

#[test]
fn exposure_boundary_uses_each_venue_step_not_cash_or_minimum_size() {
    for vi in 0..2 {
        let step = [1_000_000, 10_000_000][vi];
        for (remaining, blocking) in [(0, false), (step - 1, false), (step, true), (UNIT, true)] {
            let mut e = engine();
            e.windows.get_mut(&1000).unwrap().markets[vi].size_step = Fixed(step);
            e.windows.get_mut(&1000).unwrap().markets[vi].min_size = Fixed(10 * UNIT);
            let i = intent();
            let mut net = [0; 2];
            net[vi] = FIVE;
            e.entry_terminal(&i, net, [0; 2], false);
            let mut sold = [0; 2];
            sold[vi] = FIVE - remaining;
            e.exit_terminal(&i, sold);
            assert_eq!(
                e.exposure_paused(),
                blocking,
                "venue {vi}, left {remaining}"
            );
        }
    }
    let mut e = engine();
    e.windows.clear();
    e.entry_terminal(&intent(), [1, 0], [0; 2], false);
    assert!(e.exposure_paused()); // Unknown rules cannot establish dust.
}

#[test]
fn entry_dust_alone_never_blocks_and_other_pairs_remain_blocked() {
    let mut e = engine();
    let i = intent();
    e.entry_terminal(&i, [1, 0], [0; 2], false);
    assert!(!e.exposure_paused());
    let mut second = i;
    second.key.direction = Direction::PredictNo;
    e.entry_terminal(&second, [0, FIVE], [0; 2], false);
    assert!(e.exposure_paused());
    e.exit_terminal(&i, [0; 2]);
    assert!(e.exposure_paused());
    e.exit_terminal(&second, [0, FIVE]);
    assert!(!e.exposure_paused());
    assert_eq!(e.held[0].remaining, [1, 0]);
}

#[test]
fn settlement_profile_and_override_emit_settlement_entries_for_both_directions() {
    let c: Config = toml::from_str(include_str!("../config.080-settlement.toml")).unwrap();
    c.validate().unwrap();
    assert!(c.strategy.settlement_only);
    assert_eq!(c.strategy.tiers.iter().filter(|t| t.enabled).count(), 1);
    for d in [Direction::PredictYes, Direction::PredictNo] {
        assert_eq!(
            c.strategy.tiers[3].policy(d).unwrap(),
            ExitPolicy::Settlement
        );
    }
    let mut e = engine(); // Old TP tiers, global override still wins.
    e.config.settlement_only = true;
    e.balance_ns = 100 * UNIT;
    let mut out = IntentBatch::new();
    for v in 0..2 {
        e.on_frame(
            Frame {
                schema: SCHEMA,
                boot: 1,
                epoch: 1,
                seq: 1,
                venue: v,
                window: 1000,
                end: 1300,
                published_ns: 100 * UNIT,
                books: [Bbo {
                    bid: 380_000_000,
                    ask: 390_000_000,
                    bid_size: 100 * UNIT,
                    ask_size: 100 * UNIT,
                    source_ms: 1_100_000,
                    recv_ns: 1100 * UNIT,
                    mono_ns: 100 * UNIT,
                    valid: 1,
                }; 2],
            },
            100 * UNIT,
            1100 * UNIT,
            &mut out,
        );
    }
    assert_eq!(out.len(), 2);
    for i in &out {
        assert_eq!(i.policy, ExitPolicy::Settlement);
        e.entry_terminal(i, [FIVE; 2], [2 * UNIT; 2], true);
    }
    for d in [Direction::PredictYes, Direction::PredictNo] {
        quotes(&mut e, d, 900_000_000, 900_000_000);
    }
    out.clear();
    e.poll_exits(100 * UNIT, 1100 * UNIT, &mut out);
    assert!(out.is_empty());
}
