use hold_arb::{
    config::Config,
    strategy::{Engine, Held, IntentBatch},
    types::*,
};
fn config() -> Config {
    toml::from_str(include_str!("../config.example.toml")).unwrap()
}
fn market(v: Venue) -> Market {
    Market {
        venue: v,
        slug: "btc-updown-5m-1000".into(),
        market_id: "1".into(),
        window: 1000,
        end: 1300,
        tokens: ["1".into(), "2".into()],
        raw: serde_json::json!({}),
        tick: Fixed(10_000_000),
        min_size: Fixed(UNIT / 100),
        min_cash: Fixed(if v == Venue::Predict { UNIT } else { 0 }),
        size_step: Fixed(UNIT / 100),
        fee_rate: Fixed(0),
        neg_risk: false,
        yield_bearing: false,
        trading_verified: true,
    }
}
fn book(bid: u64, ask: u64, q: u64) -> Bbo {
    Bbo {
        bid: bid * 10_000_000,
        ask: ask * 10_000_000,
        bid_size: q * UNIT,
        ask_size: q * UNIT,
        source_ms: 1_100_000,
        recv_ns: 1100 * UNIT,
        mono_ns: 100 * UNIT,
        valid: 1,
    }
}
fn setup() -> Engine {
    let mut e = Engine::new(config().strategy);
    e.balance_ns = 100 * UNIT;
    e.add_window([market(Venue::Predict), market(Venue::Poly)])
        .unwrap();
    e
}
fn frame(v: u64, books: [Bbo; 2], seq: u64) -> Frame {
    Frame {
        schema: SCHEMA,
        boot: 1,
        epoch: 1,
        seq,
        venue: v,
        window: 1000,
        end: 1300,
        published_ns: 100 * UNIT,
        books,
    }
}
fn feed(e: &mut Engine, a: [Bbo; 2], b: [Bbo; 2]) -> IntentBatch {
    let mut out = IntentBatch::new();
    e.on_frame(frame(0, a, 1), 100 * UNIT, 1100 * UNIT, &mut out);
    e.on_frame(frame(1, b, 1), 100 * UNIT, 1100 * UNIT, &mut out);
    out
}
#[test]
fn one_frame_many_tiers_and_once() {
    let mut e = setup();
    let o = feed(
        &mut e,
        [book(19, 20, 100), book(79, 80, 100)],
        [book(79, 80, 100), book(19, 21, 100)],
    );
    assert_eq!(o.len(), 10);
    assert_eq!(e.inflight, 10);
    let mut second = IntentBatch::new();
    e.on_frame(
        frame(1, [book(79, 80, 100), book(19, 21, 100)], 2),
        100 * UNIT,
        1100 * UNIT,
        &mut second,
    );
    assert!(second.is_empty());
}
#[test]
fn minimum_applies_only_to_selected_predict_side() {
    let mut e = setup();
    let o = feed(
        &mut e,
        [book(79, 80, 100), book(19, 20, 100)],
        [book(19, 21, 100), book(19, 21, 100)],
    );
    assert_eq!(o.len(), 10);
    assert!(o.iter().all(|i| i.key.direction == Direction::PredictNo));
}
#[test]
fn not_reuse_same_five_shares() {
    let mut e = setup();
    let o = feed(
        &mut e,
        [book(19, 20, 5), book(79, 80, 5)],
        [book(79, 80, 5), book(19, 21, 5)],
    );
    assert_eq!(o.len(), 1);
    let mut out = IntentBatch::new();
    e.on_frame(
        frame(0, [book(19, 20, 5), book(79, 80, 5)], 2),
        100 * UNIT,
        1100 * UNIT,
        &mut out,
    );
    assert!(out.is_empty());
}
#[test]
fn insufficient_one_venue_no_pair_no_claim() {
    let mut e = setup();
    e.cash[1] = 0;
    assert!(
        feed(
            &mut e,
            [book(19, 20, 100), book(79, 80, 100)],
            [book(79, 80, 100), book(19, 21, 100)]
        )
        .is_empty()
    );
    assert_eq!(e.reserved, [0; 2]);
    assert!(!e.windows[&1000].claims[0][0]);
}
#[test]
fn stale_other_outcome_not_refreshed() {
    let mut e = setup();
    let mut old = book(19, 21, 100);
    old.mono_ns = 0;
    old.source_ms = 1;
    assert!(
        feed(
            &mut e,
            [book(19, 20, 100), book(79, 80, 100)],
            [book(79, 80, 100), old]
        )
        .is_empty()
    );
}
#[test]
fn pending_tier_does_not_block_next() {
    let mut e = setup();
    let o = feed(
        &mut e,
        [book(44, 45, 100), book(54, 55, 100)],
        [book(59, 60, 100), book(49, 50, 100)],
    );
    assert_eq!(o.len(), 1);
    let mut out = IntentBatch::new();
    e.on_frame(
        frame(1, [book(59, 60, 100), book(44, 45, 100)], 2),
        100 * UNIT,
        1100 * UNIT,
        &mut out,
    );
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].key.tier, 1);
}
#[test]
fn restored_claim_not_reentered() {
    let mut e = setup();
    e.restore_claim(PairKey {
        window: 1000,
        direction: Direction::PredictYes,
        tier: 0,
    });
    let o = feed(
        &mut e,
        [book(19, 20, 100), book(79, 80, 100)],
        [book(79, 80, 100), book(19, 21, 100)],
    );
    assert_eq!(o.len(), 9);
}
#[test]
fn take_profit_uses_bid_and_lease_survives_quote() {
    let mut e = setup();
    e.paused = true;
    let k = PairKey {
        window: 1000,
        direction: Direction::PredictYes,
        tier: 0,
    };
    e.held.push(Held {
        key: k,
        policy: ExitPolicy::TakeProfit {
            bid_sum: Fixed(1_030_000_000),
        },
        config_version: 1,
        remaining: [FIVE; 2],
        leased: false,
        exit_attempt: 0,
        last_attempt_ns: 0,
        emergency: false,
    });
    let o = feed(
        &mut e,
        [book(50, 55, 100), book(40, 45, 100)],
        [book(40, 45, 100), book(50, 55, 100)],
    );
    assert!(o.is_empty());
    let mut out = IntentBatch::new();
    e.on_frame(
        frame(1, [book(40, 45, 100), book(53, 55, 100)], 2),
        100 * UNIT,
        1100 * UNIT,
        &mut out,
    );
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].kind, IntentKind::TakeProfit);
    assert!(e.held[0].leased);
    let mut again = IntentBatch::new();
    e.on_frame(
        frame(1, [book(40, 45, 100), book(53, 55, 100)], 3),
        100 * UNIT,
        1100 * UNIT,
        &mut again,
    );
    assert!(again.is_empty());
}
#[test]
fn settlement_never_tp() {
    let mut e = setup();
    e.paused = true;
    e.held.push(Held {
        key: PairKey {
            window: 1000,
            direction: Direction::PredictYes,
            tier: 0,
        },
        policy: ExitPolicy::Settlement,
        config_version: 1,
        remaining: [FIVE; 2],
        leased: false,
        exit_attempt: 0,
        last_attempt_ns: 0,
        emergency: false,
    });
    assert!(
        feed(
            &mut e,
            [book(80, 85, 100), book(10, 15, 100)],
            [book(10, 15, 100), book(80, 85, 100)]
        )
        .is_empty()
    );
}
#[test]
fn tp_rejects_net_under_minimum() {
    let mut e = setup();
    e.config.tiers[0].exit_policy = "take_profit".into();
    e.config.tiers[0].tp_bid_sum = Some(Fixed(1_030_000_000));
    let w = e.windows.get_mut(&1000).unwrap();
    w.markets[0].min_size = Fixed(FIVE);
    w.markets[0].fee_rate = Fixed(70_000_000);
    assert!(
        feed(
            &mut e,
            [book(44, 45, 100), book(54, 55, 100)],
            [book(59, 60, 100), book(49, 50, 100)]
        )
        .is_empty()
    );
}
#[test]
fn config_strict() {
    let mut c = config();
    c.validate().unwrap();
    c.strategy.tiers[0].exit_policy = "take_profit".into();
    assert!(c.validate().is_err());
}

#[test]
fn deployed_profile_is_valid_with_only_080_enabled_and_app_channel() {
    let c: Config = toml::from_str(include_str!("../config.080-tp097.toml")).unwrap();
    c.validate().unwrap();
    assert_eq!(c.notifications.channel, "app");
    assert!(c.strategy.strict_entry_threshold && c.strategy.single_shot_exit);
    assert_eq!(c.strategy.tiers.iter().filter(|t| t.enabled).count(), 1);
    let t = &c.strategy.tiers[3];
    assert!(t.enabled);
    assert_eq!(t.entry_sum, Fixed(800_000_000));
    for d in [Direction::PredictYes, Direction::PredictNo] {
        assert_eq!(
            t.policy(d).unwrap(),
            ExitPolicy::TakeProfit {
                bid_sum: Fixed(970_000_000)
            }
        );
    }
    let legacy = config();
    assert!(legacy.strategy.tiers.iter().all(|t| t.enabled));
    assert_eq!(legacy.notifications.channel, "wechat");
}

#[test]
fn single_080_tier_both_directions_tp097_and_claim_identity() {
    let mut e = setup();
    for (i, t) in e.config.tiers.iter_mut().enumerate() {
        t.enabled = i == 3;
    }
    e.config.tiers[3].exit_policy = "take_profit".into();
    e.config.tiers[3].tp_bid_sum = Some(Fixed(970_000_000));
    let entries = feed(&mut e, [book(39, 40, 100); 2], [book(39, 40, 100); 2]);
    assert_eq!(entries.len(), 2);
    for i in &entries {
        assert_eq!(i.key.tier, 3);
        assert_eq!(
            i.policy,
            ExitPolicy::TakeProfit {
                bid_sum: Fixed(970_000_000)
            }
        );
        e.entry_terminal(i, [FIVE; 2], [2 * UNIT; 2], true);
    }
    // Offers already sum to .99; executable bids are only .96, so no TP.
    let mut below = IntentBatch::new();
    e.on_frame(
        frame(0, [book(48, 49, 100); 2], 2),
        100 * UNIT,
        1100 * UNIT,
        &mut below,
    );
    e.on_frame(
        frame(1, [book(48, 50, 100); 2], 2),
        100 * UNIT,
        1100 * UNIT,
        &mut below,
    );
    assert!(below.is_empty());
    let mut exits = IntentBatch::new();
    e.on_frame(
        frame(1, [book(49, 50, 100); 2], 3),
        100 * UNIT,
        1100 * UNIT,
        &mut exits,
    );
    assert_eq!(exits.len(), 2);
    for i in &exits {
        assert_eq!(i.kind, IntentKind::TakeProfit);
        assert_eq!(i.key.tier, 3);
        e.exit_terminal(i, [FIVE; 2]);
    }
    // Returning below the entry level never re-enters this round.
    let mut again = IntentBatch::new();
    e.on_frame(
        frame(0, [book(19, 20, 100); 2], 4),
        100 * UNIT,
        1100 * UNIT,
        &mut again,
    );
    e.on_frame(
        frame(1, [book(19, 21, 100); 2], 4),
        100 * UNIT,
        1100 * UNIT,
        &mut again,
    );
    assert!(again.is_empty());
}

#[test]
fn single_shot_uses_strict_ask_entry_and_sends_each_exit_once_without_liquidity_gate() {
    let c: Config = toml::from_str(include_str!("../config.080-tp097.toml")).unwrap();
    let mut e = Engine::new(c.strategy);
    e.balance_ns = 100 * UNIT;
    e.add_window([market(Venue::Predict), market(Venue::Poly)])
        .unwrap();
    // Exactly .80 is no longer an entry.
    assert!(feed(&mut e, [book(39, 40, 100); 2], [book(39, 40, 100); 2]).is_empty());
    let mut entries = IntentBatch::new();
    e.on_frame(
        frame(1, [book(38, 39, 100); 2], 2),
        100 * UNIT,
        1100 * UNIT,
        &mut entries,
    );
    assert_eq!(entries.len(), 2);
    for i in &entries {
        e.entry_terminal(i, [4_910_000_000, FIVE], [2 * UNIT; 2], true);
    }
    // Exit has an empty ask side and only one share at bid. Predict proceeds
    // are below min_cash, and min_size is deliberately larger than the position.
    let mut low = book(20, 21, 1);
    low.ask = 0;
    low.ask_size = 0;
    low.valid = 2;
    e.windows.get_mut(&1000).unwrap().markets[0].min_size = Fixed(10 * UNIT);
    let mut exits = IntentBatch::new();
    e.on_frame(frame(0, [low; 2], 3), 100 * UNIT, 1100 * UNIT, &mut exits);
    e.on_frame(
        frame(1, [book(77, 78, 1); 2], 3),
        100 * UNIT,
        1100 * UNIT,
        &mut exits,
    );
    assert_eq!(exits.len(), 2);
    for i in &exits {
        assert_eq!(i.kind, IntentKind::TakeProfit);
        assert_eq!(i.legs[0].unwrap().quantity, 4_910_000_000);
        assert_eq!(i.legs[1].unwrap().quantity, FIVE);
        for vi in 0..2 {
            use alloy::primitives::U256;
            use hold_arb::venues::{Secrets, prepare};
            let m = &e.windows[&1000].markets[vi];
            let leg = i.legs[vi].unwrap();
            assert_eq!(leg.price, m.tick.0);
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
            let signed = prepare(&s, m, *i, 1, 1100000, U256::ZERO).unwrap();
            let b: serde_json::Value = serde_json::from_str(&signed.body).unwrap();
            let proceeds = mul(m.tick.0, leg.quantity);
            if vi == 0 {
                assert_eq!(b["data"]["pricePerShare"], (m.tick.0 * UNIT).to_string());
                assert_eq!(
                    b["data"]["order"]["takerAmount"],
                    (proceeds * UNIT).to_string()
                );
                assert_eq!(b["data"]["isFillOrKill"], false);
            } else {
                assert_eq!(b["order"]["takerAmount"], (proceeds / 1000).to_string());
                assert_eq!(b["orderType"], "FAK");
            }
        }
        e.exit_terminal(i, [3 * UNIT, 0]);
    }
    let mut retry = IntentBatch::new();
    let mut fresh_low = low;
    fresh_low.mono_ns = 102 * UNIT;
    fresh_low.source_ms = 1102000;
    let mut high = book(77, 78, 100);
    high.mono_ns = 102 * UNIT;
    high.source_ms = 1102000;
    e.on_frame(
        frame(0, [fresh_low; 2], 4),
        102 * UNIT,
        1102 * UNIT,
        &mut retry,
    );
    e.on_frame(frame(1, [high; 2], 4), 102 * UNIT, 1102 * UNIT, &mut retry);
    assert!(retry.is_empty());
    assert!(
        e.held
            .iter()
            .all(|h| h.exit_attempt == 1 && h.remaining == [1_910_000_000, FIVE])
    );
}

#[test]
fn strict_predict_floor_uses_ask_not_bid_and_zero_fill_exit_is_not_retried() {
    let mut e = setup();
    e.config.strict_entry_threshold = true;
    e.config.single_shot_exit = true;
    assert!(feed(&mut e, [book(19, 20, 100); 2], [book(19, 21, 100); 2]).is_empty());
    let mut entries = IntentBatch::new();
    // Ask .21 qualifies even though bid is .19.
    e.on_frame(
        frame(0, [book(19, 21, 100); 2], 2),
        100 * UNIT,
        1100 * UNIT,
        &mut entries,
    );
    assert!(!entries.is_empty());
    e.entry_terminal(&entries[0], [FIVE, 0], [UNIT, 0], false);
    let mut exits = IntentBatch::new();
    e.poll_exits(100 * UNIT, 1100 * UNIT, &mut exits);
    assert_eq!(exits.len(), 1);
    e.exit_terminal(&exits[0], [0, 0]);
    let mut again = IntentBatch::new();
    let mut fresh = book(19, 21, 100);
    fresh.mono_ns = 102 * UNIT;
    fresh.source_ms = 1102000;
    e.on_frame(frame(0, [fresh; 2], 3), 102 * UNIT, 1102 * UNIT, &mut again);
    e.poll_exits(102 * UNIT, 1102 * UNIT, &mut again);
    assert!(again.is_empty());
    assert_eq!(e.held[0].exit_attempt, 1);
    assert_eq!(e.held[0].remaining, [FIVE, 0]);
}

#[test]
fn archive_can_be_disabled_without_changing_old_configs() {
    let text = include_str!("../config.example.toml");
    let old: Config = toml::from_str(&text.replace("archive_enabled = true", "")).unwrap();
    assert!(old.collector.archive_enabled);
    let no_history: Config =
        toml::from_str(&text.replace("archive_enabled = true", "archive_enabled = false")).unwrap();
    no_history.validate().unwrap();
    assert!(!no_history.collector.archive_enabled);
}

#[test]
fn confirmed_unpaired_fill_exits_without_another_quote() {
    let mut e = setup();
    let entries = feed(
        &mut e,
        [book(44, 45, 100), book(54, 55, 100)],
        [book(59, 60, 100), book(49, 50, 100)],
    );
    assert_eq!(entries.len(), 1);
    e.entry_terminal(&entries[0], [4_910_000_000, 0], [2_250_000_000, 0], false);
    let mut exits = IntentBatch::new();
    e.poll_exits(
        100 * UNIT + 50_000_000,
        1100 * UNIT + 50_000_000,
        &mut exits,
    );
    assert_eq!(exits.len(), 1);
    assert_eq!(exits[0].kind, IntentKind::Emergency);
    assert_eq!(exits[0].legs[0].unwrap().quantity, 4_910_000_000);
    assert!(exits[0].legs[1].is_none());
    let mut repeated = IntentBatch::new();
    e.poll_exits(
        100 * UNIT + 60_000_000,
        1100 * UNIT + 60_000_000,
        &mut repeated,
    );
    assert!(repeated.is_empty());
}

#[test]
fn emergency_poll_crosses_at_minimum_tick_without_using_stale_cached_price() {
    let mut e = setup();
    let entries = feed(
        &mut e,
        [book(44, 45, 100), book(54, 55, 100)],
        [book(59, 60, 100), book(49, 50, 100)],
    );
    e.entry_terminal(&entries[0], [FIVE, 0], [2_250_000_000, 0], false);
    let mut exits = IntentBatch::new();
    e.poll_exits(102 * UNIT, 1102 * UNIT, &mut exits);
    assert_eq!(exits.len(), 1);
    assert_eq!(exits[0].legs[0].unwrap().price, 10_000_000);
    assert!(e.held[0].leased);
}

#[test]
fn poly_v2_cash_fee_does_not_reduce_sellable_shares() {
    let mut e = setup();
    e.config.tiers[0].exit_policy = "take_profit".into();
    e.config.tiers[0].tp_bid_sum = Some(Fixed(1_030_000_000));
    let w = e.windows.get_mut(&1000).unwrap();
    w.markets[1].min_size = Fixed(FIVE);
    w.markets[1].fee_rate = Fixed(70_000_000);
    let out = feed(
        &mut e,
        [book(44, 45, 100), book(54, 55, 100)],
        [book(59, 60, 100), book(49, 50, 100)],
    );
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].legs[1].unwrap().quantity, FIVE);
    assert!(out[0].legs[1].unwrap().cash_reserved > 2_500_000_000);
}

#[test]
fn emergency_sells_tradable_floor_and_keeps_dust() {
    let mut e = setup();
    let entries = feed(
        &mut e,
        [book(44, 45, 100), book(54, 55, 100)],
        [book(59, 60, 100), book(49, 50, 100)],
    );
    e.entry_terminal(&entries[0], [4_909_999_999, 0], [2_250_000_000, 0], false);
    let mut exits = IntentBatch::new();
    e.poll_exits(100 * UNIT + 1, 1100 * UNIT + 1, &mut exits);
    assert_eq!(exits.len(), 1);
    assert_eq!(exits[0].legs[0].unwrap().quantity, 4_900_000_000);
    e.exit_terminal(&exits[0], [4_900_000_000, 0]);
    assert_eq!(e.held[0].remaining, [9_999_999, 0]);
    let mut again = IntentBatch::new();
    e.poll_exits(101 * UNIT, 1101 * UNIT, &mut again);
    assert!(again.is_empty());
    assert!(!e.held[0].leased);
}

#[test]
fn selected_poly_ask_floor_both_directions_without_consuming_claim() {
    for direction in [Direction::PredictYes, Direction::PredictNo] {
        for price in [11, 19, 20, 21] {
            let mut e = setup();
            e.config = toml::from_str::<Config>(include_str!("../config.080-tp097.toml"))
                .unwrap()
                .strategy;
            let oi = direction.outcomes();
            let mut predict = [book(89, 90, 100); 2];
            predict[oi[0]] = book(54, 55, 100);
            // The unselected Poly side is below the floor and must not block entry.
            let mut poly = [book(9, 10, 100); 2];
            poly[oi[1]] = book(10, price, 100);
            let entries = feed(&mut e, predict, poly);
            if price > 20 {
                assert_eq!(entries.len(), 1);
                assert_eq!(entries[0].key.direction, direction);
            } else {
                assert!(entries.is_empty());
                assert_eq!(e.reserved, [0; 2]);
                assert_eq!(e.inflight, 0);
                assert!(!e.windows[&1000].claims[direction.index()][3]);
                poly[oi[1]] = book(19, 21, 100);
                let mut recovered = IntentBatch::new();
                e.on_frame(frame(1, poly, 2), 100 * UNIT, 1100 * UNIT, &mut recovered);
                assert_eq!(recovered.len(), 1);
            }
        }
    }
}

#[test]
fn poly_floor_does_not_block_take_profit() {
    let mut e = setup();
    e.config.single_shot_exit = true;
    e.held.push(Held {
        key: PairKey {
            window: 1000,
            direction: Direction::PredictYes,
            tier: 3,
        },
        policy: ExitPolicy::TakeProfit {
            bid_sum: Fixed(970_000_000),
        },
        config_version: 3,
        remaining: [FIVE; 2],
        leased: false,
        exit_attempt: 0,
        last_attempt_ns: 0,
        emergency: false,
    });
    let exits = feed(&mut e, [book(80, 81, 100); 2], [book(17, 18, 100); 2]);
    assert_eq!(exits.len(), 1);
    assert_eq!(exits[0].kind, IntentKind::TakeProfit);
}
