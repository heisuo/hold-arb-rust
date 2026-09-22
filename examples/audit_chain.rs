//! Offline reproductions for review. Uses a public test key, never any network/API.
use alloy::{primitives::U256, signers::local::PrivateKeySigner};
use hold_arb::{
    broker::{LocalSign, Sign},
    config::Config,
    strategy::{Engine, Held, IntentBatch},
    types::*,
    venues::Secrets,
};
use serde_json::json;
use std::{str::FromStr, sync::Arc};

fn market(venue: Venue) -> Market {
    Market {
        venue,
        slug: "offline-audit".into(),
        market_id: "1".into(),
        window: 1000,
        end: 1300,
        tokens: ["1".into(), "2".into()],
        raw: json!({}),
        tick: Fixed(10_000_000),
        min_size: Fixed(10_000_000),
        min_cash: Fixed(if venue == Venue::Predict { UNIT } else { 0 }),
        size_step: Fixed(10_000_000),
        fee_rate: Fixed(0),
        neg_risk: false,
        yield_bearing: false,
        trading_verified: true,
    }
}
fn book(bid: u64, ask: u64, qty: u64, second: u64) -> Bbo {
    Bbo {
        bid: bid * 10_000_000,
        ask: ask * 10_000_000,
        bid_size: qty * UNIT,
        ask_size: qty * UNIT,
        source_ms: (1000 + second) * 1000,
        recv_ns: (1000 + second) * UNIT,
        mono_ns: second * UNIT,
        valid: 1,
    }
}
fn frame(b: Bbo, seq: u64) -> Frame {
    Frame {
        schema: SCHEMA,
        boot: 1,
        epoch: 1,
        seq,
        venue: 0,
        window: 1000,
        end: 1300,
        published_ns: b.mono_ns,
        books: [b, b],
    }
}
fn held_engine(quantity: u64) -> Engine {
    let c: Config = toml::from_str(include_str!("../config.080-tp097.toml")).unwrap();
    let mut e = Engine::new(c.strategy);
    e.add_window([market(Venue::Predict), market(Venue::Poly)])
        .unwrap();
    e.paused = true;
    e.held.push(Held {
        key: PairKey {
            window: 1000,
            direction: Direction::PredictYes,
            tier: 3,
        },
        policy: ExitPolicy::TakeProfit {
            bid_sum: Fixed(970_000_000),
        },
        config_version: 2,
        remaining: [quantity, 0],
        leased: false,
        exit_attempt: 0,
        last_attempt_ns: 0,
        emergency: true,
    });
    e
}
fn main() -> anyhow::Result<()> {
    // A fresh quote after partial exit has sufficient quantity, but a lifetime
    // reservation can consume all of it and suppress the retry.
    let mut e = held_engine(FIVE);
    let mut first = IntentBatch::new();
    e.on_frame(
        frame(book(50, 51, 5, 100), 1),
        100 * UNIT,
        1100 * UNIT,
        &mut first,
    );
    anyhow::ensure!(first.len() == 1, "fixture failed to produce initial exit");
    e.exit_terminal(&first[0], [3 * UNIT, 0]);
    let mut retry = IntentBatch::new();
    e.on_frame(
        frame(book(50, 51, 5, 102), 2),
        102 * UNIT,
        1102 * UNIT,
        &mut retry,
    );
    let retry_report = json!({"remaining_shares":Fixed(e.held[0].remaining[0]),"new_bid_size":"5",
        "new_bid":"0.50","min_cash":"1","retry_orders":retry.len(),"exit_attempts":e.held[0].exit_attempt});

    let mut small = held_engine(4_910_000_000);
    let mut small_out = IntentBatch::new();
    small.on_frame(
        frame(book(20, 21, 100, 100), 1),
        100 * UNIT,
        1100 * UNIT,
        &mut small_out,
    );

    let mut one_sided = held_engine(FIVE);
    let mut b = book(50, 51, 100, 100);
    b.ask = 0;
    b.ask_size = 0;
    b.valid = 0;
    let mut empty_ask = IntentBatch::new();
    one_sided.on_frame(frame(b, 1), 100 * UNIT, 1100 * UNIT, &mut empty_ask);

    // Public deterministic test key only. Do not load credentials or use Transport.
    let secrets = Arc::new(Secrets {
        signer: PrivateKeySigner::from_str(&format!("{:064x}", 1))?,
        account: "0x2222222222222222222222222222222222222222".parse()?,
        api_key: String::new(),
        api_secret: String::new(),
        passphrase: String::new(),
        jwt: String::new(),
    });
    let signer = LocalSign {
        secrets,
        nonce: U256::ZERO,
    };
    let stale = Intent {
        key: PairKey {
            window: 1000,
            direction: Direction::PredictYes,
            tier: 3,
        },
        kind: IntentKind::Entry,
        attempt: 0,
        legs: [
            Some(Leg {
                venue: Venue::Predict,
                outcome: 0,
                quantity: FIVE,
                price: 400_000_000,
                cash_reserved: 2 * UNIT,
                entry_cash: None,
            }),
            None,
        ],
        policy: ExitPolicy::TakeProfit {
            bid_sum: Fixed(970_000_000),
        },
        config_version: 2,
        signal_ns: 1,
        fill_based_tp: false,
        retry_missing_entry: false,
        signal_utc_ns: 1100 * UNIT,
    };
    let old_order_signed = signer.sign(&market(Venue::Predict), stale).is_ok();
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({"mode":"OFFLINE_NO_NETWORK","orders_submitted":0,
        "partial_unwind_retry":retry_report,
        "minimum_cash_unwind":{"owned_shares":"4.91","bid":"0.20","gross_proceeds":"0.982","minimum_cash":"1","exit_orders":small_out.len()},
        "empty_ask_with_sufficient_bid":{"owned_shares":"5","bid":"0.50","bid_size":"100","exit_orders":empty_ask.len()},
        "expired_market_still_signed":{"market_end":1300,"current_utc":utc_ns()/UNIT,"signed":old_order_signed}}))?
    );
    Ok(())
}
