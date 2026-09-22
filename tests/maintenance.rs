//! Pure fixtures: no private key loading and no network/order submission.
use alloy::primitives::U256;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use hold_arb::{
    broker::Sign,
    rules,
    session::{LEASE_NS, Session, auth_deadline},
    types::*,
    venues::Secrets,
};
use serde_json::json;
use std::sync::Arc;
fn market(v: Venue) -> Market {
    let w = utc_ns() / UNIT / 300 * 300;
    Market {
        venue: v,
        slug: format!("btc-updown-5m-{w}"),
        market_id: "123".into(),
        window: w,
        end: w + 300,
        tokens: ["11".into(), "12".into()],
        raw: json!({}),
        tick: Fixed(UNIT / 100),
        min_size: Fixed(UNIT / 100),
        min_cash: Fixed(UNIT),
        size_step: Fixed(UNIT / 100),
        fee_rate: Fixed(UNIT / 50),
        neg_risk: false,
        yield_bearing: false,
        trading_verified: true,
    }
}
fn secret(v: Venue) -> Arc<Secrets> {
    let exp = utc_ns() / UNIT + 3600;
    Arc::new(Secrets {
        signer: "1111111111111111111111111111111111111111111111111111111111111111"
            .parse()
            .unwrap(),
        account: "0x2222222222222222222222222222222222222222"
            .parse()
            .unwrap(),
        api_key: "public-fixture".into(),
        api_secret: String::new(),
        passphrase: String::new(),
        jwt: if v == Venue::Predict {
            format!(
                "fixture.{}.fixture",
                URL_SAFE_NO_PAD.encode(json!({"exp":exp}).to_string())
            )
        } else {
            String::new()
        },
    })
}
fn intent(m: &Market) -> Intent {
    Intent {
        key: PairKey {
            window: m.window,
            direction: Direction::PredictYes,
            tier: 0,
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
        policy: ExitPolicy::Settlement,
        config_version: 3,
        signal_ns: mono_ns(),
        fill_based_tp: false,
        retry_missing_entry: false,
        signal_utc_ns: utc_ns(),
    }
}
#[test]
fn jwt_missing_expiry_and_expired_are_rejected() {
    let s = secret(Venue::Predict);
    let now = utc_ns();
    assert!(auth_deadline(&s, Venue::Predict, now).unwrap() > now);
    assert!(auth_deadline(&s, Venue::Predict, now + 4000 * UNIT).is_err());
    let mut bad = (*s).clone();
    bad.jwt = "opaque".into();
    assert!(auth_deadline(&bad, Venue::Predict, now).is_err());
}
#[test]
fn refresh_preserves_orders_but_nonce_or_tick_change_invalidates_old_signatures() {
    let s = secret(Venue::Predict);
    let a = Session::new(Venue::Predict, s.clone()).unwrap();
    let mut m = market(Venue::Predict);
    a.publish(s.clone(), vec![(m.clone(), U256::ZERO)], mono_ns())
        .unwrap();
    let o = a.sign(&m, intent(&m)).unwrap();
    assert!(a.accepts(&o, mono_ns(), utc_ns()));
    a.publish(s.clone(), vec![(m.clone(), U256::ZERO)], mono_ns())
        .unwrap();
    assert!(a.accepts(&o, mono_ns(), utc_ns()));
    a.publish(s.clone(), vec![(m.clone(), U256::from(1))], mono_ns())
        .unwrap();
    assert!(!a.accepts(&o, mono_ns(), utc_ns()));
    let new = a.sign(&m, intent(&m)).unwrap();
    assert!(a.accepts(&new, mono_ns(), utc_ns()));
    m.tick = Fixed(UNIT / 1000);
    a.publish(s.clone(), vec![(m.clone(), U256::from(1))], mono_ns())
        .unwrap();
    assert!(!a.accepts(&new, mono_ns(), utc_ns()));
    assert!(!a.ready(m.window, mono_ns() + LEASE_NS, utc_ns()));
}
#[test]
fn refresh_does_not_extend_auth_without_reauthentication() {
    let s = secret(Venue::Poly);
    let a = Session::new(Venue::Poly, s.clone()).unwrap();
    let until = a.current().auth_until_utc;
    a.publish(s, vec![(market(Venue::Poly), U256::ZERO)], mono_ns())
        .unwrap();
    assert_eq!(a.current().auth_until_utc, until);
}
#[test]
fn predict_tick_and_outcome_validation_has_no_silent_default() {
    let mut m = market(Venue::Predict);
    m.raw = json!({"markets":[{"tradingStatus":"OPEN","status":"REGISTERED","marketVariant":"CRYPTO_UP_DOWN","variantData":{"priceFeedSymbol":"BTCUSDT"},"decimalPrecision":3,"feeRateBps":200,"isNegRisk":false,"isYieldBearing":false,"outcomes":[{"indexSet":1,"name":"Up","onChainId":"11"},{"indexSet":2,"name":"Down","onChainId":"12"}]}]});
    let ok = rules::verify_predict(m.clone()).unwrap();
    assert_eq!(ok.tick.0, UNIT / 1000);
    assert_eq!(
        ok.raw["local_rule_evidence"]["exchange_minimum_cash_verified"],
        false
    );
    m.raw["markets"][0]["outcomes"][0]["name"] = json!("Down");
    assert!(rules::verify_predict(m.clone()).is_err());
    m.raw["markets"][0]["decimalPrecision"] = json!(null);
    assert!(rules::verify_predict(m).is_err());
}
#[test]
fn poly_v2_rules_compare_both_books_and_fee_sources() {
    let mut m = market(Venue::Poly);
    m.raw = json!({"active":true,"closed":false,"acceptingOrders":true,"conditionId":"condition","feesEnabled":true,"feeSchedule":{"rate":0.07}});
    let c = json!({"ao":true,"c":"condition","t":[{"t":"11","o":"Up"},{"t":"12","o":"Down"}],"mts":0.01,"mos":5,"fd":{"r":0.07,"e":1}});
    let mut books = std::array::from_fn(
        |i| json!({"asset_id":m.tokens[i],"market":"condition","neg_risk":false,"tick_size":"0.01","min_order_size":"5"}),
    );
    assert!(
        rules::verify_poly(m.clone(), &c, &books)
            .unwrap()
            .trading_verified
    );
    books[1]["tick_size"] = json!("0.001");
    assert!(rules::verify_poly(m.clone(), &c, &books).is_err());
    books[1]["tick_size"] = json!("0.01");
    m.raw["feeSchedule"]["rate"] = json!(0.08);
    assert!(rules::verify_poly(m, &c, &books).is_err());
}
#[test]
fn metadata_refresh_preserves_consumed_slots_and_invalidates_cached_quotes() {
    let c: hold_arb::config::Config =
        toml::from_str(include_str!("../config.example.toml")).unwrap();
    let mut e = hold_arb::strategy::Engine::new(c.strategy);
    let mut m = [market(Venue::Predict), market(Venue::Poly)];
    let w = m[0].window;
    e.add_window(m.clone()).unwrap();
    e.windows.get_mut(&w).unwrap().claims[0][0] = true;
    e.windows.get_mut(&w).unwrap().frames[0].books[0].valid = 1;
    m[0].tick = Fixed(UNIT / 1000);
    e.add_window(m.clone()).unwrap();
    assert!(e.windows[&w].claims[0][0]);
    assert_eq!(e.windows[&w].frames[0].books[0].valid, 0);
    m[0].tokens[0] = "99".into();
    assert!(e.add_window(m).is_err());
}
#[test]
fn recovery_clear_cannot_clear_integrity_or_admission_pause() {
    let c: hold_arb::config::Config =
        toml::from_str(include_str!("../config.example.toml")).unwrap();
    let mut e = hold_arb::strategy::Engine::new(c.strategy);
    e.paused = true;
    e.admission_paused = true;
    e.recovery_paused = true;
    hold_arb::broker::apply_update(&mut e, &hold_arb::coordinator::Update::RecoveryPause(false));
    assert!(!e.recovery_paused && e.paused && e.admission_paused);
}
#[test]
fn chain_anchor_requires_canonical_successful_three_confirmation_receipt() {
    let a = hold_arb::chain_watch::Anchor {
        venue: Venue::Poly,
        transaction: "tx".into(),
        block: 100,
        block_hash: "old".into(),
    };
    let r = json!({"status":"0x1","transactionHash":"tx","blockNumber":"0x64","blockHash":"old"});
    assert!(hold_arb::chain_watch::validate(&a, &r, &json!({"hash":"old"}), 102).is_ok());
    assert!(hold_arb::chain_watch::validate(&a, &r, &json!({"hash":"new"}), 102).is_err());
    assert!(hold_arb::chain_watch::validate(&a, &r, &json!({"hash":"old"}), 101).is_err());
    assert!(
        hold_arb::chain_watch::validate(&a, &json!(null), &json!({"hash":"old"}), 200).is_err()
    );
}

#[test]
fn authentication_rotation_never_renews_account_or_nonce_lease() {
    let s = secret(Venue::Predict);
    let a = Session::new(Venue::Predict, s.clone()).unwrap();
    let m = market(Venue::Predict);
    let time = mono_ns();
    a.publish(s, vec![(m.clone(), U256::ZERO)], time).unwrap();
    a.rotate_authenticated(secret(Venue::Predict)).unwrap();
    assert_eq!(a.current().permits[&m.window].checked_ns, time);
    assert!(!a.ready(m.window, time + LEASE_NS, utc_ns()));
}

#[test]
fn poly_trade_wakeup_uses_order_hashes_not_trade_uuid() {
    let a = format!("0x{}", "1".repeat(64));
    let b = format!("0x{}", "2".repeat(64));
    let e = hold_arb::private_feed::WalletEvent {
        venue: Venue::Poly,
        received_ns: 0,
        data: json!({"id":"trade-uuid","taker_order_id":a,"maker_orders":[{"order_id":b},{"order_id":b},{"order_id":"invalid"}]}),
    };
    let hashes = hold_arb::private_feed::order_hashes(&e);
    assert_eq!(hashes.len(), 2);
    assert!(hashes.contains(&a) && hashes.contains(&b));
}
