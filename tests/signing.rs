use alloy::{primitives::U256, signers::local::PrivateKeySigner};
use hold_arb::{
    types::*,
    venues::{Secrets, prepare},
};
#[test]
fn official_sdk_vectors_all_variants() {
    check_vectors(include_str!("fixtures/signing.json"), false, 300);
}
#[test]
fn official_sdk_cash_buy_vectors_all_variants() {
    check_vectors(include_str!("fixtures/cash-signing.json"), true, 300);
}
#[test]
fn closing_market_keeps_official_sdk_expiry_for_buys_tp_and_emergency() {
    // Includes the production rejection at 104 seconds, the API's 120s
    // boundary, and the final second. SDK hashes prove signed expiry agrees
    // with the transmitted field, not merely that the JSON was changed.
    for remaining in [121, 120, 119, 104, 10, 1] {
        check_vectors(include_str!("fixtures/signing.json"), false, remaining);
        check_vectors(include_str!("fixtures/cash-signing.json"), true, remaining);
    }
}
fn check_vectors(data: &str, cash_buy: bool, remaining: u64) {
    let cases: serde_json::Value = serde_json::from_str(data).unwrap();
    let s = Secrets {
        signer: "1111111111111111111111111111111111111111111111111111111111111111"
            .parse::<PrivateKeySigner>()
            .unwrap(),
        account: "0x2222222222222222222222222222222222222222"
            .parse()
            .unwrap(),
        api_key: "fixture".into(),
        api_secret: String::new(),
        passphrase: String::new(),
        jwt: String::new(),
    };
    for c in cases.as_array().unwrap() {
        let v = if c["venue"] == "predict" {
            Venue::Predict
        } else {
            Venue::Poly
        };
        let sell = c["sell"].as_bool().unwrap();
        let m = Market {
            venue: v,
            slug: "fixture".into(),
            market_id: "1".into(),
            window: 1700000000,
            end: 1700000000 + remaining,
            tokens: ["123456789".into(), "9".into()],
            raw: serde_json::json!({}),
            tick: Fixed(10_000_000),
            min_size: Fixed(UNIT / 100),
            min_cash: Fixed(0),
            size_step: Fixed(UNIT / 100),
            fee_rate: Fixed(20_000_000),
            neg_risk: c["neg"].as_bool().unwrap(),
            yield_bearing: c["yielding"].as_bool().unwrap(),
            trading_verified: true,
        };
        let l = Leg {
            venue: v,
            outcome: 0,
            quantity: FIVE,
            price: 400_000_000,
            cash_reserved: 2 * UNIT,
            entry_cash: cash_buy.then_some(2 * UNIT),
        };
        let mut legs = [None, None];
        legs[v.index()] = Some(l);
        let i = Intent {
            key: PairKey {
                window: m.window,
                direction: Direction::PredictYes,
                tier: 0,
            },
            kind: if sell {
                IntentKind::TakeProfit
            } else {
                IntentKind::Entry
            },
            attempt: 0,
            legs,
            policy: ExitPolicy::Settlement,
            config_version: 1,
            signal_ns: 0,
            fill_based_tp: false,
            retry_missing_entry: false,
            signal_utc_ns: 0,
        };
        let signed = prepare(&s, &m, i, 123456, 1700000000000, U256::from(7)).unwrap();
        let body: serde_json::Value = serde_json::from_str(&signed.body).unwrap();
        if v == Venue::Predict {
            assert_eq!(body["data"]["isFillOrKill"], !sell);
            assert_eq!(body["data"]["order"]["expiration"], 1700000300u64);
        } else {
            assert_eq!(body["orderType"], if sell { "FAK" } else { "FOK" });
        }
        let sig = if v == Venue::Predict {
            &body["data"]["order"]["signature"]
        } else {
            &body["order"]["signature"]
        };
        assert_eq!(signed.hash, c["hash"].as_str().unwrap(), "hash case {c}");
        assert_eq!(
            sig.as_str().unwrap().to_lowercase(),
            c["signature"].as_str().unwrap().to_lowercase(),
            "signature case {c}"
        );
        if v == Venue::Predict && sell {
            let mut emergency = i;
            emergency.kind = IntentKind::Emergency;
            emergency.legs[0].as_mut().unwrap().price = m.tick.0;
            let signed = prepare(&s, &m, emergency, 123456, 1700000000000, U256::from(7)).unwrap();
            let mut reference = m.clone();
            reference.end = 1700000300;
            let expected = prepare(
                &s,
                &reference,
                emergency,
                123456,
                1700000000000,
                U256::from(7),
            )
            .unwrap();
            assert_eq!(signed.hash, expected.hash);
            assert_eq!(signed.body, expected.body);
            let body: serde_json::Value = serde_json::from_str(&signed.body).unwrap();
            assert_eq!(body["data"]["order"]["expiration"], 1700000300u64);
            assert_eq!(body["data"]["isFillOrKill"], false);
        }
    }
}
