use hold_arb::{
    broker, config::Config, coordinator::Fact, journal::Record, live_state, reconcile::resolution,
    strategy::Engine, types::*,
};
use serde_json::{Value, json};

fn market() -> Value {
    serde_json::from_str::<Value>(include_str!("fixtures/predict-tie-2489818.json"))
        .unwrap()["market"]
        .clone()
}

#[test]
fn recorded_tie_supports_market_and_category_responses() {
    let m = market();
    for response in [m.clone(), json!({"markets": [m]})] {
        let r = resolution(Venue::Predict, &response).unwrap().unwrap();
        assert!(r.confirmed);
        assert_eq!(r.payouts, [UNIT / 2; 2]);
    }
}

#[test]
fn both_won_requires_complete_equal_numeric_prices() {
    for prices in [
        json!({}),
        json!({"startPrice": 86434.005}),
        json!({"startPrice": 86434.005, "endPrice": null}),
        json!({"startPrice": 86434.005, "endPrice": 86434.006}),
        json!({"startPrice": "86434.005", "endPrice": "86434.005"}),
    ] {
        let mut m = market();
        m["variantData"] = prices;
        // Do not hide malformed current data behind a legacy price pair.
        m["startPrice"] = json!(1);
        m["endPrice"] = json!(1);
        assert!(resolution(Venue::Predict, &m).is_err());
    }
}

#[test]
fn legacy_top_level_tie_and_regular_winner_still_work() {
    let mut m = market();
    let prices = m.as_object_mut().unwrap().remove("variantData").unwrap();
    m["startPrice"] = prices["startPrice"].clone();
    m["endPrice"] = prices["endPrice"].clone();
    assert_eq!(
        resolution(Venue::Predict, &m).unwrap().unwrap().payouts,
        [UNIT / 2; 2]
    );
    for winner in 0..2 {
        let mut m = market();
        m["variantData"] = Value::Null;
        m["outcomes"][1 - winner]["status"] = json!("LOST");
        let r = resolution(Venue::Predict, &m).unwrap().unwrap();
        assert_eq!(r.payouts[winner], UNIT);
        assert_eq!(r.payouts[1 - winner], 0);
    }
    m["status"] = json!("REGISTERED");
    assert!(resolution(Venue::Predict, &m).unwrap().is_none());
}

#[test]
fn recorded_tail_settles_and_releases_exposure_without_an_order() {
    // Request signatures are omitted; fixture contains public hashes, confirmed
    // facts and reconstructed non-signable budget metadata only.
    let rows: Vec<Record> =
        serde_json::from_str(include_str!("fixtures/predict-tie-ledger-20260922.json")).unwrap();
    let config: Config = toml::from_str(include_str!("../config.080-tp097.toml")).unwrap();
    let mut engine = Engine::new(config.strategy);
    let mut ledger = live_state::restore(&mut engine, &rows, "live").unwrap();
    let key = PairKey {
        window: 1790033700,
        direction: Direction::PredictNo,
        tier: 3,
    };
    assert!(engine.exposure_paused());
    assert!(!engine.paused && !engine.recovery_paused);
    assert!(ledger.unresolved_hashes().is_empty());
    assert!(ledger.accounts[&key].completed_ns.is_none());
    let prior = ledger.accounts[&key].exact.as_ref().unwrap().clone();
    assert_eq!(prior.owned[0].0, 6_296_296_296_296_295);
    let payout = resolution(Venue::Predict, &market())
        .unwrap()
        .unwrap()
        .payouts[1];
    for u in ledger
        .apply(
            Fact::Resolution {
                key,
                venue: Venue::Predict,
                payout,
            },
            1790046579 * UNIT,
        )
        .unwrap()
    {
        broker::apply_update(&mut engine, &u);
    }
    let a = &ledger.accounts[&key];
    assert!(a.completed_ns.is_some() && a.fees_verified);
    assert!(a.integrity_error.is_none());
    let exact = a.exact.as_ref().unwrap();
    assert_eq!(exact.entitlement[0].0, 3_148_148_148_148_147);
    assert_eq!(exact.cash_cost, prior.cash_cost);
    assert_eq!(exact.sale_net, prior.sale_net);
    assert_eq!(exact.pnl().iter().sum::<i128>(), 497_379_748_148_148_148);
    assert!(!engine.exposure_paused());
    let mut out = hold_arb::strategy::IntentBatch::new();
    engine.poll_exits(UNIT, 1790046579 * UNIT, &mut out);
    assert!(out.is_empty());
}
