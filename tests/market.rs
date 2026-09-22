use hold_arb::{market::Parser, types::*};
use serde_json::json;
fn market(v: Venue) -> Market {
    Market {
        venue: v,
        slug: "fixture".into(),
        market_id: "2448510".into(),
        window: 0,
        end: 300,
        tokens: ["yes".into(), "no".into()],
        raw: json!({}),
        tick: Fixed(1_000_000),
        min_size: Fixed(UNIT),
        min_cash: Fixed(0),
        size_step: Fixed(UNIT / 100),
        fee_rate: Fixed(0),
        neg_risk: false,
        yield_bearing: false,
        trading_verified: false,
    }
}
#[test]
fn real_predict_decimal_tail_and_complement() {
    let e: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/predict-book.json")).unwrap();
    let mut p = Parser::new(market(Venue::Predict), 1);
    let f = p.event(&e, 100, 100).unwrap().unwrap();
    assert_eq!(f.books[0].ask, 960_000_000);
    assert_eq!(f.books[1].bid, 40_000_000);
    assert_eq!(f.books[1].bid_size, f.books[0].ask_size);
    assert_eq!(f.books[1].ask_size, f.books[0].bid_size);
}
#[test]
fn poly_gap_waits_for_snapshot_and_other_side_keeps_age() {
    let mut p = Parser::new(market(Venue::Poly), 1);
    for id in ["yes", "no"] {
        p.event(&json!({"event_type":"book","asset_id":id,"timestamp":"1","bids":[{"price":"0.4","size":"10"}],"asks":[{"price":"0.5","size":"10"}]}),100,100).unwrap();
    }
    let f=p.event(&json!({"event_type":"price_change","timestamp":"2","price_changes":[{"asset_id":"yes","side":"BUY","price":"0.4","size":"5","best_bid":"0.39","best_ask":"0.5"}]}),200,200).unwrap().unwrap();
    assert_eq!(f.books[0].valid, 0);
    assert_eq!(f.books[1].mono_ns, 100);
    assert_eq!(p.pending_since, [200, 0]);
    let f=p.event(&json!({"event_type":"book","asset_id":"yes","timestamp":"3","bids":[{"price":"0.39","size":"9"}],"asks":[{"price":"0.5","size":"10"}]}),300,300).unwrap().unwrap();
    assert_eq!(f.books[0].valid, 1);
    assert_eq!(p.pending_since, [0; 2]);
    assert_eq!(f.books[1].mono_ns, 100);
}
#[test]
fn all_deltas_applied_before_hints() {
    let mut p = Parser::new(market(Venue::Poly), 1);
    p.event(&json!({"event_type":"book","asset_id":"yes","timestamp":1,"bids":[{"price":"0.4","size":"10"}],"asks":[{"price":"0.5","size":"10"}]}),1,1).unwrap();
    let f=p.event(&json!({"event_type":"price_change","timestamp":2,"price_changes":[{"asset_id":"yes","side":"BUY","price":"0.4","size":"0","best_bid":"0.3","best_ask":"0.5"},{"asset_id":"yes","side":"BUY","price":"0.3","size":"5","best_bid":"0.3","best_ask":"0.5"}]}),2,2).unwrap().unwrap();
    assert_eq!(f.books[0].valid, 1);
    assert_eq!(f.books[0].bid, 300_000_000);
}
#[test]
fn empty_ask_sentinel_does_not_force_reconnect_and_new_liquidity_recovers() {
    let mut p = Parser::new(market(Venue::Poly), 1);
    p.event(&json!({"event_type":"book","asset_id":"yes","timestamp":1,"bids":[{"price":"0.4","size":"10"}],"asks":[{"price":"0.5","size":"10"}]}),1,1).unwrap();
    let f=p.event(&json!({"event_type":"price_change","timestamp":2,"price_changes":[{"asset_id":"yes","side":"SELL","price":"0.5","size":"0","best_bid":"0.4","best_ask":"1"}]}),2,2).unwrap().unwrap();
    assert_eq!(f.books[0].valid, 2);
    assert!(f.books[0].usable_sell(2, 2_000_000, UNIT));
    assert!(!f.books[0].usable_buy(2, 2_000_000, UNIT));
    assert_eq!(p.pending_since, [0, 0]);
    let f=p.event(&json!({"event_type":"price_change","timestamp":3,"price_changes":[{"asset_id":"yes","side":"SELL","price":"0.6","size":"10","best_bid":"0.4","best_ask":"0.6"}]}),3,3).unwrap().unwrap();
    assert_eq!(f.books[0].valid, 1);
    assert_eq!(f.books[0].ask, 600_000_000);
}
