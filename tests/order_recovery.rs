use hold_arb::{
    coordinator::Fact,
    order_recovery::{self, ExpectedOrder},
    reconcile::{LegState, Status},
    types::*,
};
#[test]
fn historical_filled_and_cancelled_orders_and_discounted_fee_recover() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/predict-historical-recovery.json")).unwrap();
    let hash = format!("0x{}", "1".repeat(64));
    let account = format!("0x{}", "a".repeat(40));
    let e = ExpectedOrder {
        hash: &hash,
        account: &account,
        token: "123",
        sell: false,
        requested: FIVE,
        cash_budget: None,
    };
    let Fact::Status { status, filled, .. } =
        order_recovery::parse(Venue::Predict, &fixture["orders"][0], &e).unwrap()
    else {
        panic!("status")
    };
    assert_eq!(status, Status::Filled);
    assert_eq!(filled, Some(FIVE));
    let mut leg = LegState::new(hash.clone(), FIVE);
    leg.observe_status(status).unwrap();
    assert!(!leg.verified_terminal());
    let mut count = 0;
    for m in fixture["matches"].as_array().unwrap() {
        if let Some(fill) = order_recovery::predict_taker_fill(m, &e, 1).unwrap() {
            assert_eq!(fill.cash_debit, 2_100_000_000);
            // Nominal chain fee was .10; actual API net fee after rebate is .09.
            assert_eq!(fill.fee_shares, 90_000_000);
            leg.fill(fill.clone()).unwrap();
            assert!(!leg.fill(fill).unwrap());
            count += 1;
        }
    }
    assert_eq!(count, 1);
    assert_eq!(leg.net(), 4_910_000_000);
    assert!(leg.verified_terminal());
    let hash2 = format!("0x{}", "2".repeat(64));
    let e2 = ExpectedOrder {
        hash: &hash2,
        account: &account,
        token: "124",
        sell: false,
        requested: FIVE,
        cash_budget: None,
    };
    assert!(matches!(
        order_recovery::parse(Venue::Predict, &fixture["orders"][1], &e2).unwrap(),
        Fact::Status {
            status: Status::Cancelled,
            filled: Some(0),
            ..
        }
    ));
}
