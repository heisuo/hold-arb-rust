use hold_arb::{
    chain_watch::Anchor,
    coordinator::Fact,
    order_recovery::{self, ExpectedOrder},
    reconcile::{LegState, Status},
    types::*,
    venues,
};
use serde_json::{Value, json};

fn fixture() -> (Value, Anchor) {
    let v: Value =
        serde_json::from_str(include_str!("fixtures/predict-rounding-20260922.json")).unwrap();
    let r = &v["receipt"];
    let a = Anchor {
        venue: Venue::Predict,
        transaction: r["transactionHash"].as_str().unwrap().into(),
        block: u64::from_str_radix(
            r["blockNumber"].as_str().unwrap().trim_start_matches("0x"),
            16,
        )
        .unwrap(),
        block_hash: r["blockHash"].as_str().unwrap().into(),
    };
    (v, a)
}
fn expected(v: &Value) -> ExpectedOrder<'_> {
    ExpectedOrder {
        hash: v["match"]["taker"]["hash"].as_str().unwrap(),
        account: v["match"]["taker"]["signer"].as_str().unwrap(),
        token: v["match"]["taker"]["outcome"]["onChainId"]
            .as_str()
            .unwrap(),
        sell: false,
        requested: FIVE,
        cash_budget: Some(2_650_000_000),
    }
}
fn recover(v: &Value, a: &Anchor) -> anyhow::Result<hold_arb::reconcile::Fill> {
    Ok(order_recovery::predict_taker_fill_proven(
        &v["match"],
        &expected(v),
        1,
        Some((&v["receipt"], a, venues::predict_exchange(false, false))),
    )?
    .unwrap())
}

#[test]
fn actual_cash_buy_recovers_exact_receipt_principal_fee_and_restart() {
    let (v, a) = fixture();
    let e = expected(&v);
    // The previous multiplication-only path reproduces the production failure.
    assert!(order_recovery::predict_taker_fill(&v["match"], &e, 1).is_err());
    let f = recover(&v, &a).unwrap();
    let x = f.exact.as_ref().unwrap();
    assert_eq!(x.gross.0, 4_568_965_517_241_379_309);
    assert_eq!(x.cash_debit.0, 2_649_999_999_999_999_999);
    assert_eq!(x.fee_shares.0, 59_554_102_259_215_220);
    assert_eq!(x.net().0, 4_509_411_414_982_164_089);
    let mut leg = LegState::new(e.hash.into(), FIVE);
    leg.cash_budget = e.cash_budget;
    let Fact::Status { status, filled, .. } =
        order_recovery::parse(Venue::Predict, &v["status"], &e).unwrap()
    else {
        panic!("status")
    };
    assert_eq!(status, Status::Filled);
    leg.observe(status, filled).unwrap();
    assert!(!leg.verified_terminal());
    assert!(leg.fill(f.clone()).unwrap());
    assert!(leg.verified_terminal());
    assert!(!leg.fill(f.clone()).unwrap());
    let mut restored: LegState =
        serde_json::from_slice(&serde_json::to_vec(&leg).unwrap()).unwrap();
    assert!(restored.verified_terminal());
    assert!(!restored.fill(f).unwrap());
    assert_eq!(restored.net(), 4_509_411_414);
}

#[test]
fn receipt_rejects_missing_duplicate_wrong_exchange_asset_account_and_reorg() {
    let (v, a) = fixture();
    let idx = v["receipt"]["logs"]
        .as_array()
        .unwrap()
        .iter()
        .position(|l| {
            l["topics"][0] == "0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6"
                && l["topics"][1] == v["match"]["taker"]["hash"]
        })
        .unwrap();
    for case in 0..9 {
        let mut bad = v.clone();
        match case {
            0 => {
                bad["receipt"]["logs"] = json!([]);
            }
            1 => {
                let l = bad["receipt"]["logs"][idx].clone();
                bad["receipt"]["logs"].as_array_mut().unwrap().push(l);
            }
            2 => {
                bad["receipt"]["logs"][idx]["address"] =
                    json!("0x1111111111111111111111111111111111111111")
            }
            3 => bad["match"]["taker"]["outcome"]["onChainId"] = json!("123"),
            4 => {
                bad["match"]["taker"]["signer"] =
                    json!("0x1111111111111111111111111111111111111111")
            }
            5 => bad["receipt"]["blockHash"] = json!(format!("0x{}", "11".repeat(32))),
            6 => bad["receipt"]["logs"][idx]["removed"] = json!(true),
            7 => bad["match"]["amountFilled"] = json!("4568965517241379308"),
            _ => bad["match"]["transactionHash"] = json!(format!("0x{}", "22".repeat(32))),
        }
        assert!(recover(&bad, &a).is_err(), "case {case}");
    }
    let mut e = expected(&v);
    e.cash_budget = Some(2_640_000_000);
    assert!(
        order_recovery::predict_taker_fill_proven(
            &v["match"],
            &e,
            1,
            Some((&v["receipt"], &a, venues::predict_exchange(false, false)))
        )
        .is_err()
    );
}

#[test]
fn receipt_supports_fractional_sell_and_preserves_post_rebate_cash_fee() {
    let (mut v, a) = fixture();
    let hash = v["match"]["taker"]["hash"].clone();
    for l in v["receipt"]["logs"].as_array_mut().unwrap() {
        if l["topics"][0] == "0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6"
            && l["topics"][1] == hash
        {
            let data = l["data"].as_str().unwrap().trim_start_matches("0x");
            l["data"] = json!(format!(
                "0x{}{}{}{}{}",
                &data[64..128],
                &data[..64],
                &data[192..256],
                &data[128..192],
                &data[256..]
            ));
        }
    }
    v["match"]["taker"]["quoteType"] = json!("Ask");
    v["match"]["taker"]["fee"] = json!({"type":"COLLATERAL","amount":"1234567890123456"});
    let mut e = expected(&v);
    e.sell = true;
    e.cash_budget = None;
    let f = order_recovery::predict_taker_fill_proven(
        &v["match"],
        &e,
        1,
        Some((&v["receipt"], &a, venues::predict_exchange(false, false))),
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        f.exact.unwrap().cash_credit.0,
        2_649_999_999_999_999_999 - 1_234_567_890_123_456
    );
}

#[test]
fn recorded_wallet_rounding_then_exact_rest_replays_without_clearing_wal() {
    let rows: Vec<hold_arb::journal::Record> = serde_json::from_str(include_str!(
        "fixtures/predict-status-rounding-20260922.json"
    ))
    .unwrap();
    let replay = hold_arb::broker::recover(&rows, "live").unwrap();
    assert!(replay.ledger.unresolved_hashes().is_empty());
    let account = replay.ledger.accounts.values().next().unwrap();
    assert!(account.integrity_error.is_none());
    assert_eq!(account.cash_cost, [1_700_000_000, 2_261_600_000]);
    assert_eq!(
        account.exact.as_ref().unwrap().owned[0].0,
        4_910_000_000_000_000_000
    );
    let restored: hold_arb::coordinator::Coordinator =
        serde_json::from_slice(&serde_json::to_vec(&replay.ledger).unwrap()).unwrap();
    assert!(restored.unresolved_hashes().is_empty());
}

#[test]
fn status_rounding_only_accepts_receipt_proven_one_nanoshare_interval() {
    let rows: Vec<hold_arb::journal::Record> = serde_json::from_str(include_str!(
        "fixtures/predict-status-rounding-20260922.json"
    ))
    .unwrap();
    let f = rows
        .iter()
        .find_map(|r| {
            if let Ok(Fact::Fill(f)) = serde_json::from_value::<Fact>(r.body.clone())
                && f.anchor.as_ref().is_some_and(|a| a.venue == Venue::Predict)
            {
                return Some(f);
            }
            None
        })
        .unwrap();
    let state = || {
        let mut s = LegState::new(f.order_hash.clone(), FIVE);
        s.cash_budget = Some(1_750_000_000);
        s
    };
    let mut s = state();
    s.observe(Status::Filled, Some(FIVE)).unwrap();
    s.fill(f.clone()).unwrap();
    s.observe(Status::Filled, Some(FIVE - 1)).unwrap();
    assert!(s.verified_terminal());
    s.observe(Status::Filled, Some(FIVE)).unwrap();
    assert_eq!(s.reported_filled, Some(FIVE - 1));
    assert!(s.observe(Status::Filled, Some(FIVE + 1)).is_err());
    assert!(s.observe(Status::Filled, Some(FIVE - 2)).is_err());
    for case in 0..3 {
        let mut s = state();
        let mut bad = f.clone();
        match case {
            0 => bad.anchor = None,
            1 => bad.confirmed = false,
            _ => bad.anchor.as_mut().unwrap().venue = Venue::Poly,
        }
        s.observe(Status::Filled, Some(FIVE)).unwrap();
        s.fill(bad).unwrap();
        assert!(s.observe(Status::Filled, Some(FIVE - 1)).is_err());
    }
}
