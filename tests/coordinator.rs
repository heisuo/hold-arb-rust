use hold_arb::{
    coordinator::{Coordinator, Fact, Update},
    execution::PreparedPair,
    reconcile::{Fill, Status},
    types::*,
    venues::SignedLeg,
};
fn pair() -> PreparedPair {
    let i = Intent {
        key: PairKey {
            window: 1000,
            direction: Direction::PredictYes,
            tier: 0,
        },
        kind: IntentKind::Entry,
        attempt: 0,
        legs: std::array::from_fn(|v| {
            Some(Leg {
                venue: if v == 0 { Venue::Predict } else { Venue::Poly },
                outcome: v,
                quantity: FIVE,
                price: 400_000_000,
                cash_reserved: 2 * UNIT,
                entry_cash: None,
            })
        }),
        policy: ExitPolicy::Settlement,
        config_version: 1,
        signal_ns: 1,
        fill_based_tp: false,
        retry_missing_entry: false,
        signal_utc_ns: 1,
    };
    PreparedPair {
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
    }
}
fn filled(v: usize) -> Fact {
    Fact::Fill(Fill {
        anchor: None,
        exact: None,
        order_hash: format!("hash-{v}"),
        trade_id: "shared-chain-tx".into(),
        log_index: v as u32,
        gross: FIVE,
        fee_shares: UNIT / 10,
        cash_debit: 2 * UNIT,
        cash_credit: 0,
        fee_cash: 0,
        confirmed: true,
        observed_ns: 2,
    })
}
fn status(v: usize, s: Status, q: u64) -> Fact {
    Fact::Status {
        hash: format!("hash-{v}"),
        status: s,
        filled: Some(q),
    }
}
#[test]
fn exact_fee_survives_restart_and_resolution() {
    use hold_arb::exact::{Atoms, ExactFill};
    let p = pair();
    let key = p.intent.key;
    let mut c = Coordinator::default();
    c.register(p, "shadow").unwrap();
    let Fact::Fill(mut f) = filled(0) else {
        unreachable!()
    };
    let raw_fee = 100_000_000_000_000_001u128;
    f.fee_shares = 100_000_001;
    f.exact = Some(ExactFill {
        gross: Atoms(5_000_000_000_000_000_000),
        fee_shares: Atoms(raw_fee),
        cash_debit: Atoms(2_000_000_000_000_000_000),
        cash_credit: Atoms(0),
        fee_cash: Atoms(0),
    });
    c.apply(Fact::Fill(f), 2).unwrap();
    c.apply(status(0, Status::Filled, FIVE), 3).unwrap();
    c.apply(status(1, Status::Cancelled, 0), 4).unwrap();
    let mut c: Coordinator = serde_json::from_slice(&serde_json::to_vec(&c).unwrap()).unwrap();
    c.apply(
        Fact::Resolution {
            key,
            venue: Venue::Predict,
            payout: UNIT,
        },
        5,
    )
    .unwrap();
    c.apply(
        Fact::Resolution {
            key,
            venue: Venue::Poly,
            payout: 0,
        },
        6,
    )
    .unwrap();
    let a = &c.accounts[&key];
    assert_eq!(
        a.exact.as_ref().unwrap().pnl()[0],
        2_899_999_999_999_999_999
    );
    assert_eq!(a.pnl().unwrap()[0], 2_899_999_999);
    assert_eq!(a.exact.as_ref().unwrap().fee_shares[0].0, raw_fee);
}
#[test]
fn late_fill_waits_and_recovery_preserves_claim() {
    let p = pair();
    let key = p.intent.key;
    let mut c = Coordinator::default();
    c.register(p.clone(), "shadow").unwrap();
    assert!(
        c.apply(status(0, Status::Cancelled, FIVE), 2)
            .unwrap()
            .is_empty()
    );
    c.apply(status(1, Status::Cancelled, 0), 3).unwrap();
    let updates = c.apply(filled(0), 4).unwrap();
    assert!(updates.iter().any(|u| matches!(
        u,
        Update::EntryTerminal {
            full: false,
            net: [4_900_000_000, 0],
            ..
        }
    )));
    let bytes = serde_json::to_vec(&c).unwrap();
    let mut restored: Coordinator = serde_json::from_slice(&bytes).unwrap();
    assert!(restored.claimed(key));
    assert!(restored.register(p, "shadow").is_err());
    assert!(restored.apply(filled(0), 5).unwrap().is_empty());
}
#[test]
fn shared_transaction_does_not_duplicate_cash() {
    let p = pair();
    let key = p.intent.key;
    let mut c = Coordinator::default();
    c.register(p, "shadow").unwrap();
    for v in 0..2 {
        c.apply(filled(v), 2).unwrap();
        c.apply(status(v, Status::Filled, FIVE), 3).unwrap();
    }
    assert_eq!(c.accounts[&key].cash_cost, [2 * UNIT; 2]);
    for v in [Venue::Predict, Venue::Poly] {
        c.apply(
            Fact::Resolution {
                key,
                venue: v,
                payout: 0,
            },
            4,
        )
        .unwrap();
    }
    assert_eq!(c.accounts[&key].pnl(), Some([-2_000_000_000; 2]));
}
#[test]
fn contradictory_late_fill_and_status_do_not_mutate_completed_ledger() {
    let p = pair();
    let k = p.intent.key;
    let mut c = Coordinator::default();
    c.register(p, "test").unwrap();
    c.apply(status(0, Status::Cancelled, 0), 1).unwrap();
    c.apply(status(1, Status::Cancelled, 0), 1).unwrap();
    let before = serde_json::to_value(&c.accounts[&k]).unwrap();
    assert!(c.apply(filled(0), 2).is_err());
    assert!(c.apply(status(0, Status::Filled, FIVE), 2).is_err());
    assert_eq!(serde_json::to_value(&c.accounts[&k]).unwrap(), before);
    assert!(c.unresolved_hashes().is_empty());
}

#[test]
fn chain_invalidation_removes_pnl_and_survives_replay() {
    let p = pair();
    let key = p.intent.key;
    let mut c = Coordinator::default();
    c.register(p, "test").unwrap();
    for v in 0..2 {
        c.apply(filled(v), 2).unwrap();
        c.apply(status(v, Status::Filled, FIVE), 3).unwrap();
    }
    for venue in [Venue::Predict, Venue::Poly] {
        c.apply(
            Fact::Resolution {
                key,
                venue,
                payout: UNIT,
            },
            4,
        )
        .unwrap();
    }
    assert!(c.accounts[&key].pnl().is_some());
    let updates = c
        .apply(
            Fact::Invalidated {
                hash: "hash-0".into(),
                reason: "canonical block changed".into(),
            },
            5,
        )
        .unwrap();
    assert!(updates.iter().any(|u| matches!(u, Update::Pause)));
    assert!(c.accounts[&key].pnl().is_none());
    let restored: Coordinator = serde_json::from_slice(&serde_json::to_vec(&c).unwrap()).unwrap();
    assert!(restored.accounts[&key].pnl().is_none());
}

#[test]
fn contradictory_late_fact_flags_old_profit_without_inventing_a_reversal() {
    let p = pair();
    let key = p.intent.key;
    let mut c = Coordinator::default();
    c.register(p, "test").unwrap();
    for v in 0..2 {
        c.apply(filled(v), 2).unwrap();
        c.apply(status(v, Status::Filled, FIVE), 3).unwrap();
    }
    for venue in [Venue::Predict, Venue::Poly] {
        c.apply(
            Fact::Resolution {
                key,
                venue,
                payout: UNIT,
            },
            4,
        )
        .unwrap();
    }
    let before = c.accounts[&key].cash_cost;
    let late = status(0, Status::Cancelled, 0);
    assert!(c.apply(late.clone(), 5).is_err());
    let updates = c.mark_conflict(&late);
    assert!(updates.iter().any(|u| matches!(u, Update::Pause)));
    assert!(c.accounts[&key].pnl().is_none());
    assert_eq!(c.accounts[&key].cash_cost, before);
}
