use hold_arb::{
    journal,
    monitor::{
        pair_view,
        quotes::Quotes,
        wal::{Index, Tail},
    },
    reconcile::PairAccounting,
    types::*,
};
use std::path::PathBuf;
fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/monitor-live")
}
#[test]
fn sanitized_live_pairs_reconcile_exact_costs_and_profit_and_duplicate_facts() {
    let root = fixture();
    let mut tail = Tail::default();
    tail.poll(&root.join("intent.wal")).unwrap();
    assert!(tail.caught_up);
    let records = journal::recover(&root.join("intent.wal"), false).unwrap();
    let mut twice = Index::default();
    for record in records {
        twice.apply(record.clone()).unwrap();
        twice.apply(record).unwrap();
    }
    let mut completed = 0;
    for path in std::fs::read_dir(root.join("pairs")).unwrap() {
        let a: PairAccounting =
            serde_json::from_slice(&std::fs::read(path.unwrap().path()).unwrap()).unwrap();
        let r = pair_view(
            a.key,
            &tail.index,
            Some(&a),
            &Quotes::default(),
            utc_ns(),
            mono_ns(),
        );
        let duplicate = pair_view(
            a.key,
            &twice,
            Some(&a),
            &Quotes::default(),
            utc_ns(),
            mono_ns(),
        );
        assert_eq!(
            serde_json::to_value(&r).unwrap(),
            serde_json::to_value(&duplicate).unwrap()
        );
        let flow = &tail.index.flows[&a.key];
        assert!(!flow.invalid);
        assert_eq!(flow.cost, a.exact.as_ref().unwrap().cash_cost.map(|x| x.0));
        if a.completed_ns.is_some() {
            completed += 1;
            let expected = a.exact.as_ref().unwrap().pnl();
            assert!((r.pnl.unwrap() - (expected[0] + expected[1]) as f64 / 1e18).abs() < 1e-12);
        }
        let text = serde_json::to_string(&r).unwrap();
        for sensitive in [
            "signature",
            "headers",
            "request",
            "private_key",
            "order_hash",
            "pred_sk_",
        ] {
            assert!(!text.contains(sensitive));
        }
    }
    assert_eq!(completed, 8);
    let key = PairKey {
        window: 1790021100,
        direction: Direction::PredictYes,
        tier: 3,
    };
    let r = pair_view(
        key,
        &tail.index,
        None,
        &Quotes::default(),
        utc_ns(),
        mono_ns(),
    );
    assert_eq!(r.legs[0].entry_price, Some(0.34));
    // Poly reports integer microshares, so a 2.2 cash / 3.666667-share fill
    // has an effective average a fraction of a micro-price below 0.60.
    assert!((r.legs[1].entry_price.unwrap() - 0.6).abs() < 1e-7);
}
