use hold_arb::{
    notify::{Notice, Outbox, report_notice, summarize},
    reconcile::PairAccounting,
    types::*,
};

#[test]
fn expected_missing_entry_wait_is_quiet_but_faults_still_alert() {
    use hold_arb::notify::{health_sentence, runtime_fault};
    let mut h = serde_json::json!({"utc_ns":1000*UNIT,"detail":{
        "paused":true,"expected_entry_wait":true,"waiting_entry_pairs":1,"unresolved_orders":0
    }});
    assert!(runtime_fault(Some(&h), 1000, 100).is_none());
    assert!(health_sentence("交易策略", Some(&h), 1000).contains("等待补买，暂不新开仓"));
    assert!(runtime_fault(Some(&h), 1020, 100).is_some()); // stale service heartbeat
    h["detail"]["ipc_dropped"] = serde_json::json!(8_223_475);
    assert!(runtime_fault(Some(&h), 1000, 100).is_none()); // baseline is not a fault
    h["detail"]["expected_entry_wait"] = serde_json::json!(false);
    assert!(health_sentence("交易策略", Some(&h), 1000).contains("暂不新开仓"));
}

#[test]
fn report_is_chinese_summary_not_a_health_json_dump() {
    let d = tempfile::tempdir().unwrap();
    let now = utc_ns();
    std::fs::write(d.path().join("arbd.health.json"),serde_json::json!({"utc_ns":now,"pid":999,"detail":{"mode":"SHADOW","frames":90000,"cash":[100000000000u64,100000000000u64],"paused":false,"unresolved_orders":2}}).to_string()).unwrap();
    let n = report_notice(d.path(), "shadow", 0, 7200, 0).unwrap();
    assert!(n.title.contains("观察模式"));
    assert!(n.content.contains("未执行真实买卖"));
    assert!(n.content.contains("交易策略：运行正常；待核对订单 2 笔"));
    for raw in [
        "utc_ns",
        "frames",
        "pid",
        "SHADOW",
        "{",
        "}",
        "100000000000",
    ] {
        assert!(!n.content.contains(raw), "{raw}");
    }
}

#[test]
fn independent_heartbeat_does_not_hide_stalled_task() {
    use hold_arb::notify::runtime_fault;
    let mut h = serde_json::json!({"utc_ns":1000*UNIT,"detail":{"task":{"running":true,"progress_age_seconds":20,"success_age_seconds":20,"failures":0}}});
    assert!(runtime_fault(Some(&h), 1000, 100).is_none());
    h["detail"]["task"]["progress_age_seconds"] = serde_json::json!(61);
    assert!(
        runtime_fault(Some(&h), 1000, 100)
            .unwrap()
            .contains("没有进展")
    );
    h["detail"]["task"] = serde_json::json!({"running":false,"progress_age_seconds":3,"success_age_seconds":121,"failures":3});
    assert!(
        runtime_fault(Some(&h), 1000, 100)
            .unwrap()
            .contains("持续失败")
    );
}

#[test]
fn quiet_policy_preserves_reports_and_faults_without_replaying_recoveries() {
    let d = tempfile::tempdir().unwrap();
    let out = Outbox::open(&d.path().join("o.db"), 5).unwrap();
    for id in [
        "shadow-alert-marketd-poly-1",
        "shadow-recovery-arbd-2",
        "shadow-report-0-7200",
        "shadow-runtime-fault-arbd-3",
        "shadow-report-correction-0-7200-hash",
    ] {
        out.enqueue(&Notice {
            id: id.into(),
            title: "test".into(),
            content: "test".into(),
            priority: 1,
        })
        .unwrap();
    }
    assert_eq!(out.apply_runtime_only_policy().unwrap(), 2);
    assert_eq!(out.apply_runtime_only_policy().unwrap(), 0);
    for _ in 0..2 {
        let (n, _) = out.next(100).unwrap().unwrap();
        assert!(!n.id.contains("recovery") && !n.id.contains("correction"));
        out.accepted(&n.id, "ok").unwrap();
    }
    assert!(out.next(100).unwrap().is_none());
    out.enqueue_report_with_corrections(&Notice {
        id: "shadow-report-7200-14400".into(),
        title: "two hour".into(),
        content: "current figures".into(),
        priority: 1,
    })
    .unwrap();
    let (report, _) = out.next(100).unwrap().unwrap();
    assert!(report.content.contains("历史修正 1 份"));
    assert_eq!(out.status_counts().unwrap()["included_in_report"], 1);
}
fn pair(t: u8, completed: Option<u64>, profit: i64) -> PairAccounting {
    PairAccounting {
        integrity_error: None,
        exact: None,
        key: PairKey {
            window: 1000,
            direction: Direction::PredictYes,
            tier: t,
        },
        mode: "shadow".into(),
        entered_ns: 1,
        completed_ns: completed,
        exit_class: "settlement".into(),
        cash_cost: [UNIT; 2],
        sale_net: [0; 2],
        entitlement: [(UNIT as i64 + profit) as u64, UNIT],
        cash_received: [0; 2],
        fee_cash: [10; 2],
        fee_shares: [20; 2],
        fees_verified: true,
    }
}
#[test]
fn late_facts_create_one_revision_and_keep_original_report() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    std::fs::create_dir(dir.join("pairs")).unwrap();
    let path = dir.join("pairs/pair.json");
    std::fs::write(&path, serde_json::to_vec(&pair(0, None, 0)).unwrap()).unwrap();
    report_notice(dir, "shadow", 0, 7200, 0).unwrap();
    let original = std::fs::read(dir.join("reports/0-7200.json")).unwrap();
    std::fs::write(
        &path,
        serde_json::to_vec(&pair(0, Some(100 * UNIT), -100)).unwrap(),
    )
    .unwrap();
    let out = Outbox::open(&dir.join("notifications.sqlite"), 5).unwrap();
    assert_eq!(
        hold_arb::notify::enqueue_corrections(dir, "shadow", &out).unwrap(),
        1
    );
    assert_eq!(
        hold_arb::notify::enqueue_corrections(dir, "shadow", &out).unwrap(),
        0
    );
    assert_eq!(out.count().unwrap(), 1);
    assert_eq!(
        std::fs::read(dir.join("reports/0-7200.json")).unwrap(),
        original
    );
}
#[test]
fn future_entries_do_not_rewrite_earlier_pending_counts() {
    let mut p = pair(0, None, 0);
    p.entered_ns = 7201 * UNIT;
    assert_eq!(summarize("shadow", 0, 7200, &[p]).unresolved, 0);
}
#[test]
fn summary_dedup_unresolved_fee_not_double_counted() {
    let p = pair(0, Some(15 * UNIT), 100);
    let u = pair(1, None, 0);
    let s = summarize("shadow", 10, 20, &[p.clone(), p, u]);
    assert_eq!(s.completed, 1);
    assert_eq!(s.wins, 1);
    assert_eq!(s.pnl, [100, 0]);
    assert_eq!(s.unresolved, 1);
}
#[test]
fn completion_window_not_entry_window() {
    let p = pair(0, Some(20 * UNIT), -100);
    assert_eq!(
        summarize("shadow", 10, 20, std::slice::from_ref(&p)).completed,
        0
    );
    assert_eq!(summarize("shadow", 20, 30, &[p]).losses, 1);
}
#[test]
fn zero_fill_is_not_a_completed_flat_trade() {
    let mut p = pair(0, Some(15 * UNIT), 0);
    p.exit_class = "no_fill".into();
    p.cash_cost = [0; 2];
    p.entitlement = [0; 2];
    let s = summarize("shadow", 10, 20, &[p]);
    assert_eq!(s.no_fill, 1);
    assert_eq!(s.completed, 0);
    assert_eq!(s.ties, 0);
}
#[test]
fn realized_drawdown() {
    let s = summarize(
        "shadow",
        0,
        100,
        &[
            pair(0, Some(10 * UNIT), 100),
            pair(1, Some(20 * UNIT), -200),
            pair(2, Some(30 * UNIT), 50),
        ],
    );
    assert_eq!(s.drawdown, 200);
}
#[test]
fn notify_reads_only_public_projection() {
    let d = tempfile::tempdir().unwrap();
    std::fs::write(
        d.path().join("intent.wal"),
        "THIS_PRIVATE_JOURNAL_MUST_NOT_BE_READ",
    )
    .unwrap();
    let n = report_notice(d.path(), "shadow", 0, 7200, 0).unwrap();
    assert!(!n.content.contains("PRIVATE_JOURNAL"));
    assert!(n.content.contains("余额暂时未知"));
}
#[test]
fn retry_backoff_and_permanent_failure() {
    let d = tempfile::tempdir().unwrap();
    let o = Outbox::open(&d.path().join("o.db"), 5).unwrap();
    o.enqueue(&Notice {
        id: "1".into(),
        title: "x".into(),
        content: "x".into(),
        priority: 3,
    })
    .unwrap();
    o.failure("1", 0, 100, false, 0).unwrap();
    assert!(o.next(100).unwrap().is_none());
    assert!(o.next(101).unwrap().is_some());
    o.failure("1", 1, 101, true, 0).unwrap();
    assert!(o.next(99999).unwrap().is_none());
}

fn watch_health(now: u64, pid: u64, paused: bool, dropped: u64, backlog: u64) -> serde_json::Value {
    serde_json::json!({"utc_ns":now*UNIT,"pid":pid,"detail":{"paused":paused,"ipc_dropped":dropped,"backlog":backlog,"unresolved_orders":0}})
}
#[test]
fn watchdog_old_drops_new_drops_and_producer_restart() {
    use hold_arb::notify::RuntimeWatch;
    let mut w = RuntimeWatch::default();
    let check = |w: &mut RuntimeWatch, t, pid, n| {
        w.observe("poly", Some(&watch_health(t, pid, false, n, 0)), t, 100)
    };
    assert!(check(&mut w, 100, 1, 8223475).is_none());
    assert!(check(&mut w, 1000, 1, 8223475).is_none());
    assert!(check(&mut w, 1001, 1, 8223476).unwrap().contains("新增"));
    assert!(check(&mut w, 1031, 1, 8223476).is_none());
    assert!(check(&mut w, 1032, 2, 8223477).is_none()); // new process baseline
    assert!(check(&mut w, 1033, 2, 0).is_none()); // counter reset
    assert!(check(&mut w, 1034, 2, 1).is_some());
}
#[test]
fn watchdog_transient_pause_persistent_pause_and_expected_wait() {
    use hold_arb::notify::RuntimeWatch;
    let mut w = RuntimeWatch::default();
    for t in 100..160 {
        assert!(
            w.observe("arbd", Some(&watch_health(t, 1, true, 0, 0)), t, 100)
                .is_none()
        );
    }
    assert!(
        w.observe("arbd", Some(&watch_health(160, 1, true, 0, 0)), 160, 100)
            .unwrap()
            .contains("连续60秒")
    );
    assert!(
        w.observe("arbd", Some(&watch_health(161, 1, false, 0, 0)), 161, 100)
            .is_none()
    );
    assert!(
        w.observe("arbd", Some(&watch_health(162, 1, true, 0, 0)), 162, 100)
            .is_none()
    );
    let mut h = watch_health(300, 1, true, 0, 0);
    h["detail"]["expected_entry_wait"] = true.into();
    assert!(w.observe("arbd", Some(&h), 300, 100).is_none());
    // A stale heartbeat still faults even during expected waiting.
    assert!(
        w.observe("arbd", Some(&h), 320, 100)
            .unwrap()
            .contains("心跳")
    );
    assert!(
        w.observe("arbd", Some(&watch_health(321, 1, true, 0, 0)), 321, 100)
            .is_none()
    );
}
#[test]
fn watchdog_sustained_backlog_and_restart_does_not_inherit_pause() {
    use hold_arb::notify::RuntimeWatch;
    let mut w = RuntimeWatch::default();
    for t in 100..130 {
        assert!(
            w.observe("poly", Some(&watch_health(t, 1, false, 0, 2048)), t, 100)
                .is_none()
        );
    }
    assert!(
        w.observe(
            "poly",
            Some(&watch_health(130, 1, false, 0, 2048)),
            130,
            100
        )
        .unwrap()
        .contains("积压")
    );
    assert!(
        w.observe("poly", Some(&watch_health(131, 1, false, 0, 1)), 131, 100)
            .is_none()
    );
    assert!(
        w.observe("arbd", Some(&watch_health(100, 1, true, 0, 0)), 100, 100)
            .is_none()
    );
    assert!(
        w.observe("arbd", Some(&watch_health(160, 2, true, 0, 0)), 160, 100)
            .is_none()
    );
}
