use hold_arb::{
    notify::{Alerts, feed_recovery_ready, feed_stalled},
    types::UNIT,
};
use serde_json::json;

#[test]
fn runtime_alerts_ignore_empty_stale_or_missing_books_but_keep_service_failures() {
    use hold_arb::notify::runtime_fault;
    let mut h =
        json!({"utc_ns":1000*UNIT,"detail":{"feed":{"windows":{}},"paused":false,"ipc_dropped":0}});
    assert_eq!(runtime_fault(Some(&h), 1000, 100), None);
    h["detail"]["feed"] = json!({"windows":{"900":{"valid":[false,false],"last_recv_ns":[0,0]}}});
    assert_eq!(runtime_fault(Some(&h), 1000, 100), None);
    assert!(runtime_fault(Some(&h), 1016, 100).is_some());
    h["detail"]["paused"] = json!(true);
    // Pause duration and new drop deltas are evaluated by RuntimeWatch.
    assert!(runtime_fault(Some(&h), 1000, 100).is_none());
    h["detail"]["paused"] = json!(false);
    h["detail"]["ipc_dropped"] = json!(1);
    // Pause duration and new drop deltas are evaluated by RuntimeWatch.
    assert!(runtime_fault(Some(&h), 1000, 100).is_none());
    assert_eq!(runtime_fault(None, 1000, 10), None);
    assert!(runtime_fault(None, 1000, 21).is_some());
}

#[test]
fn live_heartbeat_cannot_hide_dead_or_invalid_books() {
    let mut health = json!({"feed":{"windows":{"900":{"last_recv_ns":[990*UNIT,990*UNIT],"invalid_since_ns":[0,0]}}}});
    assert!(!feed_stalled(&health, 1000, 15));
    assert!(feed_stalled(&health, 1020, 15));
    health["feed"]["windows"]["900"]["last_recv_ns"] = json!([1000 * UNIT, 1000 * UNIT]);
    health["feed"]["windows"]["900"]["invalid_since_ns"] = json!([980 * UNIT, 0]);
    assert!(feed_stalled(&health, 1000, 15));
}

#[test]
fn round_grace_is_not_recovery_and_flaps_reset_continuous_health() {
    let mut health = json!({"feed":{"windows":{}}});
    assert!(!feed_stalled(&health, 1200, 15));
    assert!(!feed_recovery_ready(&health, 1200));
    health["feed"]["windows"]["1200"] =
        json!({"last_recv_ns":[1200*UNIT,1200*UNIT],"valid":[true,true]});
    assert!(feed_recovery_ready(&health, 1200));
    assert!(!feed_recovery_ready(&health, 1216));
    let mut a = Alerts::default();
    assert!(a.observe("feed", 2, 1100, 900));
    assert!(!a.recover("feed", 1200));
    a.uncertain("feed");
    assert!(!a.recover("feed", 1230));
    assert!(!a.observe("feed", 2, 1231, 900));
    assert!(!a.recover("feed", 1232));
    let encoded = serde_json::to_string(&a).unwrap();
    let mut restored: Alerts = serde_json::from_str(&encoded).unwrap();
    assert!(!restored.recover("feed", 1261));
    assert!(restored.recover("feed", 1262));
    assert!(!restored.observe("feed", 2, 1300, 900));
    assert!(restored.observe("feed", 3, 1301, 900));
    assert!(!restored.recover("feed", 1302));
    restored.reset_recovery_clock();
    assert!(!restored.recover("feed", 1400));
    assert!(restored.recover("feed", 1430));
}

#[test]
fn legacy_alert_state_preserves_cooldown_after_recovery() {
    let mut a: Alerts = serde_json::from_value(json!({"active":{"feed":[100,100,2,1]}})).unwrap();
    assert!(!a.recover("feed", 101));
    assert!(a.recover("feed", 131));
    assert!(!a.observe("feed", 2, 132, 900));
    assert!(!a.recover("feed", 133));
    assert!(!a.recover("feed", 163));
}

#[test]
fn prewarm_does_not_hide_missing_active_window_and_transition_has_grace() {
    let health = json!({"feed":{"windows":{"1200":{"last_recv_ns":[1000*UNIT,1000*UNIT]}}}});
    assert!(feed_stalled(&health, 1000, 15));
    assert!(!feed_stalled(&health, 1205, 15));
    assert!(!feed_stalled(&json!({"checked":1}), 1000, 15));
}
