//! Pure local checks: never query a venue on the signing/sending path.
use crate::types::*;
use anyhow::{Result, ensure};
pub const MAX_SIGNAL_AGE_NS: u64 = 500_000_000;
pub fn validate_signal(m: &Market, i: Intent, now: u64, utc: u64) -> Result<()> {
    ensure!(
        m.window == i.key.window && m.window * UNIT <= utc && utc < m.end * UNIT,
        "market outside execution window"
    );
    ensure!(
        i.signal_ns <= now && now - i.signal_ns < MAX_SIGNAL_AGE_NS,
        "signal deadline exceeded"
    );
    ensure!(
        i.signal_utc_ns <= utc && utc - i.signal_utc_ns < MAX_SIGNAL_AGE_NS,
        "wall clock signal deadline exceeded"
    );
    Ok(())
}
pub fn expired(o: &crate::venues::SignedLeg, now: u64, utc: u64) -> bool {
    (o.deadline_ns != 0 && now >= o.deadline_ns)
        || (o.deadline_utc_ns != 0 && utc >= o.deadline_utc_ns)
}
pub fn rejected(o: &crate::venues::SignedLeg) -> crate::venues::Observation {
    crate::venues::Observation {
        venue: o.venue,
        hash: o.hash.clone(),
        status: crate::reconcile::Status::Rejected,
        send_ns: 0,
        response_ns: mono_ns(),
        http: None,
        response: serde_json::json!({"local_rejection":"expired_before_http","http_attempted":false}),
    }
}
