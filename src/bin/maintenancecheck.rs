//! Read-only long-running acceptance probe. No Broker, Dispatch or order methods.
use anyhow::{Result, ensure};
use hold_arb::{
    config::Config,
    live,
    session::{self, Session},
    telemetry,
    types::*,
    venues::{self, Secrets},
};
use std::{path::Path, sync::Arc, time::Duration};
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let c = Config::load(Path::new(args.get(1).ok_or_else(|| {
        anyhow::anyhow!("usage: maintenancecheck CONFIG [seconds]")
    })?))?;
    let seconds = args
        .get(2)
        .map(|s| s.parse::<u64>())
        .transpose()?
        .unwrap_or(1);
    ensure!(seconds <= 1800, "probe limited to 30 minutes");
    hold_arb::read_budget::init(&c.ipc_dir)?;
    let mut sessions = Vec::new();
    for (v, p) in [Venue::Predict, Venue::Poly]
        .into_iter()
        .zip(live::account_paths(&c))
    {
        let s = Arc::new(venues::authenticate(Secrets::load(&p, v)?, v).await?);
        let address = if v == Venue::Predict {
            &c.accounts.predict_address
        } else {
            &c.accounts.poly_address
        };
        ensure!(
            address.parse::<alloy::primitives::Address>()? == s.account,
            "public balance address mismatch"
        );
        sessions.push(Arc::new(Session::new(v, s)?));
    }
    let sessions: [Arc<Session>; 2] = sessions
        .try_into()
        .map_err(|_| anyhow::anyhow!("sessions"))?;
    let mut windows = std::collections::BTreeSet::new();
    let mut successes = 0u64;
    let mut auth_refreshes = 0u64;
    let mut failures = 0u64;
    let mut last_error = String::new();
    let mut evidence = Vec::new();
    let start = mono_ns();
    loop {
        if successes == 3 && auth_refreshes == 0 {
            for s in &sessions {
                let refreshed =
                    Arc::new(venues::authenticate((*s.current().secrets).clone(), s.venue).await?);
                s.rotate_authenticated(refreshed)?;
                auth_refreshes += 1;
            }
        }
        let w = utc_ns() / UNIT / 300 * 300;
        let mut request = vec![w];
        if live::load_markets(&c.data_dir, w + 300).is_ok() {
            request.push(w + 300);
        }
        let result = tokio::time::timeout(
            Duration::from_secs(40),
            session::refresh(&c, &sessions, &request),
        )
        .await;
        match result {
            Ok(Ok(markets)) => {
                successes += 1;
                last_error.clear();
                evidence.clear();
                for m in markets {
                    windows.insert(m[0].window);
                    evidence.push(serde_json::json!({"window":m[0].window,"markets":m.iter().map(|m|serde_json::json!({"venue":m.venue,"market_id":m.market_id,"tick":m.tick,"min_size":m.min_size,"fee_rate":m.fee_rate,"verified":m.trading_verified,"evidence":m.raw["local_rule_evidence"]})).collect::<Vec<_>>()}));
                }
            }
            Ok(Err(e)) => {
                failures += 1;
                last_error = format!("{e:#}");
            }
            Err(_) => {
                failures += 1;
                last_error = "maintenance timed out".into();
            }
        }
        let report = serde_json::json!({"read_only":true,"orders_submitted":0,"utc_ns":utc_ns(),"elapsed_seconds":(mono_ns()-start)/UNIT,"successes":successes,"auth_refreshes":auth_refreshes,"failures":failures,"last_error":last_error,"windows":windows,"markets":evidence,"current_ready":sessions.iter().all(|s|s.ready(w,mono_ns(),utc_ns()))});
        telemetry::atomic_json(&c.namespace().join("maintenancecheck.json"), &report)?;
        println!("{}", serde_json::to_string(&report)?);
        if mono_ns() - start >= seconds * UNIT {
            break;
        }
        tokio::time::sleep(Duration::from_secs(15)).await;
    }
    ensure!(
        successes > 0 && last_error.is_empty(),
        "read-only maintenance validation incomplete"
    );
    Ok(())
}
