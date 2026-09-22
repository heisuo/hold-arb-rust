//! Explicit read-only authentication check. No submit, approval, transfer or order methods.
use anyhow::Result;
use hold_arb::{
    config::Config,
    telemetry,
    types::Venue,
    venues::{Secrets, authenticate},
};
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let path = args
        .get(1)
        .ok_or_else(|| anyhow::anyhow!("usage: authcheck CONFIG"))?;
    let c = Config::load(std::path::Path::new(path))?;
    let mut results = Vec::new();
    for v in [Venue::Predict, Venue::Poly] {
        let p = if v == Venue::Predict {
            &c.predict_credentials
        } else {
            &c.poly_credentials
        };
        let s = Secrets::load(p, v)?;
        let signer = format!("{:#x}", s.signer.address());
        let account = format!("{:#x}", s.account);
        let result = authenticate(s, v).await;
        results.push(serde_json::json!({"venue":v,"signer":signer,"account":account,"authenticated":result.is_ok(),"error":if result.is_ok(){None}else{Some("authentication check failed; no credentials logged")},"orders_submitted":0}));
    }
    telemetry::atomic_json(&c.namespace().join("authcheck.json"), &results)?;
    println!("{}", serde_json::to_string_pretty(&results)?);
    Ok(())
}
