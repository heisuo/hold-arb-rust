use anyhow::Result;
use hold_arb::{telemetry, venues};
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let p = venues::public_preflight().await?;
    if let Some(path) = std::env::args().nth(1) {
        telemetry::atomic_json(std::path::Path::new(&path), &p)?;
    }
    println!("{}", serde_json::to_string_pretty(&p)?);
    if !p.allowed {
        std::process::exit(2);
    }
    Ok(())
}
