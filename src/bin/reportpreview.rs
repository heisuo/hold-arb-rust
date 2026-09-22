//! Read-only public report preview. No outbox mutation and no notification send.
use anyhow::Result;
use hold_arb::{config::Config, notify, types::*};
fn main() -> Result<()> {
    let path = std::env::args()
        .nth(1)
        .ok_or_else(|| anyhow::anyhow!("config path required"))?;
    let c = Config::load(std::path::Path::new(&path))?;
    let now = utc_ns() / UNIT;
    let n = notify::preview(&c.namespace(), &c.mode, now.saturating_sub(7200), now)?;
    println!("{}\n\n{}", n.title, n.content);
    Ok(())
}
