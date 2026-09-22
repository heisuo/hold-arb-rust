//! Cold-path pricing from confirmed fills; shared by recovery and monitoring.
use crate::types::*;
use alloy::primitives::U512;
use anyhow::{Result, ensure};

/// Per-venue principal / gross bought shares, excluding fees. Compare the
/// rational sum before rounding; round an adjusted target upward to 1e-9.
pub fn take_profit_policy(
    intent: &Intent,
    principal: [u128; 2],
    gross: [u128; 2],
) -> Result<ExitPolicy> {
    if !intent.fill_based_tp
        || !matches!(intent.policy, ExitPolicy::TakeProfit { .. })
        || gross.contains(&0)
    {
        return Ok(intent.policy);
    }
    ensure!(
        principal.iter().zip(gross).all(|(&p, g)| p <= g),
        "invalid entry price"
    );
    // u128 amounts need at most 287 bits for these products, including UNIT.
    let [p0, p1] = principal.map(U512::from);
    let [g0, g1] = gross.map(U512::from);
    let numerator = (p0 * g1 + p1 * g0) * U512::from(UNIT);
    let denominator = g0 * g1;
    if numerator < denominator * U512::from(870_000_000u64) {
        return Ok(intent.policy);
    }
    let rounded = (numerator + denominator - U512::from(1)) / denominator;
    Ok(ExitPolicy::TakeProfit {
        bid_sum: Fixed(rounded.to::<u64>() + 100_000_000),
    })
}
