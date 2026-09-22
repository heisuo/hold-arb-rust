use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};

pub const UNIT: u64 = 1_000_000_000;
pub const FIVE: u64 = 5 * UNIT;
pub const SCHEMA: u64 = 2;

/// Exact nonnegative fixed point with nine decimal places. No binary float comparisons.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Fixed(pub u64);
impl FromStr for Fixed {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self> {
        ensure!(
            !s.is_empty() && !s.starts_with(['-', '+']),
            "invalid decimal"
        );
        let (whole, frac) = s.split_once('.').unwrap_or((s, ""));
        ensure!(
            whole.bytes().all(|b| b.is_ascii_digit()) && !whole.is_empty(),
            "invalid integer"
        );
        ensure!(frac.bytes().all(|b| b.is_ascii_digit()), "invalid fraction");
        let f = frac.trim_end_matches('0');
        ensure!(f.len() <= 9, "unsupported precision");
        let w = whole
            .parse::<u64>()?
            .checked_mul(UNIT)
            .ok_or_else(|| anyhow::anyhow!("decimal overflow"))?;
        let n = if f.is_empty() {
            0
        } else {
            f.parse::<u64>()? * 10_u64.pow(9 - f.len() as u32)
        };
        Ok(Self(
            w.checked_add(n)
                .ok_or_else(|| anyhow::anyhow!("decimal overflow"))?,
        ))
    }
}
impl fmt::Display for Fixed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = format!("{}.{:09}", self.0 / UNIT, self.0 % UNIT);
        write!(f, "{}", s.trim_end_matches('0').trim_end_matches('.'))
    }
}
impl Serialize for Fixed {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(&self.to_string())
    }
}
impl<'de> Deserialize<'de> for Fixed {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let v = serde_json::Value::deserialize(d)?;
        let s = v
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| v.to_string());
        s.parse().map_err(serde::de::Error::custom)
    }
}
pub fn mul(a: u64, b: u64) -> u64 {
    ((a as u128 * b as u128) / UNIT as u128)
        .try_into()
        .expect("bounded monetary inputs")
}
pub fn mul_ceil(a: u64, b: u64) -> u64 {
    (a as u128 * b as u128)
        .div_ceil(UNIT as u128)
        .try_into()
        .expect("bounded monetary inputs")
}
pub fn decimal(v: &serde_json::Value) -> Result<u64> {
    Ok(v.as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| v.to_string())
        .parse::<Fixed>()?
        .0)
}
/// Venue quantity payloads can contain decimal tails such as 609.6659999999999.
/// Conservatively floor only quantities to one nanoshare; prices remain strict/exact.
pub fn quantity(v: &serde_json::Value) -> Result<u64> {
    use polymarket_client_sdk_v2::types::Decimal;
    let s = v
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| v.to_string());
    let d = Decimal::from_str(&s).or_else(|_| Decimal::from_scientific(&s))?;
    ensure!(!d.is_sign_negative(), "negative quantity");
    let m = d.mantissa() as u128;
    let n = if d.scale() > 9 {
        m / 10u128.pow(d.scale() - 9)
    } else {
        m.checked_mul(10u128.pow(9 - d.scale()))
            .ok_or_else(|| anyhow::anyhow!("quantity overflow"))?
    };
    Ok(n.try_into()?)
}
pub fn utc_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}
pub fn mono_ns() -> u64 {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // CLOCK_MONOTONIC is common to every process on the same host.
    unsafe {
        libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut t);
    }
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Venue {
    Predict,
    Poly,
}
impl Venue {
    pub fn index(self) -> usize {
        match self {
            Self::Predict => 0,
            Self::Poly => 1,
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Predict => "predict",
            Self::Poly => "poly",
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    PredictYes,
    PredictNo,
}
impl Direction {
    pub fn outcomes(self) -> [usize; 2] {
        match self {
            Self::PredictYes => [0, 1],
            Self::PredictNo => [1, 0],
        }
    }
    pub fn index(self) -> usize {
        match self {
            Self::PredictYes => 0,
            Self::PredictNo => 1,
        }
    }
}
#[derive(Clone, Copy, Debug, Default, bytemuck::Pod, bytemuck::Zeroable)]
#[repr(C)]
pub struct Bbo {
    pub bid: u64,
    pub bid_size: u64,
    pub ask: u64,
    pub ask_size: u64,
    pub source_ms: u64,
    pub recv_ns: u64,
    pub mono_ns: u64,
    /// 0 = unsynchronized/empty; 1 = both sides; 2 = bids only; 3 = asks only.
    pub valid: u64,
}
impl Bbo {
    fn fresh(&self, now: u64, utc: u64, age: u64) -> bool {
        self.mono_ns <= now
            && now - self.mono_ns <= age
            && self.source_ms <= utc / 1_000_000 + 2_000
            && utc / 1_000_000 <= self.source_ms + age / 1_000_000 + 2_000
    }
    pub fn usable_buy(&self, now: u64, utc: u64, age: u64) -> bool {
        matches!(self.valid, 1 | 3)
            && self.ask > 0
            && self.ask < UNIT
            && self.ask_size > 0
            && (self.valid == 3 || self.bid <= self.ask)
            && self.fresh(now, utc, age)
    }
    pub fn usable_sell(&self, now: u64, utc: u64, age: u64) -> bool {
        matches!(self.valid, 1 | 2)
            && self.bid > 0
            && self.bid < UNIT
            && self.bid_size > 0
            && (self.valid == 2 || self.bid <= self.ask)
            && self.fresh(now, utc, age)
    }
    pub fn usable(&self, now: u64, utc: u64, age: u64) -> bool {
        self.valid == 1
            && self.bid <= self.ask
            && self.ask <= UNIT
            && self.ask > 0
            && self.bid > 0
            && self.mono_ns <= now
            && now - self.mono_ns <= age
            && self.source_ms <= utc / 1_000_000 + 2_000
            && utc / 1_000_000 <= self.source_ms + age / 1_000_000 + 2_000
    }
}
#[derive(Clone, Copy, Debug, Default, bytemuck::Pod, bytemuck::Zeroable)]
#[repr(C)]
pub struct Frame {
    pub schema: u64,
    pub boot: u64,
    pub epoch: u64,
    pub seq: u64,
    pub venue: u64,
    pub window: u64,
    pub end: u64,
    pub published_ns: u64,
    pub books: [Bbo; 2],
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Market {
    pub venue: Venue,
    pub slug: String,
    pub market_id: String,
    pub window: u64,
    pub end: u64,
    pub tokens: [String; 2],
    pub raw: serde_json::Value,
    pub tick: Fixed,
    pub min_size: Fixed,
    pub min_cash: Fixed,
    pub size_step: Fixed,
    pub fee_rate: Fixed,
    pub neg_risk: bool,
    pub yield_bearing: bool,
    #[serde(default)]
    pub trading_verified: bool,
}
impl Market {
    pub fn validate(&self) -> Result<()> {
        ensure!(self.end == self.window + 300, "not 5m");
        ensure!(
            self.tokens[0] != self.tokens[1] && self.tokens.iter().all(|s| !s.is_empty()),
            "bad token mapping"
        );
        ensure!(
            self.tick.0 > 0 && self.tick.0 <= UNIT && self.fee_rate.0 <= UNIT,
            "bad market limits"
        );
        ensure!(
            self.size_step.0 > 0 && self.min_size.0 > 0,
            "zero quantity limits"
        );
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ExitPolicy {
    Settlement,
    TakeProfit { bid_sum: Fixed },
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct PairKey {
    pub window: u64,
    pub direction: Direction,
    pub tier: u8,
}
impl fmt::Display for PairKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}-{}-{}",
            self.window,
            self.direction.index(),
            self.tier
        )
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntentKind {
    Entry,
    EntryRetry,
    TakeProfit,
    Emergency,
}
impl IntentKind {
    pub fn is_buy(self) -> bool {
        matches!(self, Self::Entry | Self::EntryRetry)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Leg {
    pub venue: Venue,
    pub outcome: usize,
    pub quantity: u64,
    pub price: u64,
    pub cash_reserved: u64,
    /// BUY principal fixed at signal time. Quantity is a sizing reference only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_cash: Option<u64>,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Intent {
    pub key: PairKey,
    pub kind: IntentKind,
    pub attempt: u32,
    pub legs: [Option<Leg>; 2],
    pub policy: ExitPolicy,
    /// Persist the entry pricing rule so recovery preserves historical behavior.
    #[serde(default)]
    pub fill_based_tp: bool,
    /// Preserve the original entry's missing-side policy across restarts.
    #[serde(default)]
    pub retry_missing_entry: bool,
    pub config_version: u64,
    pub signal_ns: u64,
    pub signal_utc_ns: u64,
}
impl Intent {
    pub fn id(&self) -> String {
        format!("{}-{:?}-{}", self.key, self.kind, self.attempt)
    }
}
pub fn validate_price(p: u64) -> Result<()> {
    if p == 0 || p >= UNIT {
        bail!("price outside tradable range")
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_decimal() {
        assert_eq!("0.95".parse::<Fixed>().unwrap().0, 950_000_000);
        assert!("-1".parse::<Fixed>().is_err());
        assert!("0.1234567891".parse::<Fixed>().is_err());
        assert_eq!(
            "0.123000000000".parse::<Fixed>().unwrap().to_string(),
            "0.123"
        );
    }
    #[test]
    fn checked_decimal() {
        assert!("18446744073709551615".parse::<Fixed>().is_err());
        assert_eq!(mul_ceil(1, 1), 1);
    }
}
