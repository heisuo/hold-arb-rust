//! Exact 18-decimal economic amounts, independent of nanounit strategy budgets.
use anyhow::{Result, ensure};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
pub const NANO: u128 = 1_000_000_000;
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Atoms(pub u128);
impl Serialize for Atoms {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.0.to_string())
    }
}
impl<'de> Deserialize<'de> for Atoms {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d)?
            .parse()
            .map(Self)
            .map_err(serde::de::Error::custom)
    }
}
impl Atoms {
    pub fn floor(self) -> Result<u64> {
        Ok((self.0 / NANO).try_into()?)
    }
    pub fn ceil(self) -> Result<u64> {
        Ok(self.0.div_ceil(NANO).try_into()?)
    }
    pub fn from_nano(n: u64) -> Self {
        Self(n as u128 * NANO)
    }
    pub fn parse_wei(s: &str) -> Result<Self> {
        ensure!(
            !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()),
            "invalid unsigned amount"
        );
        Ok(Self(s.parse()?))
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExactFill {
    pub gross: Atoms,
    pub fee_shares: Atoms,
    pub cash_debit: Atoms,
    pub cash_credit: Atoms,
    pub fee_cash: Atoms,
}
impl ExactFill {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.fee_shares.0 <= self.gross.0,
            "share fee exceeds quantity"
        );
        for a in [
            self.gross,
            self.fee_shares,
            self.cash_debit,
            self.cash_credit,
            self.fee_cash,
        ] {
            a.ceil()?;
        }
        Ok(())
    }
    pub fn net(&self) -> Atoms {
        Atoms(self.gross.0 - self.fee_shares.0)
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ExactPair {
    pub owned: [Atoms; 2],
    pub cash_cost: [Atoms; 2],
    pub sale_net: [Atoms; 2],
    pub entitlement: [Atoms; 2],
    pub fee_cash: [Atoms; 2],
    pub fee_shares: [Atoms; 2],
}
impl ExactPair {
    pub fn pnl(&self) -> [i128; 2] {
        std::array::from_fn(|i| {
            self.sale_net[i].0 as i128 + self.entitlement[i].0 as i128 - self.cash_cost[i].0 as i128
        })
    }
}
