//! Venue facts are distinct from HTTP acknowledgement. Unknown never means zero fill.
use crate::types::*;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Status {
    Prepared,
    Durable,
    Sending,
    Accepted,
    Unknown,
    Matched,
    Filled,
    Rejected,
    Cancelled,
    Expired,
}
impl Status {
    pub fn terminal(self) -> bool {
        matches!(
            self,
            Self::Filled | Self::Rejected | Self::Cancelled | Self::Expired
        )
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Fill {
    #[serde(default)]
    pub anchor: Option<Box<crate::chain_watch::Anchor>>,
    #[serde(default)]
    pub exact: Option<crate::exact::ExactFill>,
    pub order_hash: String,
    pub trade_id: String,
    pub log_index: u32,
    pub gross: u64,
    pub fee_shares: u64,
    pub cash_debit: u64,
    pub cash_credit: u64,
    pub fee_cash: u64,
    pub confirmed: bool,
    pub observed_ns: u64,
}
impl Fill {
    pub fn exact_amounts(&self) -> crate::exact::ExactFill {
        use crate::exact::{Atoms, ExactFill};
        self.exact.clone().unwrap_or_else(|| ExactFill {
            gross: Atoms::from_nano(self.gross),
            fee_shares: Atoms::from_nano(self.fee_shares),
            cash_debit: Atoms::from_nano(self.cash_debit),
            cash_credit: Atoms::from_nano(self.cash_credit),
            fee_cash: Atoms::from_nano(self.fee_cash),
        })
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LegState {
    pub hash: String,
    pub requested: u64,
    #[serde(default)]
    pub cash_budget: Option<u64>,
    pub status: Status,
    pub reported_filled: Option<u64>,
    pub fills: Vec<Fill>,
    pub seen: HashSet<(String, u32)>,
}
impl LegState {
    pub fn new(hash: String, requested: u64) -> Self {
        Self {
            hash,
            requested,
            cash_budget: None,
            status: Status::Prepared,
            reported_filled: None,
            fills: Vec::new(),
            seen: HashSet::new(),
        }
    }
    pub fn observe_status(&mut self, s: Status) -> Result<()> {
        if self.status.terminal() && !s.terminal() {
            return Ok(());
        }
        ensure!(
            !self.status.terminal() || self.status == s,
            "contradictory terminal order status"
        );
        self.status = s;
        Ok(())
    }
    /// Merge observations transactionally in the coordinator's candidate copy.
    pub fn observe(&mut self, s: Status, mut filled: Option<u64>) -> Result<()> {
        // Historical Predict wallet-success messages rounded a sub-nanoshare
        // amount up (e.g. 5 - 1 wei became 5). Canonical receipts retain the
        // precise quantity. Normalize only that single representation interval;
        // an actual quantity change or an unconfirmed fill remains a conflict.
        if s == Status::Filled
            && self.cash_budget.is_some()
            && !self.fills.is_empty()
            && self.fills.iter().all(|f| {
                f.confirmed
                    && f.exact.is_some()
                    && f.anchor.as_ref().is_some_and(|a| a.venue == Venue::Predict)
            })
        {
            let raw = self.raw_gross();
            let floor = self.gross();
            if !raw.is_multiple_of(crate::exact::NANO)
                && filled.is_some_and(|n| n == floor || n == floor + 1)
                && self.reported_filled.is_none_or(|n| n <= floor + 1)
            {
                filled = Some(floor);
                if self.reported_filled == Some(floor + 1) {
                    self.reported_filled = Some(floor);
                }
            }
        }
        ensure!(
            s != Status::Rejected || filled.is_none_or(|n| n == 0),
            "rejected order reports positive fill"
        );
        if self.status.terminal() && !s.terminal() {
            ensure!(
                filled.is_none_or(|n| self.reported_filled.is_none_or(|old| n <= old)),
                "late nonterminal status exceeds terminal fill"
            );
            return Ok(()); // stale Accepted/Matched cannot move cumulative totals backwards
        }
        let zero_alias = matches!(
            (self.status, s),
            (Status::Rejected, Status::Cancelled) | (Status::Cancelled, Status::Rejected)
        );
        if zero_alias {
            ensure!(
                filled == Some(0) && self.reported_filled == Some(0) && self.raw_gross() == 0,
                "zero-fill terminal alias lacks matching evidence"
            );
            self.status = Status::Cancelled;
            return Ok(());
        }
        if let Some(total) = filled {
            self.terminal_amount(total)?;
        }
        self.observe_status(s)
    }
    pub fn terminal_amount(&mut self, total: u64) -> Result<()> {
        ensure!(
            self.cash_budget.is_some() || total <= self.requested,
            "reported overfill"
        );
        ensure!(
            total >= self.gross(),
            "terminal amount below observed fills"
        );
        if let Some(old) = self.reported_filled {
            ensure!(total >= old, "filled amount went backwards");
            ensure!(
                !self.status.terminal() || total == old,
                "terminal quantity changed"
            );
        }
        self.reported_filled = Some(total);
        Ok(())
    }
    pub fn fill(&mut self, f: Fill) -> Result<bool> {
        let exact = f.exact_amounts();
        exact.validate()?;
        ensure!(
            f.gross == exact.gross.floor()?
                && f.gross.saturating_sub(f.fee_shares) == exact.net().floor()?
                && f.cash_debit == exact.cash_debit.ceil()?
                && f.cash_credit == exact.cash_credit.floor()?
                && f.fee_cash == exact.fee_cash.ceil()?,
            "strategy quantities disagree with exact fill"
        );
        ensure!(
            f.order_hash == self.hash,
            "fill belongs to a different order"
        );
        ensure!(f.fee_shares <= f.gross, "invalid share fee");
        let id = (f.trade_id.clone(), f.log_index);
        if self.seen.contains(&id) {
            let old = self
                .fills
                .iter_mut()
                .find(|x| x.trade_id == f.trade_id && x.log_index == f.log_index)
                .expect("fill index");
            ensure!(
                old.gross == f.gross
                    && (old.anchor.is_none() || f.anchor.is_none() || old.anchor == f.anchor)
                    && old.exact_amounts() == exact
                    && old.fee_shares == f.fee_shares
                    && old.cash_debit == f.cash_debit
                    && old.cash_credit == f.cash_credit
                    && old.fee_cash == f.fee_cash,
                "contradictory duplicate fill"
            );
            if f.confirmed && !old.confirmed {
                old.confirmed = true;
                return Ok(true);
            }
            return Ok(false);
        }
        if let Some(budget) = self.cash_budget {
            ensure!(
                exact.cash_credit.0 == 0 && exact.cash_debit.0 >= exact.fee_cash.0,
                "cash buy has invalid cash direction"
            );
            let principal: u128 = self
                .fills
                .iter()
                .map(|f| {
                    let x = f.exact_amounts();
                    x.cash_debit.0 - x.fee_cash.0
                })
                .sum();
            ensure!(
                principal + exact.cash_debit.0 - exact.fee_cash.0
                    <= budget as u128 * crate::exact::NANO,
                "buy exceeds signed cash budget"
            );
        } else {
            ensure!(
                self.raw_gross() + exact.gross.0 <= self.requested as u128 * crate::exact::NANO,
                "overfill or duplicate allocation"
            );
        }
        if self.status.terminal() {
            let limit = match self.status {
                Status::Rejected => Some(0),
                Status::Filled => {
                    if self.cash_budget.is_some() {
                        self.reported_filled
                    } else {
                        Some(self.requested)
                    }
                }
                _ => self.reported_filled,
            };
            ensure!(
                limit.is_none_or(|n| self.gross() + f.gross <= n),
                "fill contradicts terminal quantity"
            );
        }
        self.seen.insert(id);
        self.fills.push(f);
        Ok(true)
    }
    pub fn gross(&self) -> u64 {
        (self.raw_gross() / crate::exact::NANO) as u64
    }
    pub fn raw_gross(&self) -> u128 {
        self.fills.iter().map(|f| f.exact_amounts().gross.0).sum()
    }
    pub fn net(&self) -> u64 {
        (self
            .fills
            .iter()
            .filter(|f| f.confirmed)
            .map(|f| f.exact_amounts().net().0)
            .sum::<u128>()
            / crate::exact::NANO) as u64
    }
    pub fn verified_terminal(&self) -> bool {
        self.status.terminal()
            && self.fills.iter().all(|f| f.confirmed)
            && match self.status {
                Status::Filled => {
                    if self.cash_budget.is_some() {
                        self.gross() > 0 && self.reported_filled == Some(self.gross())
                    } else {
                        self.raw_gross() == self.requested as u128 * crate::exact::NANO
                    }
                }
                Status::Rejected => self.gross() == 0,
                Status::Cancelled | Status::Expired => self.reported_filled == Some(self.gross()),
                _ => false,
            }
    }
    pub fn successful_entry(&self) -> bool {
        self.verified_terminal()
            && if self.cash_budget.is_some() {
                self.net() > 0
            } else {
                self.gross() == self.requested
            }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PairAction {
    Wait,
    WaitEntry(usize),
    Hold,
    Empty,
    Emergency([u64; 2]),
    Closed,
    RetryExit,
}
pub fn entry_action(legs: &[LegState; 2]) -> PairAction {
    if !legs.iter().all(LegState::verified_terminal) {
        return PairAction::Wait;
    }
    let net = legs.each_ref().map(|l| l.net());
    if legs.iter().all(LegState::successful_entry) {
        PairAction::Hold
    } else if net == [0; 2] {
        PairAction::Empty
    } else {
        PairAction::Emergency(net)
    }
}
pub fn exit_action(legs: &[LegState; 2], owned: [u64; 2]) -> PairAction {
    if !legs.iter().all(LegState::verified_terminal) {
        return PairAction::Wait;
    }
    let sold = legs.each_ref().map(|l| l.gross());
    let left = [
        owned[0].saturating_sub(sold[0]),
        owned[1].saturating_sub(sold[1]),
    ];
    if left == [0; 2] {
        PairAction::Closed
    } else if sold == [0; 2] {
        PairAction::RetryExit
    } else {
        PairAction::Emergency(left)
    }
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Resolution {
    pub payouts: [u64; 2],
    pub confirmed: bool,
}
pub fn resolution(venue: Venue, v: &serde_json::Value) -> Result<Option<Resolution>> {
    match venue {
        Venue::Predict => {
            let m = if let Some(a) = v["markets"].as_array() {
                a.first().unwrap_or(v)
            } else {
                v
            };
            if m["status"] != "RESOLVED" {
                return Ok(None);
            }
            let outs = m["outcomes"]
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("missing outcomes"))?;
            let mut payout = [0; 2];
            let mut seen = [false; 2];
            for o in outs {
                let index = match o["indexSet"].as_u64() {
                    Some(1) => 0,
                    Some(2) => 1,
                    _ => continue,
                };
                seen[index] = true;
                if o["status"] == "WON" {
                    payout[index] = UNIT;
                }
            }
            ensure!(seen == [true; 2], "unknown outcome mapping");
            if payout == [UNIT; 2] {
                // Current crypto markets nest prices under variantData. Keep
                // legacy top-level responses, but never combine price sources
                // or fall back past an incomplete current-format price pair.
                let prices = if m["variantData"].is_object() {
                    &m["variantData"]
                } else {
                    m
                };
                ensure!(
                    prices["startPrice"].is_number()
                        && prices["endPrice"].is_number()
                        && prices["startPrice"] == prices["endPrice"],
                    "unverified tie"
                );
                payout = [UNIT / 2; 2];
            }
            ensure!(payout.iter().sum::<u64>() == UNIT, "invalid final payout");
            Ok(Some(Resolution {
                payouts: payout,
                confirmed: true,
            }))
        }
        Venue::Poly => {
            if v["closed"] != true || v["umaResolutionStatus"] != "resolved" {
                return Ok(None);
            }
            let names: Vec<String> = json_list(&v["outcomes"])?;
            let prices: Vec<serde_json::Value> = json_list(&v["outcomePrices"])?;
            ensure!(
                names.len() == 2 && prices.len() == 2,
                "invalid outcome count"
            );
            let mut p = [0; 2];
            let mut seen = [false; 2];
            for (n, x) in names.iter().zip(prices) {
                let i = match n.to_lowercase().as_str() {
                    "up" | "yes" => 0,
                    "down" | "no" => 1,
                    _ => anyhow::bail!("unknown outcome"),
                };
                p[i] = decimal(&x)?;
                seen[i] = true;
            }
            ensure!(
                seen == [true; 2] && p.iter().sum::<u64>() == UNIT,
                "invalid payout"
            );
            Ok(Some(Resolution {
                payouts: p,
                confirmed: true,
            }))
        }
    }
}
pub fn json_list<T: serde::de::DeserializeOwned>(v: &serde_json::Value) -> Result<T> {
    Ok(if let Some(s) = v.as_str() {
        serde_json::from_str(s)?
    } else {
        serde_json::from_value(v.clone())?
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PairAccounting {
    #[serde(default)]
    pub integrity_error: Option<String>,
    #[serde(default)]
    pub exact: Option<Box<crate::exact::ExactPair>>,
    pub key: PairKey,
    pub mode: String,
    pub entered_ns: u64,
    pub completed_ns: Option<u64>,
    pub exit_class: String,
    pub cash_cost: [u64; 2],
    pub sale_net: [u64; 2],
    pub entitlement: [u64; 2],
    pub cash_received: [u64; 2],
    pub fee_cash: [u64; 2],
    pub fee_shares: [u64; 2],
    pub fees_verified: bool,
}
impl PairAccounting {
    pub fn pnl(&self) -> Option<[i128; 2]> {
        if self.integrity_error.is_some() || self.completed_ns.is_none() || !self.fees_verified {
            return None;
        }
        if let Some(a) = &self.exact {
            return Some(a.pnl().map(|n| n.div_euclid(crate::exact::NANO as i128)));
        }
        Some(std::array::from_fn(|i| {
            self.sale_net[i] as i128 + self.entitlement[i] as i128 - self.cash_cost[i] as i128
        }))
    }
    pub fn pending_claim(&self) -> [u64; 2] {
        std::array::from_fn(|i| self.entitlement[i].saturating_sub(self.cash_received[i]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn leg(s: Status, qty: u64) -> LegState {
        let mut l = LegState::new("a".into(), FIVE);
        l.status = s;
        l.reported_filled = Some(qty);
        if qty > 0 {
            l.fill(Fill {
                anchor: None,
                exact: None,
                order_hash: "a".into(),
                trade_id: "t".into(),
                log_index: 0,
                gross: qty,
                fee_shares: 90_000_000,
                cash_debit: 2_100_000_000,
                cash_credit: 0,
                fee_cash: 0,
                confirmed: true,
                observed_ns: 1,
            })
            .unwrap();
        }
        l
    }
    #[test]
    fn unknown_never_unwinds() {
        assert_eq!(
            entry_action(&[leg(Status::Filled, FIVE), leg(Status::Unknown, 0)]),
            PairAction::Wait
        );
    }
    #[test]
    fn fee_shares_are_not_partial_fill() {
        assert_eq!(
            entry_action(&[leg(Status::Filled, FIVE), leg(Status::Filled, FIVE)]),
            PairAction::Hold
        );
    }
    #[test]
    fn single_side_sells_only_owned_net() {
        assert_eq!(
            entry_action(&[leg(Status::Filled, FIVE), leg(Status::Cancelled, 0)]),
            PairAction::Emergency([4_910_000_000, 0])
        );
    }
    #[test]
    fn dedup_and_attribution() {
        let mut l = leg(Status::Filled, FIVE);
        let f = l.fills[0].clone();
        assert!(!l.fill(f.clone()).unwrap());
        let mut other = f;
        other.order_hash = "b".into();
        assert!(l.fill(other).is_err());
    }
    #[test]
    fn both_loss_is_real_loss() {
        let a = PairAccounting {
            integrity_error: None,
            exact: None,
            key: PairKey {
                window: 0,
                direction: Direction::PredictYes,
                tier: 0,
            },
            mode: "shadow".into(),
            entered_ns: 0,
            completed_ns: Some(1),
            exit_class: "settlement".into(),
            cash_cost: [UNIT, UNIT],
            sale_net: [0; 2],
            entitlement: [0; 2],
            cash_received: [0; 2],
            fee_cash: [0; 2],
            fee_shares: [0; 2],
            fees_verified: true,
        };
        assert_eq!(a.pnl(), Some([-1_000_000_000, -1_000_000_000]));
    }
}
