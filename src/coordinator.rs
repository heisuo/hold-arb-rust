//! Deterministic order-group reducer. Integrations must provide order-attributed, verified fills.
//! Replaying journal events never produces a network POST.
use crate::{
    execution::PreparedPair,
    reconcile::{self, Fill, LegState, PairAccounting, PairAction, Status},
    types::*,
};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
mod pair_map {
    use super::*;
    pub fn serialize<S: serde::Serializer, T: Serialize>(
        map: &HashMap<PairKey, T>,
        s: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        map.iter().collect::<Vec<_>>().serialize(s)
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
        d: D,
    ) -> std::result::Result<HashMap<PairKey, T>, D::Error> {
        Ok(Vec::<(PairKey, T)>::deserialize(d)?.into_iter().collect())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Fact {
    Invalidated {
        hash: String,
        reason: String,
    },
    Status {
        hash: String,
        status: Status,
        filled: Option<u64>,
    },
    Fill(Fill),
    Resolution {
        key: PairKey,
        venue: Venue,
        payout: u64,
    },
    CashReceived {
        key: PairKey,
        venue: Venue,
        amount: u64,
    },
}
#[derive(Clone, Debug)]
pub enum Update {
    Pause,
    RecoveryPause(bool),
    EntryTerminal {
        intent: Intent,
        net: [u64; 2],
        cash: [u64; 2],
        full: bool,
    },
    ExitTerminal {
        intent: Intent,
        sold: [u64; 2],
    },
    Accounting(PairAccounting),
}
#[derive(Clone, Serialize, Deserialize)]
struct Group {
    intent: Intent,
    legs: [Option<LegState>; 2],
    applied: bool,
}
#[derive(Default, Serialize, Deserialize)]
pub struct Coordinator {
    groups: HashMap<String, Group>,
    hashes: HashMap<String, (String, usize)>,
    claims: HashSet<PairKey>,
    #[serde(with = "pair_map")]
    pub accounts: HashMap<PairKey, PairAccounting>,
    #[serde(with = "pair_map")]
    owned: HashMap<PairKey, [u64; 2]>,
    #[serde(with = "pair_map")]
    resolved: HashMap<PairKey, [bool; 2]>,
}
impl Coordinator {
    /// A conflicting durable fact must not leave a previously displayed profit
    /// looking verified. Preserve amounts for investigation, suppress PnL.
    pub fn mark_conflict(&mut self, fact: &Fact) -> Vec<Update> {
        let key = match fact {
            Fact::Status { hash, .. } | Fact::Invalidated { hash, .. } => self
                .hashes
                .get(hash)
                .map(|(id, _)| self.groups[id].intent.key),
            Fact::Fill(f) => self
                .hashes
                .get(&f.order_hash)
                .map(|(id, _)| self.groups[id].intent.key),
            Fact::Resolution { key, .. } | Fact::CashReceived { key, .. } => Some(*key),
        };
        let mut updates = vec![Update::Pause];
        if let Some(a) = key.and_then(|key| self.accounts.get_mut(&key)) {
            a.integrity_error = Some("成交或结算事实发生冲突，收益待人工核查".into());
            updates.push(Update::Accounting(a.clone()));
        }
        updates
    }
    pub fn register(&mut self, p: PreparedPair, mode: &str) -> Result<()> {
        let id = p.intent.id();
        ensure!(!self.groups.contains_key(&id), "intent already registered");
        ensure!(p.orders.iter().any(Option::is_some), "empty order group");
        let mut new_hashes = HashSet::new();
        for (vi, o) in p.orders.iter().enumerate() {
            ensure!(
                o.is_some() == p.intent.legs[vi].is_some(),
                "missing prepared leg"
            );
            if let Some(o) = o {
                o.buy_budget()?; // Validate before mutating claims/accounting.
                ensure!(
                    o.venue.index() == vi
                        && o.intent.id() == id
                        && o.leg.quantity == p.intent.legs[vi].unwrap().quantity,
                    "prepared order attribution mismatch"
                );
                ensure!(
                    !self.hashes.contains_key(&o.hash) && new_hashes.insert(&o.hash),
                    "duplicate order hash"
                );
            }
        }
        if p.intent.kind != IntentKind::Entry {
            let remaining = self
                .owned
                .get(&p.intent.key)
                .ok_or_else(|| anyhow::anyhow!("exit without entry"))?;
            ensure!(
                self.groups
                    .values()
                    .filter(|g| g.intent.key == p.intent.key)
                    .all(|g| g.applied),
                "overlapping unresolved exit or entry"
            );
            ensure!(
                !self.resolved[&p.intent.key].iter().any(|r| *r),
                "exit after resolution"
            );
            for (vi, l) in p.intent.legs.iter().enumerate() {
                if let Some(l) = l {
                    ensure!(l.quantity <= remaining[vi], "exit exceeds owned shares");
                }
            }
        }
        if p.intent.kind == IntentKind::Entry {
            ensure!(
                self.claims.insert(p.intent.key),
                "entry slot already consumed"
            );
            self.accounts.insert(
                p.intent.key,
                PairAccounting {
                    integrity_error: None,
                    exact: Some(Default::default()),
                    key: p.intent.key,
                    mode: mode.into(),
                    entered_ns: p.intent.signal_utc_ns,
                    completed_ns: None,
                    exit_class: String::new(),
                    cash_cost: [0; 2],
                    sale_net: [0; 2],
                    entitlement: [0; 2],
                    cash_received: [0; 2],
                    fee_cash: [0; 2],
                    fee_shares: [0; 2],
                    fees_verified: false,
                },
            );
            self.owned.insert(p.intent.key, [0; 2]);
            self.resolved.insert(p.intent.key, [false; 2]);
        }
        let mut legs = [None, None];
        for (vi, o) in p.orders.into_iter().enumerate() {
            if let Some(o) = o {
                ensure!(!self.hashes.contains_key(&o.hash), "duplicate order hash");
                self.hashes.insert(o.hash.clone(), (id.clone(), vi));
                let cash_budget = o.buy_budget()?;
                let mut l = LegState::new(o.hash, o.leg.quantity);
                l.cash_budget = cash_budget;
                l.status = Status::Durable;
                legs[vi] = Some(l);
            }
        }
        self.groups.insert(
            id,
            Group {
                intent: p.intent,
                legs,
                applied: false,
            },
        );
        Ok(())
    }
    pub fn apply(&mut self, f: Fact, utc: u64) -> Result<Vec<Update>> {
        let mut updates = Vec::new();
        if let Fact::Invalidated { hash, reason } = f {
            let (id, _) = self
                .hashes
                .get(&hash)
                .ok_or_else(|| anyhow::anyhow!("invalidated unknown order"))?;
            let key = self.groups[id].intent.key;
            let a = self
                .accounts
                .get_mut(&key)
                .ok_or_else(|| anyhow::anyhow!("invalidated unknown accounting"))?;
            a.integrity_error = Some(reason);
            return Ok(vec![Update::Pause, Update::Accounting(a.clone())]);
        }
        let hash = match &f {
            Fact::Status { hash, .. } => Some(hash.clone()),
            Fact::Fill(f) => Some(f.order_hash.clone()),
            _ => None,
        };
        if let Some(hash) = hash {
            let (id, vi) = self
                .hashes
                .get(&hash)
                .ok_or_else(|| anyhow::anyhow!("unknown order attribution"))?
                .clone();
            let g = self.groups.get_mut(&id).unwrap();
            let leg = g.legs[vi].as_mut().unwrap();
            // Validate on one small leg copy. A conflicting observation must not
            // leave half-applied status/quantity changes behind.
            let mut candidate = leg.clone();
            match f {
                Fact::Status { status, filled, .. } => {
                    if status == Status::Unknown && !candidate.verified_terminal() {
                        updates.push(Update::RecoveryPause(true));
                    }
                    candidate.observe(status, filled)?;
                }
                Fact::Fill(f) => {
                    if !candidate.fill(f)? {
                        return Ok(updates);
                    }
                    ensure!(!g.applied, "new fill after completed accounting");
                }
                _ => unreachable!(),
            }
            *leg = candidate;
            if g.applied {
                return Ok(updates);
            }
            let terminal = g.legs.iter().flatten().all(LegState::verified_terminal);
            if !terminal {
                return Ok(updates);
            }
            let i = g.intent;
            let a = self
                .accounts
                .get_mut(&i.key)
                .ok_or_else(|| anyhow::anyhow!("exit without entry"))?;
            let mut amounts = [0; 2];
            let mut cash = [0; 2];
            for (vi, l) in g.legs.iter().enumerate() {
                if let Some(l) = l {
                    amounts[vi] = if i.kind == IntentKind::Entry {
                        l.net()
                    } else {
                        l.gross()
                    };
                    for f in &l.fills {
                        if let Some(e) = a.exact.as_mut() {
                            let x = f.exact_amounts();
                            e.fee_cash[vi].0 += x.fee_cash.0;
                            e.fee_shares[vi].0 += x.fee_shares.0;
                            if i.kind == IntentKind::Entry {
                                e.cash_cost[vi].0 += x.cash_debit.0;
                                e.owned[vi].0 += x.net().0;
                            } else {
                                ensure!(
                                    e.owned[vi].0 >= x.gross.0,
                                    "exact sell exceeds owned quantity"
                                );
                                e.owned[vi].0 -= x.gross.0;
                                e.sale_net[vi].0 += x.cash_credit.0;
                            }
                        }
                        a.fee_cash[vi] += f.fee_cash;
                        a.fee_shares[vi] += f.fee_shares;
                        cash[vi] += if i.kind == IntentKind::Entry {
                            f.cash_debit
                        } else {
                            f.cash_credit
                        };
                    }
                }
            }
            if i.kind == IntentKind::Entry {
                let full = g
                    .legs
                    .iter()
                    .all(|l| l.as_ref().is_some_and(LegState::successful_entry));
                a.cash_cost = cash;
                *self.owned.get_mut(&i.key).unwrap() = amounts;
                if !full && amounts != [0; 2] {
                    a.exit_class = "unwind".into();
                }
                updates.push(Update::EntryTerminal {
                    intent: i,
                    net: amounts,
                    cash,
                    full,
                });
                if amounts == [0; 2] {
                    a.completed_ns = Some(utc);
                    a.exit_class = "no_fill".into();
                    a.fees_verified = true;
                }
            } else {
                let remaining = self.owned.get_mut(&i.key).unwrap();
                for vi in 0..2 {
                    ensure!(
                        amounts[vi] <= remaining[vi],
                        "sell exceeds owned strategy shares"
                    );
                    remaining[vi] -= amounts[vi];
                    a.sale_net[vi] += cash[vi];
                }
                updates.push(Update::ExitTerminal {
                    intent: i,
                    sold: amounts,
                });
                if *remaining == [0; 2]
                    && a.exact
                        .as_ref()
                        .is_none_or(|e| e.owned.iter().all(|n| n.0 == 0))
                {
                    a.completed_ns = Some(utc);
                    a.exit_class = if i.kind == IntentKind::Emergency {
                        "unwind"
                    } else {
                        "take_profit"
                    }
                    .into();
                    a.fees_verified = true;
                } else if amounts != [0; 2] {
                    a.exit_class = "mixed".into();
                }
            }
            g.applied = true;
            updates.push(Update::Accounting(a.clone()));
        } else {
            match f {
                Fact::Resolution { key, venue, payout } => {
                    ensure!(payout <= UNIT, "invalid payout");
                    let vi = venue.index();
                    let a = self
                        .accounts
                        .get_mut(&key)
                        .ok_or_else(|| anyhow::anyhow!("resolution without pair"))?;
                    let resolved = self.resolved.get_mut(&key).unwrap();
                    if resolved[vi] {
                        ensure!(
                            a.entitlement[vi] == mul(self.owned[&key][vi], payout),
                            "resolution changed; investigation required"
                        );
                        return Ok(updates);
                    }
                    // Unknown entry/exit facts must be resolved before economic completion.
                    ensure!(
                        self.groups
                            .values()
                            .filter(|g| g.intent.key == key)
                            .all(|g| g.applied),
                        "orders still unresolved"
                    );
                    a.entitlement[vi] = mul(self.owned[&key][vi], payout);
                    if let Some(e) = a.exact.as_mut() {
                        e.entitlement[vi].0 = e.owned[vi]
                            .0
                            .checked_mul(payout as u128)
                            .ok_or_else(|| anyhow::anyhow!("exact entitlement overflow"))?
                            / UNIT as u128;
                    }
                    resolved[vi] = true;
                    if *resolved == [true; 2] {
                        a.completed_ns.get_or_insert(utc);
                        a.fees_verified = true;
                        if a.exit_class.is_empty() {
                            a.exit_class = "settlement".into();
                        }
                    }
                    updates.push(Update::Accounting(a.clone()));
                }
                Fact::CashReceived { key, venue, amount } => {
                    let a = self
                        .accounts
                        .get_mut(&key)
                        .ok_or_else(|| anyhow::anyhow!("cash receipt without pair"))?;
                    ensure!(
                        amount <= a.entitlement[venue.index()],
                        "receipt exceeds entitlement"
                    );
                    a.cash_received[venue.index()] = a.cash_received[venue.index()].max(amount);
                    updates.push(Update::Accounting(a.clone()));
                }
                _ => unreachable!(),
            }
        }
        Ok(updates)
    }
    pub fn claimed(&self, k: PairKey) -> bool {
        self.claims.contains(&k)
    }
    pub fn unresolved_hashes(&self) -> Vec<String> {
        self.groups
            .values()
            .filter(|g| !g.applied)
            .flat_map(|g| {
                g.legs
                    .iter()
                    .flatten()
                    .filter(|l| !l.verified_terminal())
                    .map(|l| l.hash.clone())
            })
            .collect()
    }
    pub fn paired_action(&self, id: &str) -> Option<PairAction> {
        let g = self.groups.get(id)?;
        let legs = [g.legs[0].clone()?, g.legs[1].clone()?];
        Some(reconcile::entry_action(&legs))
    }
}
