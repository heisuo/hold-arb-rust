pub mod btc;
pub mod quotes;
pub mod wal;
use crate::{balances::Balance, exact::Atoms, reconcile::PairAccounting, types::*};
use anyhow::Result;
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    time::SystemTime,
};

const SCALE: f64 = 1e18;
fn amount(n: u128) -> f64 {
    n as f64 / SCALE
}
fn pnl(n: i128) -> f64 {
    n as f64 / SCALE
}
#[derive(Clone, Serialize)]
pub struct LegView {
    pub btc: btc::View,
    pub venue: &'static str,
    pub outcome: &'static str,
    pub trigger_price: Option<f64>,
    pub entry_price: Option<f64>,
    pub gross_shares: f64,
    pub net_shares: f64,
    pub sold_shares: f64,
    pub remaining_shares: f64,
    pub cost: f64,
    pub sale_net: f64,
    pub settlement: Option<f64>,
    pub cash_received: f64,
    pub bid: Option<f64>,
    pub ask: Option<f64>,
    pub quote_age_ms: Option<u64>,
    pub pnl: Option<f64>,
    pub realized: bool,
}
#[derive(Clone, Serialize)]
pub struct PairView {
    pub emergency_exit: bool,
    pub expired: bool,
    pub id: String,
    pub window: u64,
    pub direction: Direction,
    pub tier: u8,
    pub entered_ms: u64,
    pub completed_ms: Option<u64>,
    pub completed: bool,
    pub exit_class: String,
    pub status: &'static str,
    pub pending_orders: bool,
    pub legs: [LegView; 2],
    pub pnl: Option<f64>,
    pub cost: f64,
    pub tp: Option<f64>,
    pub integrity_ok: bool,
}

pub fn pair_view(
    key: PairKey,
    index: &wal::Index,
    account: Option<&PairAccounting>,
    quotes: &quotes::Quotes,
    now: u64,
    mono: u64,
) -> PairView {
    let empty = wal::Flows::default();
    let flow = index.flows.get(&key).unwrap_or(&empty);
    let intent = index.entries.get(&key);
    let completed = account.is_some_and(|a| a.completed_ns.is_some());
    let integrity_ok = !flow.invalid && account.is_none_or(|a| a.integrity_error.is_none());
    let verified = completed && account.is_some_and(|a| a.fees_verified) && integrity_ok;
    let pending = !completed && index.pending(key);
    let expired = now / UNIT >= key.window + 300;
    let waiting_entry = intent.is_some_and(|i| i.retry_missing_entry)
        && (flow.net[0] == 0) != (flow.net[1] == 0)
        && flow.sold == [0; 2];
    let exit_class = account.map(|a| a.exit_class.clone()).unwrap_or_default();
    let mut raw_pnl = [None; 2];
    let legs = std::array::from_fn(|vi| {
        let exact = account.and_then(|a| a.exact.as_ref());
        // Completed ledger is canonical; active facts include confirmed fills still awaiting paired reconciliation.
        let cost = if completed {
            exact.map(|a| a.cash_cost[vi].0).unwrap_or_else(|| {
                account
                    .map(|a| Atoms::from_nano(a.cash_cost[vi]).0)
                    .unwrap_or(0)
            })
        } else {
            flow.cost[vi]
        };
        let sales = if completed {
            exact.map(|a| a.sale_net[vi].0).unwrap_or_else(|| {
                account
                    .map(|a| Atoms::from_nano(a.sale_net[vi]).0)
                    .unwrap_or(0)
            })
        } else {
            flow.proceeds[vi]
        };
        let owned = flow.net[vi].saturating_sub(flow.sold[vi]);
        let settlement = if completed {
            Some(exact.map(|a| a.entitlement[vi].0).unwrap_or_else(|| {
                account
                    .map(|a| Atoms::from_nano(a.entitlement[vi]).0)
                    .unwrap_or(0)
            }))
        } else {
            flow.payout[vi].map(|p| owned * p as u128 / UNIT as u128)
        };
        let book = quotes
            .frames
            .get(&(vi as u64, key.window))
            .map(|f| f.books[key.direction.outcomes()[vi]]);
        let fresh = !expired && book.is_some_and(|b| b.usable_sell(mono, now, 5 * UNIT));
        let bid = fresh.then(|| book.unwrap().bid as f64 / UNIT as f64);
        let ask = (!expired && book.is_some_and(|b| b.usable_buy(mono, now, 5 * UNIT)))
            .then(|| book.unwrap().ask as f64 / UNIT as f64);
        let mark = if verified {
            settlement
        } else if !completed && integrity_ok && !pending {
            if settlement.is_some() {
                settlement
            } else if owned == 0 {
                Some(0)
            } else if fresh {
                Some(owned * book.unwrap().bid as u128 / UNIT as u128)
            } else {
                None
            }
        } else {
            None
        };
        raw_pnl[vi] = mark.map(|v| sales as i128 + v as i128 - cost as i128);
        LegView {
            btc: btc::View::default(),
            venue: if vi == 0 { "Predict" } else { "Polymarket" },
            outcome: if key.direction.outcomes()[vi] == 0 {
                "YES · 涨"
            } else {
                "NO · 跌"
            },
            trigger_price: intent
                .and_then(|i| i.legs[vi])
                .map(|l| l.price as f64 / UNIT as f64),
            entry_price: (flow.gross[vi] > 0)
                .then(|| flow.principal[vi] as f64 / flow.gross[vi] as f64),
            gross_shares: amount(flow.gross[vi]),
            net_shares: amount(flow.net[vi]),
            sold_shares: amount(flow.sold[vi]),
            remaining_shares: if completed || settlement.is_some() {
                0.0
            } else {
                amount(owned)
            },
            cost: amount(cost),
            sale_net: amount(sales),
            settlement: settlement.map(amount),
            cash_received: account
                .map(|a| a.cash_received[vi] as f64 / UNIT as f64)
                .unwrap_or(0.0),
            bid,
            ask,
            quote_age_ms: book.map(|b| now.saturating_sub(b.recv_ns) / 1_000_000),
            pnl: raw_pnl[vi].map(pnl),
            realized: verified,
        }
    });
    PairView {
        emergency_exit: flow.emergency_sold,
        expired,
        id: key.to_string(),
        window: key.window,
        direction: key.direction,
        tier: key.tier,
        entered_ms: intent
            .map(|i| i.signal_utc_ns)
            .or_else(|| account.map(|a| a.entered_ns))
            .unwrap_or(0)
            / 1_000_000,
        completed_ms: account.and_then(|a| a.completed_ns).map(|n| n / 1_000_000),
        completed,
        exit_class,
        status: if !integrity_ok {
            "账目待检查"
        } else if completed && !verified {
            "费用待核对"
        } else if completed {
            "已完成"
        } else if pending {
            "成交核对中"
        } else if expired {
            "等待交割"
        } else if waiting_entry {
            "单边持仓 · 等待补买"
        } else {
            "持仓中"
        },
        pending_orders: pending,
        pnl: raw_pnl[0].zip(raw_pnl[1]).map(|(a, b)| pnl(a + b)),
        cost: legs.iter().map(|l| l.cost).sum(),
        legs,
        tp: intent.and_then(|i| {
            if waiting_entry {
                return None;
            }
            match crate::fill_pricing::take_profit_policy(i, flow.principal, flow.gross).ok()? {
                ExitPolicy::TakeProfit { bid_sum } => Some(bid_sum.0 as f64 / UNIT as f64),
                _ => None,
            }
        }),
        integrity_ok,
    }
}

pub struct Projection {
    root: PathBuf,
    rings: PathBuf,
    tail: wal::Tail,
    quotes: quotes::Quotes,
    accounts: HashMap<PathBuf, (SystemTime, PairAccounting)>,
    pub sequence: u64,
    history_bytes: Vec<u8>,
    history_version: u64,
}
pub struct Snapshot {
    pub state: Value,
    pub history: Vec<Value>,
}
impl Projection {
    pub fn new(root: PathBuf, rings: PathBuf) -> Self {
        Self {
            root,
            rings,
            tail: wal::Tail::default(),
            quotes: quotes::Quotes::default(),
            accounts: HashMap::new(),
            sequence: 0,
            history_bytes: Vec::new(),
            history_version: 0,
        }
    }
    fn accounts(&mut self) -> Result<()> {
        let dir = self.root.join("live/pairs");
        // File contents can change without changing the directory mtime.
        let mut present = HashSet::new();
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().is_none_or(|x| x != "json") {
                continue;
            }
            present.insert(path.clone());
            let modified = entry.metadata()?.modified()?;
            if self
                .accounts
                .get(&path)
                .is_some_and(|(m, _)| *m == modified)
            {
                continue;
            }
            let a: PairAccounting = serde_json::from_slice(&std::fs::read(&path)?)?;
            if a.mode == "live" {
                self.accounts.insert(path, (modified, a));
            }
        }
        self.accounts.retain(|p, _| present.contains(p));
        Ok(())
    }
    pub fn snapshot(&mut self) -> Snapshot {
        self.sequence += 1;
        let mut warnings = Vec::new();
        let wal_ok = self.tail.poll(&self.root.join("live/intent.wal")).is_ok();
        if !wal_ok {
            warnings.push("成交账本暂不可读或校验失败，显示上次已确认记录");
        }
        if !self.tail.caught_up {
            warnings.push("正在同步成交账本，当前记录可能不完整");
        }
        let accounts_ok = self.accounts().is_ok();
        if !accounts_ok {
            warnings.push("持仓账目暂不可读，显示上次已确认记录");
        }
        for vi in 0..2 {
            if self
                .quotes
                .poll(
                    &self
                        .rings
                        .join(if vi == 0 { "predict.ring" } else { "poly.ring" }),
                    vi,
                )
                .is_err()
            {
                warnings.push(if vi == 0 {
                    "Predict 行情快照暂不可读"
                } else {
                    "Poly 行情快照暂不可读"
                });
            }
        }
        // Timestamp after copying: a fast stream may publish during the read.
        // Using the tick-start timestamp would incorrectly reject that book as future-dated.
        let now = utc_ns();
        let mono = mono_ns();
        let service = read_json(&self.root.join("live/arbd.health.json"));
        let settlement_only = service
            .as_ref()
            .is_some_and(|h| h["detail"]["settlement_only"].as_bool() == Some(true));
        let account_map: HashMap<_, _> = self.accounts.values().map(|(_, a)| (a.key, a)).collect();
        let keys: HashSet<_> = account_map
            .keys()
            .chain(self.tail.index.entries.keys())
            .copied()
            .collect();
        let mut rows: Vec<_> = keys
            .into_iter()
            .map(|key| {
                pair_view(
                    key,
                    &self.tail.index,
                    account_map.get(&key).copied(),
                    &self.quotes,
                    now,
                    mono,
                )
            })
            .collect();
        let btc_windows: btc::Windows = read_json(&self.root.join("monitor/btc-windows.json"))
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default();
        let btc_live: [Option<btc::Point>; 2] = read_json(&self.root.join("monitor/btc-live.json"))
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default();
        for row in &mut rows {
            let prices = btc_windows.get(&row.window).cloned().unwrap_or_default();
            for vi in 0..2 {
                row.legs[vi].btc = btc::view(
                    &prices[vi],
                    btc_live[vi]
                        .as_ref()
                        .filter(|_| !row.expired && !row.completed),
                    vi,
                    row.window,
                    now / 1_000_000,
                );
            }
            // End of trading is not proof of finalized accounting.
            if row.expired && !row.completed {
                row.pnl = None;
                for leg in &mut row.legs {
                    leg.pnl = None;
                }
            }
        }
        if settlement_only {
            for row in rows.iter_mut().filter(|r| !r.completed) {
                row.tp = None;
            }
        }
        if !wal_ok || !accounts_ok || !self.tail.caught_up {
            for row in rows.iter_mut().filter(|r| !r.completed) {
                row.pnl = None;
                row.status = "账本同步中";
                for leg in &mut row.legs {
                    leg.pnl = None;
                }
            }
        }
        rows.sort_by_key(|r| std::cmp::Reverse((r.window, r.entered_ms, r.tier)));
        let active: Vec<_> = rows.iter().filter(|r| !r.completed && !r.expired).collect();
        let history: Vec<_> = rows.iter().filter(|r| r.completed || r.expired).collect();
        let closed: Vec<_> = history
            .iter()
            .filter(|r| r.completed && r.cost > 0.0)
            .collect();
        let pending_history = history.iter().filter(|r| !r.completed).count();
        let realized: f64 = closed.iter().filter_map(|r| r.pnl).sum();
        let open_known: Vec<_> = active.iter().filter_map(|r| r.pnl).collect();
        let history_bytes = serde_json::to_vec(&history).unwrap_or_default();
        if history_bytes != self.history_bytes {
            self.history_bytes = history_bytes;
            self.history_version += 1;
        }
        let pages = history.len().div_ceil(50).max(1);
        let history_pages=(0..pages).map(|p|json!({"page":p+1,"pages":pages,"total":history.len(),"version":self.history_version,"pairs":history.iter().skip(p*50).take(50).collect::<Vec<_>>()})).collect();
        let balances=read_json(&self.root.join("live/balances.json")).and_then(|v|serde_json::from_value::<Vec<Balance>>(v).ok()).unwrap_or_default().into_iter().map(|b|json!({"venue":b.venue,"currency":b.currency,"cash":b.cash.map(|c|c.0 as f64 / UNIT as f64),"age_seconds":now.saturating_sub(b.observed_ns)/UNIT,"available":b.error.is_none() && b.cash.is_some()})).collect::<Vec<_>>();
        let service=service.map(|h|json!({"age_seconds":now.saturating_sub(h["utc_ns"].as_u64().unwrap_or(0))/UNIT,"mode":h["detail"]["mode"].as_str().unwrap_or("未知"),"paused":h["detail"]["paused"].as_bool(),"unresolved_orders":h["detail"]["unresolved_orders"].as_u64(),"frames":h["detail"]["frames"].as_u64(),"settlement_only":settlement_only,"expected_entry_wait":h["detail"]["expected_entry_wait"].as_bool(),"waiting_entry_pairs":h["detail"]["waiting_entry_pairs"].as_u64()}));
        Snapshot {
            state: json!({"generated_ms":now/1_000_000,"sequence":self.sequence,"history_version":self.history_version,"history_pages":pages,"warnings":warnings,"service":service,"balances":balances,"summary":{"closed_pairs":closed.len(),"wins":closed.iter().filter(|r|r.pnl.is_some_and(|p|p>0.0)).count(),"losses":closed.iter().filter(|r|r.pnl.is_some_and(|p|p<0.0)).count(),"realized_pnl":realized,"unverified_closed":closed.iter().filter(|r|r.pnl.is_none()).count(),"pending_history":pending_history,"active_pairs":active.len(),"mark_pnl":if open_known.len()==active.len(){Some(open_known.iter().sum::<f64>())}else{None},"no_fill":history.iter().filter(|r|r.completed && r.cost==0.0).count()},"active":active}),
            history: history_pages,
        }
    }
}
fn read_json(path: &Path) -> Option<Value> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn expired_pair_moves_to_history_before_accounting_finishes_and_refreshes_in_place() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::create_dir_all(root.join("live/pairs")).unwrap();
        std::fs::write(root.join("live/intent.wal"), []).unwrap();
        let path = root.join("live/pairs/300-0-0.json");
        let mut a = account();
        a.completed_ns = None;
        std::fs::write(&path, serde_json::to_vec(&a).unwrap()).unwrap();
        let mut projection = Projection::new(root.to_owned(), root.join("rings"));
        let first = projection.snapshot();
        assert_eq!(first.state["active"].as_array().unwrap().len(), 0);
        assert_eq!(first.state["summary"]["pending_history"], 1);
        assert_eq!(first.state["summary"]["closed_pairs"], 0);
        assert_eq!(first.state["summary"]["realized_pnl"], 0.0);
        assert_eq!(first.history[0]["pairs"][0]["completed"], false);
        assert!(first.history[0]["pairs"][0]["pnl"].is_null());
        // In-place replacement leaves directory mtime untouched.
        let dir_stamp = std::fs::metadata(root.join("live/pairs"))
            .unwrap()
            .modified()
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        a.completed_ns = Some(700 * UNIT);
        std::fs::write(path, serde_json::to_vec(&a).unwrap()).unwrap();
        assert_eq!(
            dir_stamp,
            std::fs::metadata(root.join("live/pairs"))
                .unwrap()
                .modified()
                .unwrap()
        );
        let second = projection.snapshot();
        assert_eq!(second.state["summary"]["pending_history"], 0);
        assert_eq!(second.state["summary"]["closed_pairs"], 1);
        assert_eq!(second.state["summary"]["realized_pnl"], 2.0);
        assert!(second.state["history_version"].as_u64() > first.state["history_version"].as_u64());
    }
    fn account() -> PairAccounting {
        PairAccounting {
            key: PairKey {
                window: 300,
                direction: Direction::PredictYes,
                tier: 0,
            },
            integrity_error: None,
            exact: None,
            mode: "live".into(),
            entered_ns: 0,
            completed_ns: Some(1),
            exit_class: "settlement".into(),
            cash_cost: [2 * UNIT, UNIT],
            sale_net: [0, 0],
            entitlement: [5 * UNIT, 0],
            cash_received: [5 * UNIT, 0],
            fee_cash: [0; 2],
            fee_shares: [0; 2],
            fees_verified: true,
        }
    }
    #[test]
    fn settlement_redemption_not_double_counted_and_per_leg_loss() {
        let a = account();
        let r = pair_view(
            a.key,
            &wal::Index::default(),
            Some(&a),
            &quotes::Quotes::default(),
            1000 * UNIT,
            0,
        );
        assert_eq!(r.pnl, Some(2.0));
        assert_eq!(r.legs[0].pnl, Some(3.0));
        assert_eq!(r.legs[1].pnl, Some(-1.0));
    }
    #[test]
    fn integrity_errors_suppress_completed_profit() {
        let mut a = account();
        a.integrity_error = Some("conflict".into());
        assert_eq!(
            pair_view(
                a.key,
                &wal::Index::default(),
                Some(&a),
                &quotes::Quotes::default(),
                1000 * UNIT,
                0
            )
            .pnl,
            None
        );
    }
    #[test]
    fn missing_or_expired_quotes_never_mean_zero() {
        let a = account();
        let mut index = wal::Index::default();
        index.flows.entry(a.key).or_default().net = [5_000_000_000_000_000_000; 2];
        let r = pair_view(
            a.key,
            &index,
            None,
            &quotes::Quotes::default(),
            1000 * UNIT,
            0,
        );
        assert_eq!(r.pnl, None);
        assert_eq!(r.status, "等待交割");
    }
    #[test]
    fn cash_fee_and_share_fee_entry_price_and_active_bid_mark() {
        let a = account();
        let mut index = wal::Index::default();
        let flow = index.flows.entry(a.key).or_default();
        flow.gross = [5_000_000_000_000_000_000; 2];
        flow.net = [4_910_000_000_000_000_000, 5_000_000_000_000_000_000];
        flow.cost = [2_100_000_000_000_000_000, 2_250_000_000_000_000_000];
        flow.principal = [2_100_000_000_000_000_000, 2_200_000_000_000_000_000];
        let now = 400 * UNIT;
        let mono = 100 * UNIT;
        let b = Bbo {
            bid: 500_000_000,
            bid_size: FIVE,
            ask: 510_000_000,
            ask_size: FIVE,
            source_ms: now / 1_000_000,
            recv_ns: now,
            mono_ns: mono,
            valid: 1,
        };
        let mut quotes = quotes::Quotes::default();
        for vi in 0..2 {
            quotes.frames.insert(
                (vi, 300),
                Frame {
                    window: 300,
                    end: 600,
                    books: [b, b],
                    ..Frame::default()
                },
            );
        }
        let r = pair_view(a.key, &index, None, &quotes, now, mono);
        assert_eq!(r.legs[0].entry_price, Some(0.42));
        assert_eq!(r.legs[1].entry_price, Some(0.44));
        assert_eq!(r.pnl, Some(0.605));
        assert_eq!(
            pair_view(
                a.key,
                &index,
                None,
                &quotes,
                now + 10 * UNIT,
                mono + 10 * UNIT
            )
            .pnl,
            None
        );
    }
    #[test]
    fn unverified_fees_suppress_profit_and_take_profit_uses_net_proceeds() {
        let mut a = account();
        a.fees_verified = false;
        assert_eq!(
            pair_view(
                a.key,
                &wal::Index::default(),
                Some(&a),
                &quotes::Quotes::default(),
                1000 * UNIT,
                0
            )
            .pnl,
            None
        );
        a.fees_verified = true;
        a.exit_class = "take_profit".into();
        a.entitlement = [0; 2];
        a.sale_net = [2_400_000_000, 1_500_000_000];
        let r = pair_view(
            a.key,
            &wal::Index::default(),
            Some(&a),
            &quotes::Quotes::default(),
            1000 * UNIT,
            0,
        );
        assert_eq!(r.pnl, Some(0.9));
        assert_eq!(r.exit_class, "take_profit");
    }
}
