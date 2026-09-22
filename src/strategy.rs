use crate::{config::StrategyConfig, types::*};
use arrayvec::ArrayVec;
use std::collections::{HashMap, HashSet};

pub type IntentBatch = ArrayVec<Intent, 64>;
#[derive(Clone)]
pub struct Window {
    pub markets: [Market; 2],
    pub frames: [Frame; 2],
    pub claims: [[bool; 10]; 2],
    // Conservative lifetime reservation per price level. A new quote never resets it.
    pub depth: HashMap<(usize, usize, u64, bool), u64>,
}
#[derive(Clone, Debug)]
pub struct Held {
    pub key: PairKey,
    pub policy: ExitPolicy,
    pub config_version: u64,
    pub remaining: [u64; 2],
    pub leased: bool,
    pub exit_attempt: u32,
    pub last_attempt_ns: u64,
    pub emergency: bool,
}
pub struct Engine {
    pub config: StrategyConfig,
    pub windows: HashMap<u64, Window>,
    pub held: Vec<Held>,
    pub(crate) entry_retries: HashMap<PairKey, crate::entry_retry::WaitingEntry>,
    pub cash: [u64; 2],
    pub reserved: [u64; 2],
    pub balance_ns: u64,
    pub inflight: usize,
    pub paused: bool,
    exposure_blocks: HashSet<PairKey>,
    pub recovery_paused: bool,
    pub admission_paused: bool,
    pub skip_counts: [u64; 8],
}
impl Engine {
    pub fn new(config: StrategyConfig) -> Self {
        let cash = config.shadow_cash.map(|p| p.0);
        Self {
            config,
            windows: HashMap::with_capacity(8),
            held: Vec::with_capacity(128),
            entry_retries: HashMap::with_capacity(32),
            cash,
            reserved: [0; 2],
            balance_ns: 0,
            inflight: 0,
            paused: false,
            exposure_blocks: HashSet::new(),
            recovery_paused: false,
            admission_paused: false,
            skip_counts: [0; 8],
        }
    }
    pub fn exposure_paused(&self) -> bool {
        !self.exposure_blocks.is_empty()
    }
    pub(crate) fn only_waiting_entry_exposure(&self) -> bool {
        self.exposure_blocks
            .iter()
            .all(|key| self.entry_retries.contains_key(key))
    }
    fn update_exposure(&mut self, key: PairKey, remaining: [u64; 2]) {
        // Use only the quantity step, never minimum cash or minimum order size:
        // a failed sale of a tradable amount must still block new entries.
        let blocking = remaining.iter().enumerate().any(|(vi, &q)| {
            q > 0
                && self.windows.get(&key.window).is_none_or(|w| {
                    let step = w.markets[vi].size_step.0;
                    step == 0 || q >= step
                })
        });
        if blocking {
            self.exposure_blocks.insert(key);
        } else {
            // Do not zero the holding or complete accounting. Dust still settles.
            self.exposure_blocks.remove(&key);
        }
    }
    pub fn complete_exposure(&mut self, key: PairKey) {
        self.exposure_blocks.remove(&key);
        self.entry_retries.remove(&key);
        if let Some(h) = self.held.iter_mut().find(|h| h.key == key) {
            h.remaining = [0; 2];
            h.leased = false;
        }
    }
    pub fn add_window(&mut self, markets: [Market; 2]) -> anyhow::Result<()> {
        for m in &markets {
            m.validate()?;
        }
        anyhow::ensure!(
            markets[0].venue == Venue::Predict
                && markets[1].venue == Venue::Poly
                && markets[0].window == markets[1].window
                && markets[0].end == markets[1].end,
            "unpaired market metadata"
        );
        let window = markets[0].window;
        if let Some(w) = self.windows.get_mut(&window) {
            anyhow::ensure!(
                w.markets
                    .iter()
                    .zip(&markets)
                    .all(|(a, b)| crate::rules::same_identity(a, b)),
                "market identity changed within a window"
            );
            if !w
                .markets
                .iter()
                .zip(&markets)
                .all(|(a, b)| crate::rules::same_rules(a, b))
            {
                w.frames = [Frame::default(); 2];
            }
            w.markets = markets;
            return Ok(());
        }
        self.windows.entry(window).or_insert_with(|| Window {
            markets,
            frames: [Frame::default(); 2],
            claims: [[false; 10]; 2],
            depth: HashMap::with_capacity(1024),
        });
        Ok(())
    }
    pub fn restore_claim(&mut self, k: PairKey) {
        if let Some(w) = self.windows.get_mut(&k.window)
            && (k.tier as usize) < 10
        {
            w.claims[k.direction.index()][k.tier as usize] = true;
        }
    }
    pub fn invalidate(&mut self, v: usize) {
        for w in self.windows.values_mut() {
            w.frames[v].books.iter_mut().for_each(|b| b.valid = 0);
        }
    }
    /// Ended holdings remain in the durable accounting ledger, not the hot quote scan.
    pub fn retire_ended(&mut self, utc: u64) {
        let seconds = utc / UNIT;
        self.held.retain(|h| {
            h.key.window + 300 >= seconds || h.leased || self.exposure_blocks.contains(&h.key)
        });
        // Keep quantity steps until late terminal confirmations are processed.
        self.windows.retain(|window, w| {
            w.markets[0].end + 30 >= seconds || self.held.iter().any(|h| h.key.window == *window)
        });
    }
    pub fn on_frame(&mut self, f: Frame, now: u64, utc: u64, out: &mut IntentBatch) {
        if f.schema != SCHEMA || f.venue > 1 {
            return;
        }
        let v = f.venue as usize;
        let Some(w) = self.windows.get_mut(&f.window) else {
            return;
        };
        let old = w.frames[v];
        if old.boot == f.boot && (f.epoch < old.epoch || (f.epoch == old.epoch && f.seq <= old.seq))
        {
            return;
        }
        w.frames[v] = f;
        if f.window * UNIT > utc || utc >= f.end * UNIT {
            return;
        }
        self.retry_entries(Some(f.window), now, utc, out);
        self.exits(Some(f.window), now, utc, out);
        let w = self.windows.get_mut(&f.window).expect("checked above");
        let age = self.config.max_quote_age_ms * 1_000_000;
        if self.paused
            || !self.exposure_blocks.is_empty()
            || self.recovery_paused
            || self.admission_paused
        {
            return;
        }
        if now.saturating_sub(self.balance_ns) > self.config.balance_age_seconds * UNIT {
            self.skip_counts[0] += 1;
            return;
        }
        if utc + self.config.entry_cutoff_ms * 1_000_000 >= f.end * UNIT {
            self.skip_counts[1] += 1;
            return;
        }
        for d in [Direction::PredictYes, Direction::PredictNo] {
            let oi = d.outcomes();
            let b = [w.frames[0].books[oi[0]], w.frames[1].books[oi[1]]];
            if !b.iter().all(|b| b.usable_buy(now, utc, age)) {
                self.skip_counts[2] += 1;
                continue;
            }
            // Entry-only floor on the selected Poly outcome; never gate exits.
            // Five shares at <= .20 must not pass this strategy's cash floor.
            if b[1].ask <= UNIT / 5
                || b[0].ask < self.config.predict_min_price.0
                || (self.config.strict_entry_threshold
                    && b[0].ask == self.config.predict_min_price.0)
            {
                self.skip_counts[3] += 1;
                continue;
            }
            for (tier, t) in self.config.tiers.iter().enumerate() {
                if !t.enabled
                    || w.claims[d.index()][tier]
                    || b[0].ask + b[1].ask > t.entry_sum.0
                    || (self.config.strict_entry_threshold && b[0].ask + b[1].ask == t.entry_sum.0)
                {
                    continue;
                }
                if out.is_full() || self.inflight >= self.config.max_inflight {
                    self.skip_counts[4] += 1;
                    break;
                }
                let policy = if self.config.settlement_only {
                    ExitPolicy::Settlement
                } else {
                    t.policy(d).expect("validated tier")
                };
                let mut legs = [None, None];
                let mut valid = true;
                for vi in 0..2 {
                    let m = &w.markets[vi];
                    let q = self.config.shares.0;
                    let price = b[vi].ask;
                    // Deliberately upper-bound fee cash; actual cash/share fees are reconciled later.
                    let cash = mul_ceil(price, q) + mul_ceil(m.fee_rate.0, q);
                    let used = w
                        .depth
                        .get(&(vi, oi[vi], price, false))
                        .copied()
                        .unwrap_or(0);
                    if q < m.min_size.0
                        || !q.is_multiple_of(m.size_step.0)
                        || !price.is_multiple_of(m.tick.0)
                        || mul(price, q) < m.min_cash.0
                        || b[vi].ask_size.saturating_sub(used) < q
                        || self.cash[vi].saturating_sub(self.reserved[vi]) < cash
                    {
                        valid = false;
                        break;
                    }
                    if vi == Venue::Predict.index()
                        && !self.config.single_shot_exit
                        && matches!(policy, ExitPolicy::TakeProfit { .. })
                    {
                        // Predict can charge BUY fees in shares. Poly V2 charges cash,
                        // so its five purchased shares remain five sellable shares.
                        let net = q.saturating_sub(mul_ceil(m.fee_rate.0, q));
                        if net < m.min_size.0 {
                            valid = false;
                            break;
                        }
                    }
                    legs[vi] = Some(Leg {
                        venue: m.venue,
                        outcome: oi[vi],
                        quantity: q,
                        price,
                        cash_reserved: cash,
                        entry_cash: Some(mul(price, q)),
                    });
                }
                if !valid {
                    self.skip_counts[5] += 1;
                    continue;
                }
                for (vi, l) in legs.iter().enumerate() {
                    let l = l.unwrap();
                    self.reserved[vi] += l.cash_reserved;
                    *w.depth.entry((vi, l.outcome, l.price, false)).or_default() += l.quantity;
                }
                w.claims[d.index()][tier] = true;
                self.inflight += 1;
                out.push(Intent {
                    key: PairKey {
                        window: f.window,
                        direction: d,
                        tier: tier as u8,
                    },
                    kind: IntentKind::Entry,
                    attempt: 0,
                    legs,
                    policy,
                    fill_based_tp: self.config.fill_based_tp,
                    retry_missing_entry: self.config.retry_missing_entry,
                    config_version: self.config.version,
                    signal_ns: now,
                    signal_utc_ns: utc,
                });
            }
        }
    }
    /// Call after verified terminal updates and on retry ticks, without waiting for a quote.
    /// TP uses fresh quotes; emergencies use confirmed ownership and market tick.
    pub fn poll_exits(&mut self, now: u64, utc: u64, out: &mut IntentBatch) {
        self.retry_entries(None, now, utc, out);
        self.exits(None, now, utc, out);
    }
    fn exits(&mut self, window: Option<u64>, now: u64, utc: u64, out: &mut IntentBatch) {
        let age = self.config.max_quote_age_ms * 1_000_000;
        // Exit processing is independent of the stop-new-entry flag and cutoff.
        for h in &mut self.held {
            if self.entry_retries.contains_key(&h.key)
                || h.leased
                || h.remaining == [0; 2]
                || ((self.config.single_shot_exit || h.emergency) && h.exit_attempt > 0)
            {
                continue;
            }
            if window.is_some_and(|w| w != h.key.window) {
                continue;
            }
            let Some(w) = self.windows.get_mut(&h.key.window) else {
                continue;
            };
            if utc < w.markets[0].window * UNIT || utc >= w.markets[0].end * UNIT {
                continue;
            }
            let outcomes = h.key.direction.outcomes();
            let books = [
                w.frames[0].books[outcomes[0]],
                w.frames[1].books[outcomes[1]],
            ];
            let emergency = h.emergency;
            if !emergency
                && (self.config.settlement_only
                    || !matches!(h.policy, ExitPolicy::TakeProfit { .. }))
            {
                continue;
            }
            // Admission check only: after submission the signed floor remains
            // the market tick, so execution may slip below this trigger bid.
            if !emergency && h.remaining[0] > 0 && books[0].bid < self.config.predict_tp_min_bid.0 {
                continue;
            }
            if now.saturating_sub(h.last_attempt_ns) < self.config.exit_retry_ms * 1_000_000
                || h.exit_attempt >= self.config.max_exit_attempts
            {
                continue;
            }
            if let ExitPolicy::TakeProfit { bid_sum } = h.policy
                && !emergency
                && books[0].bid + books[1].bid < bid_sum.0
            {
                continue;
            }
            let mut legs = [None, None];
            let mut valid = true;
            for vi in 0..2 {
                let owned = h.remaining[vi];
                if owned == 0 {
                    continue;
                }
                let b = books[vi];
                let m = &w.markets[vi];
                // Sell only the tradable floor. The ledger retains every residual
                // share for final settlement instead of rounding up or dropping dust.
                let q = owned / m.size_step.0 * m.size_step.0;
                if q == 0 {
                    continue;
                }
                if emergency {
                    // Ownership is confirmed. No quote/depth/cash gate or network
                    // preflight: cross all available bids down to the valid floor.
                    legs[vi] = Some(Leg {
                        venue: m.venue,
                        outcome: outcomes[vi],
                        quantity: q,
                        price: m.tick.0,
                        cash_reserved: 0,
                        entry_cash: None,
                    });
                    continue;
                }
                if !self.config.single_shot_exit
                    && (q < m.min_size.0 || mul(b.bid, q) < m.min_cash.0)
                {
                    if emergency {
                        continue;
                    }
                    valid = false;
                    break;
                }
                let reserved = w
                    .depth
                    .get(&(vi, outcomes[vi], b.bid, true))
                    .copied()
                    .unwrap_or(0);
                if !b.usable_sell(now, utc, age)
                    || (!self.config.single_shot_exit
                        && (q < m.min_size.0
                            || b.bid_size.saturating_sub(reserved) < q
                            || mul(b.bid, q) < m.min_cash.0))
                {
                    valid = false;
                    break;
                }
                legs[vi] = Some(Leg {
                    venue: m.venue,
                    outcome: outcomes[vi],
                    quantity: q,
                    // The bid sum is the trigger, not a sell-price floor.
                    // Single-shot exits cross available bids down to the venue
                    // tick, just like emergency exits, without another quote
                    // lookup or preflight between the signal and submission.
                    price: if self.config.single_shot_exit {
                        m.tick.0
                    } else {
                        b.bid
                    },
                    cash_reserved: 0,
                    entry_cash: None,
                });
            }
            if !valid || legs.iter().all(Option::is_none) || out.is_full() {
                continue;
            }
            for (vi, l) in legs
                .iter()
                .enumerate()
                .filter(|_| !self.config.single_shot_exit)
            {
                if let Some(l) = l {
                    *w.depth.entry((vi, l.outcome, l.price, true)).or_default() += l.quantity;
                }
            }
            h.leased = true;
            h.exit_attempt += 1;
            h.last_attempt_ns = now;
            out.push(Intent {
                key: h.key,
                kind: if emergency {
                    IntentKind::Emergency
                } else {
                    IntentKind::TakeProfit
                },
                attempt: h.exit_attempt,
                legs,
                policy: h.policy,
                fill_based_tp: false, // Exit already carries its effective target.
                retry_missing_entry: false,
                config_version: h.config_version,
                signal_ns: now,
                signal_utc_ns: utc,
            });
        }
    }
    /// Release only after a terminal, verified order observation. Cash spent stays unavailable
    /// until a reconciled balance snapshot; depth spent stays consumed for this price/round.
    pub fn entry_terminal(&mut self, i: &Intent, net: [u64; 2], cash_spent: [u64; 2], full: bool) {
        self.inflight = self.inflight.saturating_sub(1);
        for vi in 0..2 {
            if let Some(l) = i.legs[vi] {
                self.reserved[vi] = self.reserved[vi].saturating_sub(l.cash_reserved);
                self.cash[vi] = self.cash[vi].saturating_sub(cash_spent[vi]);
                if net[vi] == 0 && i.kind == IntentKind::Entry {
                    self.release_depth(i, vi, false);
                }
            }
        }
        if i.kind == IntentKind::EntryRetry {
            if let Some(h) = self.held.iter_mut().find(|h| h.key == i.key) {
                for (q, added) in h.remaining.iter_mut().zip(net) {
                    *q += added;
                }
                h.leased = false;
                h.policy = i.policy;
                if full {
                    h.emergency = false;
                    self.entry_retries.remove(&i.key);
                    self.exposure_blocks.remove(&i.key);
                }
            }
            return;
        }
        if net != [0; 2] {
            let waiting = i.retry_missing_entry && (net[0] == 0) != (net[1] == 0);
            if waiting {
                self.entry_retries.insert(
                    i.key,
                    crate::entry_retry::WaitingEntry {
                        entry: *i,
                        missing: usize::from(net[1] == 0),
                        attempt: 0,
                        last_quote: None,
                    },
                );
            }
            self.held.push(Held {
                key: i.key,
                policy: i.policy,
                config_version: i.config_version,
                remaining: net,
                leased: false,
                exit_attempt: 0,
                last_attempt_ns: 0,
                emergency: !full && !waiting,
            });
            if !full {
                self.update_exposure(i.key, net);
            }
        }
    }
    fn release_depth(&mut self, i: &Intent, vi: usize, sell: bool) {
        if let Some(l) = i.legs[vi]
            && let Some(w) = self.windows.get_mut(&i.key.window)
            && let Some(d) = w.depth.get_mut(&(vi, l.outcome, l.price, sell))
        {
            *d = d.saturating_sub(l.quantity);
        }
    }
    pub fn exit_terminal(&mut self, i: &Intent, sold: [u64; 2]) {
        for (vi, &q) in sold.iter().enumerate() {
            if q == 0 {
                self.release_depth(i, vi, true);
            }
        }
        if let Some(h) = self.held.iter_mut().find(|h| h.key == i.key) {
            for (q, s) in h.remaining.iter_mut().zip(sold) {
                *q = q.saturating_sub(s);
            }
            h.leased = false;
            if h.remaining != [0; 2] {
                h.emergency = !self.config.single_shot_exit;
            }
            let remaining = h.remaining;
            self.update_exposure(i.key, remaining);
        }
    }
}
