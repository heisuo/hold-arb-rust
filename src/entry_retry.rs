//! Quote-only admission for a missing BUY leg. All network/ledger work stays off-thread.
use crate::{
    strategy::{Engine, IntentBatch},
    types::*,
};

pub(crate) struct WaitingEntry {
    pub entry: Intent,
    pub missing: usize,
    pub attempt: u32,
    pub last_quote: Option<(u64, u64, u64)>,
}

impl Engine {
    pub fn waiting_entry_count(&self) -> usize {
        self.entry_retries.len()
    }

    pub fn expected_entry_wait(&self) -> bool {
        !self.paused
            && !self.recovery_paused
            && !self.admission_paused
            && self.exposure_paused()
            && self.only_waiting_entry_exposure()
    }

    /// A claim without a durable signed order consumed an ID but never sent a POST.
    /// A durable order must remain leased until verified terminal facts arrive.
    pub fn restore_entry_retry(&mut self, i: &Intent, durable: bool) {
        if let Some(waiting) = self.entry_retries.get_mut(&i.key) {
            waiting.attempt = waiting.attempt.max(i.attempt);
            if durable && let Some(h) = self.held.iter_mut().find(|h| h.key == i.key) {
                h.leased = true;
            }
        }
    }

    pub(crate) fn retry_entries(
        &mut self,
        window: Option<u64>,
        now: u64,
        utc: u64,
        out: &mut IntentBatch,
    ) {
        if self.paused
            || self.recovery_paused
            || self.admission_paused
            || now.saturating_sub(self.balance_ns) > self.config.balance_age_seconds * UNIT
        {
            return;
        }
        let age = self.config.max_quote_age_ms * 1_000_000;
        for (key, waiting) in &mut self.entry_retries {
            if window.is_some_and(|w| w != key.window)
                || out.is_full()
                || self.inflight >= self.config.max_inflight
            {
                continue;
            }
            let Some(h) = self.held.iter_mut().find(|h| h.key == *key) else {
                continue;
            };
            let Some(w) = self.windows.get(&key.window) else {
                continue;
            };
            let vi = waiting.missing;
            let m = &w.markets[vi];
            if h.leased
                || h.remaining[vi] != 0
                || h.remaining[1 - vi] == 0
                || utc < m.window * UNIT
                || utc >= m.end * UNIT
                || !m.trading_verified
            {
                continue;
            }
            let Some(leg) = waiting.entry.legs[vi] else {
                continue;
            };
            let frame = w.frames[vi];
            let book = frame.books[leg.outcome];
            let quote = (frame.boot, frame.epoch, frame.seq);
            if waiting.last_quote == Some(quote)
                || !book.usable_buy(now, utc, age)
                || book.ask > leg.price
                || self.cash[vi].saturating_sub(self.reserved[vi]) < leg.cash_reserved
            {
                continue;
            }
            let Some(attempt) = waiting.attempt.checked_add(1) else {
                continue;
            };
            let mut intent = waiting.entry;
            intent.kind = IntentKind::EntryRetry;
            intent.attempt = attempt;
            intent.legs[1 - vi] = None;
            // Keep the original price, sizing reference and cash budget together.
            // The fresh book is only the admission test; market fills may slip.
            intent.signal_ns = now;
            intent.signal_utc_ns = utc;
            waiting.attempt = attempt;
            waiting.last_quote = Some(quote);
            h.leased = true;
            self.inflight += 1;
            self.reserved[vi] += leg.cash_reserved;
            out.push(intent);
        }
    }
}
