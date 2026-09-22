use crate::types::*;
use anyhow::{Result, ensure};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Default)]
pub struct Book {
    pub bids: BTreeMap<u64, u64>,
    pub asks: BTreeMap<u64, u64>,
    pub ready: bool,
    pub source_ms: u64,
    pub recv_ns: u64,
    pub mono_ns: u64,
}
impl Book {
    fn levels(v: &Value) -> Result<BTreeMap<u64, u64>> {
        let a = v
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("missing levels"))?;
        let mut map = BTreeMap::new();
        for l in a {
            let (p, q) = if l.is_array() {
                (decimal(&l[0])?, quantity(&l[1])?)
            } else {
                (decimal(&l["price"])?, quantity(&l["size"])?)
            };
            ensure!(p <= UNIT, "invalid book price");
            if q > 0 {
                map.insert(p, q);
            }
        }
        Ok(map)
    }
    pub fn snapshot(
        &mut self,
        bids: &Value,
        asks: &Value,
        source: u64,
        recv: u64,
        mono: u64,
    ) -> Result<bool> {
        if source < self.source_ms {
            return Ok(false);
        }
        self.bids = Self::levels(bids)?;
        self.asks = Self::levels(asks)?;
        self.ready = true;
        self.source_ms = source;
        self.recv_ns = recv;
        self.mono_ns = mono;
        self.validate()?;
        Ok(true)
    }
    pub fn delta(&mut self, p: u64, q: u64, buy: bool) -> Result<()> {
        ensure!(self.ready, "delta before snapshot");
        ensure!(p <= UNIT, "invalid delta price");
        let side = if buy { &mut self.bids } else { &mut self.asks };
        if q == 0 {
            side.remove(&p);
        } else {
            side.insert(p, q);
        }
        Ok(())
    }
    pub fn validate(&mut self) -> Result<()> {
        if let (Some((bid, _)), Some((ask, _))) =
            (self.bids.last_key_value(), self.asks.first_key_value())
            && bid > ask
        {
            self.ready = false;
            anyhow::bail!("crossed orderbook");
        }
        Ok(())
    }
    pub fn bbo(&self) -> Bbo {
        let (bid, bid_size) = self
            .bids
            .last_key_value()
            .map(|(p, q)| (*p, *q))
            .unwrap_or_default();
        let (ask, ask_size) = self
            .asks
            .first_key_value()
            .map(|(p, q)| (*p, *q))
            .unwrap_or_default();
        Bbo {
            bid,
            bid_size,
            ask,
            ask_size,
            source_ms: self.source_ms,
            recv_ns: self.recv_ns,
            mono_ns: self.mono_ns,
            valid: match (self.ready, bid_size > 0, ask_size > 0) {
                (true, true, true) => 1,
                (true, true, false) => 2,
                (true, false, true) => 3,
                _ => 0,
            },
        }
    }
}
pub struct Parser {
    pub market: Market,
    pub books: [Book; 2],
    pub epoch: u64,
    pub seq: u64,
    pub pending_since: [u64; 2],
}
fn timestamp(v: &Value) -> Result<u64> {
    if let Some(n) = v.as_u64() {
        Ok(n)
    } else {
        Ok(v.as_str()
            .ok_or_else(|| anyhow::anyhow!("missing timestamp"))?
            .parse()?)
    }
}
impl Parser {
    pub fn new(market: Market, epoch: u64) -> Self {
        Self {
            market,
            books: [Book::default(), Book::default()],
            epoch,
            seq: 0,
            pending_since: [0; 2],
        }
    }
    pub fn invalid(&mut self) -> Frame {
        for b in &mut self.books {
            b.ready = false;
        }
        self.frame()
    }
    fn frame(&mut self) -> Frame {
        self.seq += 1;
        Frame {
            schema: SCHEMA,
            boot: 0,
            epoch: self.epoch,
            seq: self.seq,
            venue: self.market.venue.index() as u64,
            window: self.market.window,
            end: self.market.end,
            published_ns: mono_ns(),
            books: self.books.each_ref().map(Book::bbo),
        }
    }
    pub fn event(&mut self, e: &Value, recv: u64, mono: u64) -> Result<Option<Frame>> {
        match self.market.venue {
            Venue::Predict => {
                if !e["topic"]
                    .as_str()
                    .unwrap_or("")
                    .starts_with("predictOrderbook/")
                {
                    return Ok(None);
                }
                let b = &e["data"];
                let id = b["marketId"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| b["marketId"].to_string());
                ensure!(id == self.market.market_id, "Predict market id mismatch");
                let src = timestamp(&b["updateTimestampMs"])?;
                if !self.books[0].snapshot(&b["bids"], &b["asks"], src, recv, mono)? {
                    return Ok(None);
                }
                let yes = &self.books[0];
                self.books[1] = Book {
                    bids: yes.asks.iter().map(|(p, q)| (UNIT - p, *q)).collect(),
                    asks: yes.bids.iter().map(|(p, q)| (UNIT - p, *q)).collect(),
                    ready: yes.ready,
                    source_ms: src,
                    recv_ns: recv,
                    mono_ns: mono,
                };
            }
            Venue::Poly => {
                let kind = e["event_type"].as_str().unwrap_or("");
                if !["book", "price_change"].contains(&kind) {
                    return Ok(None);
                }
                let src = timestamp(&e["timestamp"])?;
                if kind == "book" {
                    let id = e["asset_id"].as_str().unwrap_or("");
                    let Some(i) = self.market.tokens.iter().position(|t| t == id) else {
                        return Ok(None);
                    };
                    if !self.books[i].snapshot(&e["bids"], &e["asks"], src, recv, mono)? {
                        return Ok(None);
                    }
                    self.pending_since[i] = 0;
                } else {
                    let changes = e["price_changes"]
                        .as_array()
                        .ok_or_else(|| anyhow::anyhow!("missing changes"))?;
                    let mut touched = [false; 2];
                    let mut hints: [Option<(u64, u64)>; 2] = [None, None];
                    for c in changes {
                        let Some(i) = self
                            .market
                            .tokens
                            .iter()
                            .position(|t| c["asset_id"].as_str() == Some(t))
                        else {
                            continue;
                        };
                        if src < self.books[i].source_ms {
                            continue;
                        }
                        if self.pending_since[i] > 0 {
                            continue;
                        }
                        let buy = match c["side"].as_str() {
                            Some("BUY") => true,
                            Some("SELL") => false,
                            _ => anyhow::bail!("invalid book side"),
                        };
                        self.books[i].delta(decimal(&c["price"])?, quantity(&c["size"])?, buy)?;
                        touched[i] = true;
                        if !c["best_bid"].is_null() && !c["best_ask"].is_null() {
                            hints[i] = Some((decimal(&c["best_bid"])?, decimal(&c["best_ask"])?));
                        }
                    }
                    if !touched.iter().any(|t| *t) {
                        return Ok(None);
                    }
                    for i in 0..2 {
                        if touched[i] {
                            let b = &mut self.books[i];
                            if b.validate().is_err() {
                                self.pending_since[i] = mono;
                            }
                            let bb = b.bbo();
                            if let Some((bid, ask)) = hints[i]
                                && (bb.bid != bid
                                    || (bb.ask != ask && !(b.asks.is_empty() && ask == UNIT)))
                            {
                                b.ready = false;
                                self.pending_since[i] = mono;
                            }
                            b.source_ms = src;
                            b.recv_ns = recv;
                            b.mono_ns = mono;
                        }
                    }
                }
            }
        }
        Ok(Some(self.frame()))
    }
}

pub async fn discover(
    client: &reqwest::Client,
    venue: Venue,
    start: u64,
    key: &str,
) -> Result<Market> {
    let slug = format!("btc-updown-5m-{start}");
    let (raw, id, tokens, tick, min_size, fee, neg, yield_bearing) = match venue {
        Venue::Predict => {
            crate::read_budget::acquire().await;
            let v: Value = client
                .get(format!("https://api.predict.fun/v1/categories/{slug}"))
                .header("x-api-key", key)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let data = &v["data"];
            ensure!(data["slug"] == slug, "Predict slug mismatch");
            ensure!(
                iso_seconds(&data["startsAt"])? == start
                    && iso_seconds(&data["endsAt"])? == start + 300,
                "Predict window mismatch"
            );
            let markets = data["markets"]
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("no Predict markets"))?;
            ensure!(markets.len() == 1, "ambiguous Predict market");
            let m = &markets[0];
            let mut t = [String::new(), String::new()];
            for o in m["outcomes"]
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("outcomes missing"))?
            {
                let i = match o["indexSet"].as_u64() {
                    Some(1) => 0,
                    Some(2) => 1,
                    _ => anyhow::bail!("unknown Predict indexSet"),
                };
                t[i] = o["onChainId"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| o["onChainId"].to_string());
            }
            let id = m["id"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| m["id"].to_string());
            let fee = m["feeRateBps"]
                .as_u64()
                .ok_or_else(|| anyhow::anyhow!("missing Predict fee"))?
                * UNIT
                / 10_000;
            (
                data.clone(),
                id,
                t,
                10_000_000,
                10_000_000,
                fee,
                m["isNegRisk"].as_bool().unwrap_or(false),
                m["isYieldBearing"].as_bool().unwrap_or(false),
            )
        }
        Venue::Poly => {
            let m: Value = client
                .get(format!(
                    "https://gamma-api.polymarket.com/markets/slug/{slug}"
                ))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            ensure!(m["slug"] == slug, "Poly slug mismatch");
            let begin = m
                .get("eventStartTime")
                .filter(|v| !v.is_null())
                .unwrap_or(&m["events"][0]["startTime"]);
            ensure!(
                iso_seconds(begin)? == start && iso_seconds(&m["endDate"])? == start + 300,
                "Poly window mismatch"
            );
            let names: Vec<String> = crate::reconcile::json_list(&m["outcomes"])?;
            let ids: Vec<String> = crate::reconcile::json_list(&m["clobTokenIds"])?;
            ensure!(names.len() == 2 && ids.len() == 2, "invalid Poly outcomes");
            let mut t = [String::new(), String::new()];
            for (n, id) in names.iter().zip(ids) {
                let i = match n.to_lowercase().as_str() {
                    "up" | "yes" => 0,
                    "down" | "no" => 1,
                    _ => anyhow::bail!("unknown Poly name"),
                };
                t[i] = id;
            }
            let book: Value = client
                .get("https://clob.polymarket.com/book")
                .query(&[("token_id", &t[0])])
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let tick = decimal(&book["tick_size"])?;
            let size = decimal(&book["min_order_size"])?;
            // Missing fee information is acceptable for collection, never for live preflight.
            let fee = m["feeSchedule"]
                .get("rate")
                .map(decimal)
                .transpose()?
                .unwrap_or(70_000_000);
            (
                m.clone(),
                m["id"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| m["id"].to_string()),
                t,
                tick,
                size,
                fee,
                m["negRisk"].as_bool().unwrap_or(false),
                false,
            )
        }
    };
    // UTC slug mapping is checked against explicit metadata where supplied in preflight.
    let m = Market {
        venue,
        slug,
        market_id: id,
        window: start,
        end: start + 300,
        tokens,
        raw,
        tick: Fixed(tick),
        min_size: Fixed(min_size),
        min_cash: Fixed(if venue == Venue::Predict { UNIT } else { 0 }),
        size_step: Fixed(10_000_000),
        fee_rate: Fixed(fee),
        neg_risk: neg,
        yield_bearing,
        trading_verified: false,
    };
    m.validate()?;
    Ok(m)
}
fn iso_seconds(v: &Value) -> Result<u64> {
    let t = chrono::DateTime::parse_from_rfc3339(
        v.as_str()
            .ok_or_else(|| anyhow::anyhow!("missing window time"))?,
    )?
    .timestamp();
    ensure!(t >= 0, "negative window");
    Ok(t as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn snapshot_delta_and_cross() {
        let mut b = Book::default();
        assert!(b.delta(400_000_000, UNIT, true).is_err());
        b.snapshot(&json!([["0.4", "5"]]), &json!([["0.5", "5"]]), 10, 20, 30)
            .unwrap();
        assert!(!b.snapshot(&json!([]), &json!([]), 9, 21, 31).unwrap());
        assert_eq!(b.bbo().bid_size, FIVE);
        assert!(
            b.snapshot(&json!([["0.6", "5"]]), &json!([["0.5", "5"]]), 11, 22, 32)
                .is_err()
        );
    }
    #[test]
    fn reject_negative() {
        assert!(Book::levels(&json!([["0.5", "-1"]])).is_err());
    }
}
