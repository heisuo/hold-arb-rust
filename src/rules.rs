//! Cold, evidence-backed rule refresh. No defaults can set trading_verified.
//! Predict does not expose an exchange minimum cash/quantity here: these remain
//! explicit LOCAL entry policies (1 collateral unit, 0.01 share step), not API facts.
use crate::{market, types::*};
use anyhow::{Result, ensure};
use serde_json::{Value, json};

pub fn same_identity(a: &Market, b: &Market) -> bool {
    a.venue == b.venue
        && a.window == b.window
        && a.end == b.end
        && a.market_id == b.market_id
        && a.tokens == b.tokens
        && a.neg_risk == b.neg_risk
        && a.yield_bearing == b.yield_bearing
}
pub fn same_rules(a: &Market, b: &Market) -> bool {
    same_identity(a, b)
        && a.tick == b.tick
        && a.size_step == b.size_step
        && a.min_cash == b.min_cash
        && a.min_size == b.min_size
        && a.fee_rate == b.fee_rate
        && a.trading_verified == b.trading_verified
}
pub fn verify_predict(mut m: Market) -> Result<Market> {
    ensure!(m.venue == Venue::Predict, "wrong venue");
    let r = &m.raw["markets"][0];
    ensure!(
        r["tradingStatus"] == "OPEN" && r["status"] == "REGISTERED",
        "Predict market not open"
    );
    ensure!(
        r["marketVariant"] == "CRYPTO_UP_DOWN",
        "unexpected Predict variant"
    );
    ensure!(
        r["variantData"]["priceFeedSymbol"] == "BTCUSDT",
        "not BTC market"
    );
    let precision = r["decimalPrecision"]
        .as_u64()
        .ok_or_else(|| anyhow::anyhow!("missing Predict price precision"))?;
    ensure!(
        (1..=6).contains(&precision),
        "unsupported Predict precision"
    );
    m.tick = Fixed(10u64.pow(9 - precision as u32));
    let fee = r["feeRateBps"]
        .as_u64()
        .ok_or_else(|| anyhow::anyhow!("missing Predict fee"))?;
    ensure!(fee <= 10000, "invalid Predict fee");
    m.fee_rate = Fixed(fee * UNIT / 10000);
    ensure!(
        r["isNegRisk"].as_bool() == Some(m.neg_risk)
            && r["isYieldBearing"].as_bool() == Some(m.yield_bearing),
        "Predict exchange flags absent/mismatch"
    );
    let outcomes = r["outcomes"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("missing Predict outcomes"))?;
    ensure!(outcomes.len() == 2, "unexpected Predict outcome count");
    for (i, name) in ["up", "down"].iter().enumerate() {
        let o = outcomes
            .iter()
            .find(|o| o["indexSet"].as_u64() == Some((i + 1) as u64))
            .ok_or_else(|| anyhow::anyhow!("missing outcome"))?;
        ensure!(
            o["name"]
                .as_str()
                .is_some_and(|s| s.eq_ignore_ascii_case(name)),
            "Predict outcome direction mismatch"
        );
        ensure!(
            o["onChainId"].as_str() == Some(&m.tokens[i]),
            "Predict token mismatch"
        );
    }
    m.trading_verified = true;
    m.raw["local_rule_evidence"] = json!({"checked_utc_ns":utc_ns(),"tick_source":"decimalPrecision","fee_source":"feeRateBps","minimum_cash_source":"local_entry_policy_NOT_exchange_minimum","share_step_source":"local_order_precision","exchange_minimum_cash_verified":false});
    m.validate()?;
    Ok(m)
}
pub fn verify_poly(mut m: Market, clob: &Value, books: &[Value; 2]) -> Result<Market> {
    ensure!(m.venue == Venue::Poly, "wrong venue");
    ensure!(
        m.raw["active"] == true && m.raw["closed"] == false && m.raw["acceptingOrders"] == true,
        "Gamma market not open"
    );
    ensure!(clob["ao"] == true, "CLOB market not open");
    ensure!(clob["c"] == m.raw["conditionId"], "Poly condition mismatch");
    ensure!(
        clob["nr"].as_bool().unwrap_or(false) == m.neg_risk,
        "Poly exchange flag mismatch"
    );
    let tokens = clob["t"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("CLOB tokens missing"))?;
    ensure!(tokens.len() == 2, "CLOB token count mismatch");
    for (i, book) in books.iter().enumerate() {
        let name = if i == 0 { "up" } else { "down" };
        ensure!(
            tokens.iter().any(|t| t["t"] == m.tokens[i]
                && t["o"]
                    .as_str()
                    .is_some_and(|s| s.eq_ignore_ascii_case(name))),
            "Poly outcome mapping mismatch"
        );
        ensure!(
            book["asset_id"] == m.tokens[i] && book["market"] == clob["c"],
            "Poly book identity mismatch"
        );
        ensure!(
            book["neg_risk"].as_bool() == Some(m.neg_risk),
            "book exchange flag mismatch"
        );
    }
    let tick = decimal(&clob["mts"])?;
    let size = decimal(&clob["mos"])?;
    ensure!(
        books
            .iter()
            .all(|b| decimal(&b["tick_size"]).is_ok_and(|n| n == tick)
                && decimal(&b["min_order_size"]).is_ok_and(|n| n == size)),
        "Poly book rules disagree"
    );
    // Fee used for reservation is a conservative coefficient. Actual fees come
    // exclusively from confirmed account fills/receipts, never this estimate.
    let fee = decimal(&clob["fd"]["r"])?;
    ensure!(
        clob["fd"]["e"].as_u64().is_some_and(|e| e >= 1),
        "unsupported Poly fee exponent"
    );
    ensure!(
        m.raw["feesEnabled"] == true || (m.raw["feesEnabled"] == false && fee == 0),
        "fee flag mismatch"
    );
    if m.raw["feesEnabled"] == true {
        ensure!(
            decimal(&m.raw["feeSchedule"]["rate"])? == fee,
            "Gamma/CLOB fee disagreement"
        );
    }
    ensure!(fee <= UNIT, "unsupported Poly fee");
    m.tick = Fixed(tick);
    m.min_size = Fixed(size);
    m.fee_rate = Fixed(fee);
    m.trading_verified = true;
    m.raw["local_rule_evidence"] = json!({"checked_utc_ns":utc_ns(),"tick_minimum_source":"both CLOB books + CLOB market","fee_reserve_source":"CLOB fd.r cross-checked with Gamma feeSchedule.rate","actual_fee_source":"confirmed attributed fills","clob":clob});
    m.validate()?;
    Ok(m)
}
pub async fn refresh(client: &reqwest::Client, original: &Market, key: &str) -> Result<Market> {
    let m = market::discover(client, original.venue, original.window, key).await?;
    ensure!(
        same_identity(original, &m),
        "collector and trading market identity changed"
    );
    if m.venue == Venue::Predict {
        return verify_predict(m);
    }
    let condition = m.raw["conditionId"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("condition missing"))?;
    ensure!(
        condition.len() == 66
            && condition.starts_with("0x")
            && condition[2..].bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid condition id"
    );
    let get = |url: String| async move {
        Ok::<Value, anyhow::Error>(
            client
                .get(url)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?,
        )
    };
    let (clob, a, b) = tokio::try_join!(
        get(format!(
            "https://clob.polymarket.com/clob-markets/{condition}"
        )),
        get(format!(
            "https://clob.polymarket.com/book?token_id={}",
            m.tokens[0]
        )),
        get(format!(
            "https://clob.polymarket.com/book?token_id={}",
            m.tokens[1]
        ))
    )?;
    verify_poly(m, &clob, &[a, b])
}
