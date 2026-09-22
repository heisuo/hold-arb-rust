//! Strict, hash-directed REST recovery. Empty pages, 404, transport errors and
//! unfamiliar states never produce a terminal zero-fill observation.
use crate::{coordinator::Fact, reconcile::Status, types::*, venues::Transport};
use anyhow::{Result, ensure};
use serde_json::Value;

pub struct ExpectedOrder<'a> {
    pub hash: &'a str,
    pub account: &'a str,
    pub token: &'a str,
    pub sell: bool,
    pub requested: u64,
    pub cash_budget: Option<u64>,
}
pub fn parse(venue: Venue, v: &Value, e: &ExpectedOrder<'_>) -> Result<Fact> {
    let (hash, account, token, sell, amount, filled, status) = match venue {
        Venue::Predict => {
            ensure!(v["success"] == true, "Predict recovery unsuccessful");
            let d = &v["data"];
            let o = &d["order"];
            let side = o["side"]
                .as_u64()
                .ok_or_else(|| anyhow::anyhow!("missing side"))?;
            ensure!(side <= 1, "unknown order side");
            (
                &o["hash"],
                &o["maker"],
                &o["tokenId"],
                side == 1,
                &d["amount"],
                &d["amountFilled"],
                &d["status"],
            )
        }
        Venue::Poly => {
            let side = v["side"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("missing side"))?;
            ensure!(["BUY", "SELL"].contains(&side), "unknown order side");
            (
                &v["id"],
                &v["maker_address"],
                &v["asset_id"],
                side == "SELL",
                &v["original_size"],
                &v["size_matched"],
                &v["status"],
            )
        }
    };
    ensure!(
        hash.as_str()
            .is_some_and(|h| h.eq_ignore_ascii_case(e.hash)),
        "order hash mismatch"
    );
    ensure!(
        account
            .as_str()
            .is_some_and(|a| a.eq_ignore_ascii_case(e.account)),
        "order account mismatch"
    );
    ensure!(
        token.as_str() == Some(e.token) && sell == e.sell,
        "order asset or side mismatch"
    );
    // Predict REST uses wei (verified against the user's historical order),
    // while Poly REST uses decimal shares. Never infer units by magnitude.
    let quantity = |v: &Value| -> Result<u64> {
        if venue == Venue::Predict {
            let n = crate::exact::Atoms::parse_wei(
                v.as_str()
                    .ok_or_else(|| anyhow::anyhow!("missing Predict wei"))?,
            )?;
            ensure!(
                e.cash_budget.is_some() || n.0 % crate::exact::NANO == 0,
                "cumulative fill finer than status representation; retain UNKNOWN"
            );
            n.floor()
        } else {
            decimal(v)
        }
    };
    ensure!(
        quantity(amount)? == e.requested,
        "order requested quantity mismatch or unsupported units"
    );
    let total = quantity(filled)?;
    ensure!(
        e.cash_budget.is_some() || total <= e.requested,
        "reported overfill"
    );
    let s = match (venue, status.as_str()) {
        (Venue::Predict, Some("OPEN")) => Status::Accepted,
        (Venue::Predict, Some("FILLED")) => Status::Filled,
        (Venue::Predict, Some("EXPIRED")) => Status::Expired,
        (Venue::Predict, Some("CANCELLED")) => Status::Cancelled,
        // INVALIDATED does not prove absence of an earlier settlement.
        (Venue::Predict, Some("INVALIDATED")) => Status::Unknown,
        (Venue::Poly, Some("LIVE")) => Status::Accepted,
        (Venue::Poly, Some("MATCHED")) => Status::Matched,
        (Venue::Poly, Some("CANCELED" | "CANCELLED")) => Status::Cancelled,
        (Venue::Poly, Some("EXPIRED")) => Status::Expired,
        _ => Status::Unknown,
    };
    ensure!(
        s != Status::Filled
            || if e.cash_budget.is_some() {
                total > 0
            } else {
                total == e.requested
            },
        "inconsistent filled status"
    );
    Ok(Fact::Status {
        hash: e.hash.into(),
        status: s,
        filled: Some(total),
    })
}
pub async fn query(t: &Transport, e: &ExpectedOrder<'_>) -> Result<Fact> {
    parse(t.venue, &t.query_order(e.hash).await?, e)
}

/// When an ended market's order lookup returns null, consumption of the entire
/// signed maker budget is an independent on-chain proof of cash BUY completion.
pub fn confirmed_cash_spent(e: &ExpectedOrder<'_>, facts: &[Fact]) -> Result<Option<Fact>> {
    let Some(budget) = e.cash_budget.filter(|_| !e.sell) else {
        return Ok(None);
    };
    let mut state = crate::reconcile::LegState::new(e.hash.into(), e.requested);
    state.cash_budget = Some(budget);
    for fact in facts {
        if let Fact::Fill(fill) = fact {
            state.fill(fill.clone())?;
        }
    }
    let principal: u128 = state
        .fills
        .iter()
        .map(|f| {
            let x = f.exact_amounts();
            x.cash_debit.0 - x.fee_cash.0
        })
        .sum();
    if principal == budget as u128 * crate::exact::NANO
        && state.gross() > 0
        && state.fills.iter().all(|f| f.confirmed)
    {
        Ok(Some(Fact::Status {
            hash: e.hash.into(),
            status: Status::Filled,
            filled: Some(state.gross()),
        }))
    } else {
        Ok(None)
    }
}

/// Upgrade MATCHED only after all REST-attributed shares are confirmed on chain.
/// A cash FOK fills its budget rather than its reference share count.
pub fn confirmed_poly_status(
    order: &Value,
    e: &ExpectedOrder<'_>,
    facts: &[Fact],
) -> Result<Option<Fact>> {
    let rest = parse(Venue::Poly, order, e)?;
    let mut state = crate::reconcile::LegState::new(e.hash.into(), e.requested);
    state.cash_budget = e.cash_budget;
    for fact in facts {
        if let Fact::Fill(fill) = fact {
            state.fill(fill.clone())?;
        }
    }
    let gross = state.gross();
    if matches!(rest, Fact::Status { status: Status::Matched, filled: Some(n), .. } if n > 0 && n == gross)
        && state.fills.iter().all(|f| f.confirmed)
        && (e.cash_budget.is_some() || gross == e.requested || order["order_type"] == "FAK")
    {
        Ok(Some(Fact::Status {
            hash: e.hash.into(),
            status: if e.cash_budget.is_some() || gross == e.requested {
                Status::Filled
            } else {
                Status::Cancelled
            },
            filled: Some(gross),
        }))
    } else {
        Ok(None)
    }
}

/// Predict's settled match endpoint reports per-order net fees including rebates.
/// These fields must not be replaced with the nominal fee in OrderFilled logs.
/// Our MARKET orders are takers. A maker match is deliberately not inferred here.
pub fn predict_taker_fill(
    v: &Value,
    e: &ExpectedOrder<'_>,
    observed: u64,
) -> Result<Option<crate::reconcile::Fill>> {
    predict_taker_fill_proven(v, e, observed, None)
}

/// Canonical receipt supplies exact principal; REST retains actual rebated fees.
pub fn predict_taker_fill_proven(
    v: &Value,
    e: &ExpectedOrder<'_>,
    observed: u64,
    proof: Option<(&Value, &crate::chain_watch::Anchor, &str)>,
) -> Result<Option<crate::reconcile::Fill>> {
    let t = &v["taker"];
    if !t["hash"]
        .as_str()
        .is_some_and(|h| h.eq_ignore_ascii_case(e.hash))
    {
        return Ok(None);
    }
    ensure!(
        t["signer"]
            .as_str()
            .is_some_and(|a| a.eq_ignore_ascii_case(e.account)),
        "match wallet mismatch"
    );
    ensure!(
        t["outcome"]["onChainId"].as_str() == Some(e.token),
        "match token mismatch"
    );
    let sell = match t["quoteType"].as_str() {
        Some("Ask") => true,
        Some("Bid") => false,
        _ => anyhow::bail!("unknown match side"),
    };
    ensure!(sell == e.sell, "match side mismatch");
    use crate::exact::{Atoms, ExactFill};
    let raw = |v: &Value| {
        Atoms::parse_wei(
            v.as_str()
                .ok_or_else(|| anyhow::anyhow!("missing match amount"))?,
        )
    };
    let gross = raw(&v["amountFilled"])?;
    let price = raw(&v["priceExecuted"])?;
    ensure!(
        gross.0 > 0
            && (e.cash_budget.is_some() || gross.0 <= Atoms::from_nano(e.requested).0)
            && price.0 <= 1_000_000_000_000_000_000,
        "invalid match size/price"
    );
    let product = gross
        .0
        .checked_mul(price.0)
        .ok_or_else(|| anyhow::anyhow!("match amount overflow"))?;
    let value = if let Some((receipt, anchor, exchange)) = proof {
        ensure!(
            v["transactionHash"]
                .as_str()
                .is_some_and(|tx| tx.eq_ignore_ascii_case(&anchor.transaction)),
            "match transaction differs from receipt"
        );
        crate::predict_receipts::principal(receipt, anchor, exchange, e, gross.0)?
    } else {
        ensure!(
            product % 1_000_000_000_000_000_000 == 0,
            "match value rounding requires receipt allocation"
        );
        product / 1_000_000_000_000_000_000
    };
    ensure!(
        e.cash_budget.is_none_or(|b| value <= Atoms::from_nano(b).0),
        "match exceeds signed cash budget"
    );
    let fee = raw(&t["fee"]["amount"])?;
    let (fee_shares, fee_cash) = match t["fee"]["type"].as_str() {
        Some("SHARES") => (fee.0, 0),
        Some("COLLATERAL") => (0, fee.0),
        _ => anyhow::bail!("fee information absent"),
    };
    ensure!(
        !sell || (fee_shares == 0 && fee_cash <= value),
        "invalid sell fee"
    );
    let exact = ExactFill {
        gross,
        fee_shares: Atoms(fee_shares),
        cash_debit: Atoms(if sell {
            0
        } else {
            value
                .checked_add(fee_cash)
                .ok_or_else(|| anyhow::anyhow!("cash overflow"))?
        }),
        cash_credit: Atoms(if sell { value - fee_cash } else { 0 }),
        fee_cash: Atoms(fee_cash),
    };
    exact.validate()?;
    let id = v["settlementId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow::anyhow!("missing settlement id; cannot deduplicate WS and REST"))?;
    let tx = v["transactionHash"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("unsettled match"))?;
    ensure!(
        tx.len() == 66 && tx.starts_with("0x") && tx[2..].bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid transaction hash"
    );
    Ok(Some(crate::reconcile::Fill {
        anchor: proof.map(|(_, a, _)| Box::new(a.clone())),
        order_hash: e.hash.into(),
        trade_id: id.into(),
        log_index: 0,
        gross: gross.floor()?,
        fee_shares: gross.floor()? - exact.net().floor()?,
        cash_debit: exact.cash_debit.ceil()?,
        cash_credit: exact.cash_credit.floor()?,
        fee_cash: exact.fee_cash.ceil()?,
        exact: Some(exact),
        confirmed: true,
        observed_ns: observed,
    }))
}

/// Bounded, cursor-checked recovery for one known order. The caller budgets these
/// requests separately from sending; an incomplete page sequence returns an error.
pub async fn predict_matches(
    t: &Transport,
    e: &ExpectedOrder<'_>,
    market: &Market,
) -> Result<Vec<Fact>> {
    ensure!(t.venue == Venue::Predict, "Predict transport required");
    let mut cursor = String::new();
    let mut seen = std::collections::HashSet::new();
    let mut facts = Vec::new();
    let mut rpc = None;
    let mut anchors = std::collections::HashMap::new();
    for _ in 0..16 {
        let mut q = vec![
            ("first", "100".into()),
            ("marketId", market.market_id.clone()),
            ("signerAddress", e.account.into()),
        ];
        if !cursor.is_empty() {
            q.push(("after", cursor.clone()));
        }
        let page = t.read_account("/v1/orders/matches", &q).await?;
        ensure!(page["success"] == true, "match recovery failed");
        let rows = page["data"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("missing match page"))?;
        for row in rows {
            if row["taker"]["hash"]
                .as_str()
                .is_some_and(|h| h.eq_ignore_ascii_case(e.hash))
            {
                let tx = row["transactionHash"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("missing settlement transaction"))?;
                if !anchors.contains_key(tx) {
                    if rpc.is_none() {
                        rpc = Some(crate::account_checks::Rpc::new(Venue::Predict).await?);
                    }
                    anchors.insert(
                        tx.to_owned(),
                        crate::chain_watch::anchored_receipt(
                            rpc.as_ref().unwrap(),
                            Venue::Predict,
                            tx,
                        )
                        .await?,
                    );
                }
                let (anchor, receipt) = anchors.get(tx).expect("inserted receipt");
                if let Some(f) = predict_taker_fill_proven(
                    row,
                    e,
                    utc_ns(),
                    Some((
                        receipt,
                        anchor,
                        crate::venues::predict_exchange(market.neg_risk, market.yield_bearing),
                    )),
                )? {
                    facts.push(Fact::Fill(f));
                }
            }
            if row["makers"].as_array().is_some_and(|a| {
                a.iter().any(|m| {
                    m["hash"]
                        .as_str()
                        .is_some_and(|h| h.eq_ignore_ascii_case(e.hash))
                })
            }) {
                anyhow::bail!("unexpected maker order; recovery allocation required");
            }
        }
        let next = page["cursor"].as_str().unwrap_or("");
        if next.is_empty() {
            return Ok(facts);
        }
        ensure!(seen.insert(next.to_owned()), "repeated recovery cursor");
        cursor = next.into();
    }
    anyhow::bail!("match recovery page budget exhausted; not a zero-fill result")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn expected() -> ExpectedOrder<'static> {
        ExpectedOrder {
            hash: "0xabc",
            account: "0xaccount",
            token: "123",
            sell: false,
            requested: FIVE,
            cash_budget: None,
        }
    }
    fn order() -> Value {
        json!({"id":"0xabc","maker_address":"0xaccount","asset_id":"123","side":"BUY","original_size":"5","size_matched":"5","status":"MATCHED"})
    }
    #[test]
    fn matched_http_does_not_become_a_confirmed_fill() {
        assert!(matches!(
            parse(Venue::Poly, &order(), &expected()).unwrap(),
            Fact::Status {
                status: Status::Matched,
                ..
            }
        ));
    }
    #[test]
    fn empty_wrong_wallet_and_wrong_units_are_rejected() {
        assert!(parse(Venue::Poly, &Value::Null, &expected()).is_err());
        let mut v = order();
        v["maker_address"] = json!("another");
        assert!(parse(Venue::Poly, &v, &expected()).is_err());
        let v = json!({"success":true,"data":{"order":{"hash":"0xabc","maker":"0xaccount","tokenId":"123","side":0},"amount":"5","amountFilled":"0","status":"CANCELLED"}});
        assert!(parse(Venue::Predict, &v, &expected()).is_err());
    }
    #[test]
    fn cancellation_carries_known_quantity_instead_of_assuming_zero() {
        let mut v = order();
        v["status"] = json!("CANCELED");
        v["size_matched"] = json!("2");
        assert!(matches!(
            parse(Venue::Poly, &v, &expected()).unwrap(),
            Fact::Status {
                status: Status::Cancelled,
                filled: Some(2_000_000_000),
                ..
            }
        ));
        v.as_object_mut().unwrap().remove("size_matched");
        assert!(parse(Venue::Poly, &v, &expected()).is_err());
    }
}
