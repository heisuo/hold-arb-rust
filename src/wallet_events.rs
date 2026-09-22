//! Predict authenticated WS facts: orderHash comes from the wallet event, not a price match.
use crate::{
    coordinator::Fact,
    reconcile::{Fill, Status},
    types::*,
};
use anyhow::{Result, ensure};
use serde_json::Value;
fn wei(v: &Value) -> Result<crate::exact::Atoms> {
    let n = v
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing wei amount"))?
        .parse::<u128>()?;
    Ok(crate::exact::Atoms(n))
}
pub fn predict(e: &Value, account: &str, observed: u64) -> Result<Vec<Fact>> {
    ensure!(
        e["walletAddress"]
            .as_str()
            .is_some_and(|a| a.eq_ignore_ascii_case(account)),
        "wallet event account mismatch"
    );
    let hash = e["orderHash"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("wallet event missing hash"))?
        .to_owned();
    ensure!(
        hash.starts_with("0x") && hash.len() == 66,
        "invalid order hash"
    );
    let d = &e["details"];
    let filled = d.get("quantityFilled").map(decimal).transpose()?;
    let kind = e["type"].as_str().unwrap_or("");
    let mut out = Vec::new();
    let status = match kind {
        "orderAccepted" => Some(Status::Accepted),
        // A missing cumulative amount is not proof that nothing executed.
        "orderNotAccepted" => Some(if filled == Some(0) {
            Status::Rejected
        } else {
            Status::Unknown
        }),
        "orderExpired" => Some(Status::Expired),
        "orderCancelled" => Some(Status::Cancelled),
        "orderTransactionSubmitted" => Some(Status::Matched),
        "orderTransactionFailed" => Some(Status::Unknown),
        _ => None,
    };
    if let Some(status) = status {
        out.push(Fact::Status {
            hash,
            status,
            filled,
        });
        return Ok(out);
    }
    if kind != "orderTransactionSuccess" {
        return Ok(out);
    }
    let f = e
        .get("fill")
        .or_else(|| d.get("fill"))
        .ok_or_else(|| anyhow::anyhow!("settlement fill missing"))?;
    let fee = e
        .get("fee")
        .or_else(|| d.get("fee"))
        .ok_or_else(|| anyhow::anyhow!("fee not supplied; do not infer zero"))?;
    let gross = wei(&f["executedSizeWei"])?;
    let value = wei(&f["executedValueWei"])?;
    let amount = wei(&fee["amountWei"])?;
    let (fee_cash, fee_shares) = match fee["type"].as_str() {
        Some("COLLATERAL") => (amount.0, 0),
        Some("SHARES") => (0, amount.0),
        _ => anyhow::bail!("unknown fee type"),
    };
    let buy = match d["quoteType"].as_str() {
        Some("BID") => true,
        Some("ASK") => false,
        _ => anyhow::bail!("unknown wallet quote side"),
    };
    ensure!(
        fee_shares <= gross.0 && (!buy || value.0.checked_add(fee_cash).is_some()),
        "invalid fee arithmetic"
    );
    if !buy {
        ensure!(
            fee_cash <= value.0 && fee_shares == 0,
            "unsupported sell share fee"
        );
    }
    let id = e["settlementId"]
        .as_str()
        .or_else(|| d["settlementId"].as_str())
        .ok_or_else(|| anyhow::anyhow!("missing settlement identity"))?;
    use crate::exact::{Atoms, ExactFill};
    let exact = ExactFill {
        gross,
        fee_shares: Atoms(fee_shares),
        cash_debit: Atoms(if buy { value.0 + fee_cash } else { 0 }),
        cash_credit: Atoms(if buy { 0 } else { value.0 - fee_cash }),
        fee_cash: Atoms(fee_cash),
    };
    exact.validate()?;
    out.push(Fact::Fill(Fill {
        anchor: None,
        order_hash: hash.clone(),
        trade_id: id.to_owned(),
        log_index: 0,
        gross: gross.floor()?,
        fee_shares: gross.floor()? - exact.net().floor()?,
        cash_debit: exact.cash_debit.ceil()?,
        cash_credit: exact.cash_credit.floor()?,
        fee_cash: exact.fee_cash.ceil()?,
        exact: Some(exact),
        confirmed: true,
        observed_ns: observed,
    }));
    if let (Some(total), Some(requested)) = (filled, d.get("quantity").map(decimal).transpose()?)
        && total == requested
    {
        out.push(Fact::Status {
            hash,
            status: Status::Filled,
            filled: Some(total),
        });
    }
    Ok(out)
}

/// Diagnostic-only projection. Never retain JWT envelopes, orders or signatures.
pub fn failure_detail(e: &Value) -> Option<Value> {
    let kind = e["type"].as_str()?;
    if !matches!(
        kind,
        "orderNotAccepted" | "orderCancelled" | "orderExpired" | "orderTransactionFailed"
    ) {
        return None;
    }
    let mut detail = serde_json::Map::new();
    for key in [
        "reason",
        "reasonCode",
        "failureReason",
        "cancellationReason",
        "error",
        "errorCode",
        "code",
        "message",
        "status",
        "quantityFilled",
        "quoteType",
    ] {
        for (prefix, source) in [("event", e), ("details", &e["details"])] {
            if let Some(v) = source.get(key) {
                // Only scalars; arbitrary nested objects may contain credentials.
                let value = match v {
                    Value::String(s) => Value::String(s.chars().take(2048).collect()),
                    Value::Number(_) | Value::Bool(_) | Value::Null => v.clone(),
                    _ => continue,
                };
                detail.insert(format!("{prefix}_{key}"), value);
            }
        }
    }
    Some(serde_json::json!({"order_hash":e["orderHash"],"event_type":kind,"reason_fields":detail}))
}
#[cfg(test)]
mod tests {
    use super::*;
    fn event() -> Value {
        serde_json::json!({"type":"orderTransactionSuccess","walletAddress":"0xabc","orderHash":format!("0x{}","1".repeat(64)),"settlementId":"s1","details":{"quantity":"5","quantityFilled":"5","quoteType":"BID"},"fill":{"executedSizeWei":"5000000000000000000","executedValueWei":"2100000000000000000"},"fee":{"amountWei":"90000000000000000","type":"SHARES"}})
    }
    #[test]
    fn shares_fee_attributed_by_hash() {
        let facts = predict(&event(), "0xabc", 1).unwrap();
        if let Fact::Fill(f) = &facts[0] {
            assert_eq!(f.gross - f.fee_shares, 4_910_000_000);
            assert_eq!(f.cash_debit, 2_100_000_000);
        } else {
            panic!("expected fill");
        }
    }
    #[test]
    fn absent_fee_never_assumed_zero() {
        let mut e = event();
        e.as_object_mut().unwrap().remove("fee");
        assert!(predict(&e, "0xabc", 1).is_err());
    }
    #[test]
    fn subnano_share_fee_is_preserved_and_available_shares_floor() {
        let mut e = event();
        e["fee"]["amountWei"] = serde_json::json!("90000000000000001");
        let facts = predict(&e, "0xabc", 1).unwrap();
        let Fact::Fill(f) = &facts[0] else {
            panic!("fill expected")
        };
        assert_eq!(f.gross - f.fee_shares, 4_909_999_999);
        assert_eq!(
            f.exact.as_ref().unwrap().fee_shares.0,
            90_000_000_000_000_001
        );
        let mut l = crate::reconcile::LegState::new(f.order_hash.clone(), FIVE);
        l.fill(f.clone()).unwrap();
        l.observe_status(Status::Filled).unwrap();
        assert!(l.verified_terminal());
        let mut changed = f.clone();
        changed.exact.as_mut().unwrap().fee_shares.0 += 1;
        assert!(l.fill(changed).is_err());
        let serialized = serde_json::to_string(f).unwrap();
        let restored: Fill = serde_json::from_str(&serialized).unwrap();
        assert_eq!(restored.exact, f.exact);
    }
    #[test]
    fn wrong_account_rejected() {
        assert!(predict(&event(), "0xdef", 1).is_err());
    }
}
