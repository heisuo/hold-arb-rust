//! Exact principal allocation from Predict's OrderFilled event (official SDK ABI).
//! Fees remain the match API's actual post-rebate fees, not the event's nominal fee.
use crate::{chain_watch::Anchor, order_recovery::ExpectedOrder, types::Venue};
use alloy::primitives::{Address, B256, U256, keccak256};
use anyhow::{Result, ensure};
use serde_json::Value;
use std::collections::HashSet;

pub fn principal(
    receipt: &Value,
    anchor: &Anchor,
    exchange: &str,
    expected: &ExpectedOrder<'_>,
    gross: u128,
) -> Result<u128> {
    let text = |v: &Value, key: &str| -> Result<String> {
        Ok(v[key]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("receipt field absent: {key}"))?
            .to_owned())
    };
    let uint = |v: &Value, key: &str| -> Result<u64> {
        Ok(u64::from_str_radix(
            text(v, key)?.trim_start_matches("0x"),
            16,
        )?)
    };
    ensure!(
        anchor.venue == Venue::Predict && receipt["status"] == "0x1",
        "invalid Predict receipt"
    );
    let tx = anchor.transaction.parse::<B256>()?;
    let block = anchor.block_hash.parse::<B256>()?;
    ensure!(
        text(receipt, "transactionHash")?.parse::<B256>()? == tx
            && text(receipt, "blockHash")?.parse::<B256>()? == block
            && uint(receipt, "blockNumber")? == anchor.block,
        "receipt anchor mismatch"
    );
    let exchange = exchange.parse::<Address>()?;
    ensure!(
        [(false, false), (true, false), (false, true), (true, true)]
            .iter()
            .any(|&(n, y)| crate::venues::predict_exchange(n, y)
                .parse::<Address>()
                .ok()
                == Some(exchange)),
        "untrusted Predict exchange"
    );
    let hash = expected.hash.parse::<B256>()?;
    let account = expected.account.parse::<Address>()?;
    let token = expected.token.parse::<U256>()?;
    let topic =
        keccak256("OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)");
    let mut indices = HashSet::new();
    let mut shares = 0u128;
    let mut cash = 0u128;
    for log in receipt["logs"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("receipt logs absent"))?
    {
        let Some(topics) = log["topics"].as_array() else {
            continue;
        };
        let topic_at = |i: usize| {
            topics
                .get(i)
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<B256>().ok())
        };
        if topic_at(0) != Some(topic) || topic_at(1) != Some(hash) {
            continue;
        }
        ensure!(
            topics.len() == 4 && log["removed"] != true,
            "invalid or removed Predict fill"
        );
        ensure!(
            text(log, "address")?.parse::<Address>()? == exchange,
            "Predict fill exchange mismatch"
        );
        ensure!(
            text(log, "transactionHash")?.parse::<B256>()? == tx
                && text(log, "blockHash")?.parse::<B256>()? == block
                && uint(log, "blockNumber")? == anchor.block,
            "Predict fill anchor mismatch"
        );
        let maker = topic_at(2).ok_or_else(|| anyhow::anyhow!("missing fill maker"))?;
        ensure!(
            maker.as_slice()[..12] == [0; 12]
                && Address::from_slice(&maker.as_slice()[12..]) == account,
            "Predict fill account mismatch"
        );
        ensure!(
            indices.insert(uint(log, "logIndex")?),
            "duplicate Predict fill log"
        );
        let raw = hex::decode(text(log, "data")?.trim_start_matches("0x"))?;
        ensure!(raw.len() == 160, "invalid Predict fill data length");
        let word = |i: usize| U256::from_be_slice(&raw[i * 32..(i + 1) * 32]);
        let (asset_in, asset_out) = if expected.sell {
            (token, U256::ZERO)
        } else {
            (U256::ZERO, token)
        };
        ensure!(
            word(0) == asset_in && word(1) == asset_out,
            "Predict fill token/side mismatch"
        );
        let (q, c): (u128, u128) = if expected.sell {
            (word(2).try_into()?, word(3).try_into()?)
        } else {
            (word(3).try_into()?, word(2).try_into()?)
        };
        shares = shares
            .checked_add(q)
            .ok_or_else(|| anyhow::anyhow!("fill shares overflow"))?;
        cash = cash
            .checked_add(c)
            .ok_or_else(|| anyhow::anyhow!("fill cash overflow"))?;
    }
    // Do not allocate another match's receipt amount to this settlement ID.
    ensure!(
        !indices.is_empty() && shares == gross && gross > 0,
        "Predict receipt/match quantity mismatch"
    );
    Ok(cash)
}
