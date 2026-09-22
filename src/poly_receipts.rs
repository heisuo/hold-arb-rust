//! V2 receipt attribution. Does not infer fills from prices or balance deltas.
//! The caller supplies a canonical block and a confirmation-depth observation.
use crate::{reconcile::Fill, venues::poly_exchange};
use alloy::primitives::{Address, B256, U256, keccak256};
use anyhow::{Result, ensure};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

pub struct ExpectedOrder {
    pub hash: B256,
    pub account: Address,
    pub token: U256,
    pub sell: bool,
    pub neg_risk: bool,
}

pub struct BlockProof {
    pub number: u64,
    pub canonical_hash: B256,
    pub head: u64,
    pub confirmations: u64,
}

fn text<'a>(v: &'a Value, k: &str) -> Result<&'a str> {
    v[k].as_str()
        .ok_or_else(|| anyhow::anyhow!("receipt field missing: {k}"))
}
fn uint(s: &str) -> Result<u64> {
    Ok(u64::from_str_radix(
        s.strip_prefix("0x")
            .ok_or_else(|| anyhow::anyhow!("invalid RPC hex"))?,
        16,
    )?)
}
fn nano(v: U256) -> Result<u64> {
    let n: u64 = v
        .try_into()
        .map_err(|_| anyhow::anyhow!("receipt amount overflow"))?;
    n.checked_mul(1000)
        .ok_or_else(|| anyhow::anyhow!("nanounit overflow"))
}

/// Returns only expected order hashes. Logs for other wallets are ignored.
/// A duplicate index, changed block, removed log, wrong token/side or exchange fails the batch.
pub fn fills(
    receipt: &Value,
    proof: &BlockProof,
    orders: &[ExpectedOrder],
    observed_ns: u64,
) -> Result<Vec<Fill>> {
    ensure!(
        proof.confirmations > 0
            && proof.head >= proof.number
            && proof.head - proof.number + 1 >= proof.confirmations,
        "insufficient confirmations"
    );
    ensure!(uint(text(receipt, "status")?)? == 1, "reverted receipt");
    ensure!(
        uint(text(receipt, "blockNumber")?)? == proof.number,
        "receipt block number changed"
    );
    ensure!(
        text(receipt, "blockHash")?.parse::<B256>()? == proof.canonical_hash,
        "receipt block is not canonical"
    );
    let tx = text(receipt, "transactionHash")?.parse::<B256>()?;
    let expected: HashMap<_, _> = orders.iter().map(|o| (o.hash, o)).collect();
    ensure!(
        expected.len() == orders.len(),
        "duplicate expected order hash"
    );
    let topic = keccak256(
        "OrderFilled(bytes32,address,address,uint8,uint256,uint256,uint256,uint256,bytes32,bytes32)",
    );
    let logs = receipt["logs"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("receipt logs missing"))?;
    let mut indices = HashSet::new();
    let mut result = Vec::new();
    for l in logs {
        let Some(topics) = l["topics"].as_array() else {
            continue;
        };
        if topics
            .first()
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<B256>().ok())
            != Some(topic)
        {
            continue;
        }
        ensure!(topics.len() == 4, "invalid V2 fill topics");
        let hash = topics[1]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("fill hash missing"))?
            .parse::<B256>()?;
        let Some(o) = expected.get(&hash) else {
            continue;
        };
        ensure!(l["removed"] != true, "removed fill log");
        ensure!(
            text(l, "transactionHash")?.parse::<B256>()? == tx,
            "log transaction mismatch"
        );
        ensure!(
            text(l, "blockHash")?.parse::<B256>()? == proof.canonical_hash,
            "log block mismatch"
        );
        ensure!(
            uint(text(l, "blockNumber")?)? == proof.number,
            "log block number mismatch"
        );
        ensure!(
            text(l, "address")?.parse::<Address>()?
                == poly_exchange(o.neg_risk).parse::<Address>()?,
            "untrusted exchange for expected order"
        );
        let maker = topics[2]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("maker missing"))?
            .parse::<B256>()?;
        ensure!(
            maker.as_slice()[..12] == [0; 12]
                && Address::from_slice(&maker.as_slice()[12..]) == o.account,
            "fill wallet mismatch"
        );
        let raw = hex::decode(
            text(l, "data")?
                .strip_prefix("0x")
                .ok_or_else(|| anyhow::anyhow!("fill data encoding"))?,
        )?;
        ensure!(raw.len() == 7 * 32, "invalid V2 fill data length");
        let word = |i: usize| U256::from_be_slice(&raw[i * 32..(i + 1) * 32]);
        ensure!(
            word(0) == U256::from(u8::from(o.sell)) && word(1) == o.token,
            "fill side/token mismatch"
        );
        let maker_amount = nano(word(2))?;
        let taker_amount = nano(word(3))?;
        let fee = nano(word(4))?;
        let index: u32 = uint(text(l, "logIndex")?)?.try_into()?;
        ensure!(indices.insert(index), "duplicate receipt log index");
        let (gross, debit, credit) = if o.sell {
            ensure!(fee <= taker_amount, "fee exceeds sale proceeds");
            (maker_amount, 0, taker_amount - fee)
        } else {
            (
                taker_amount,
                maker_amount
                    .checked_add(fee)
                    .ok_or_else(|| anyhow::anyhow!("cash overflow"))?,
                0,
            )
        };
        ensure!(gross > 0, "zero-size fill");
        result.push(Fill {
            anchor: Some(Box::new(crate::chain_watch::Anchor {
                venue: crate::types::Venue::Poly,
                transaction: format!("{tx:#x}"),
                block: proof.number,
                block_hash: format!("{:#x}", proof.canonical_hash),
            })),
            exact: None,
            order_hash: format!("{hash:#x}"),
            trade_id: format!("{tx:#x}"),
            log_index: index,
            gross,
            fee_shares: 0,
            cash_debit: debit,
            cash_credit: credit,
            fee_cash: fee,
            confirmed: true,
            observed_ns,
        });
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::FIVE;
    use serde_json::json;
    fn fixture(sell: bool) -> (Value, BlockProof, ExpectedOrder) {
        let o = ExpectedOrder {
            hash: B256::repeat_byte(1),
            account: Address::repeat_byte(2),
            token: U256::from(10),
            sell,
            neg_risk: false,
        };
        let p = BlockProof {
            number: 100,
            canonical_hash: B256::repeat_byte(3),
            head: 102,
            confirmations: 3,
        };
        let tx = B256::repeat_byte(4);
        let mut data = Vec::new();
        for n in [
            U256::from(u8::from(sell)),
            o.token,
            U256::from(if sell { 5_000_000 } else { 2_100_000 }),
            U256::from(if sell { 2_100_000 } else { 5_000_000 }),
            U256::from(20_000),
            U256::ZERO,
            U256::ZERO,
        ] {
            data.extend(n.to_be_bytes::<32>());
        }
        let log = json!({"address":poly_exchange(false),"blockHash":p.canonical_hash,"blockNumber":"0x64","transactionHash":tx,"logIndex":"0x0","removed":false,"topics":[keccak256("OrderFilled(bytes32,address,address,uint8,uint256,uint256,uint256,uint256,bytes32,bytes32)"),o.hash,format!("0x{:0>64}",hex::encode(o.account)),B256::ZERO],"data":format!("0x{}",hex::encode(data))});
        (
            json!({"status":"0x1","blockNumber":"0x64","blockHash":p.canonical_hash,"transactionHash":tx,"logs":[log]}),
            p,
            o,
        )
    }
    #[test]
    fn buy_and_sell_charge_cash_not_shares() {
        for sell in [false, true] {
            let (r, p, o) = fixture(sell);
            let f = fills(&r, &p, &[o], 1).unwrap().remove(0);
            assert_eq!(f.gross, FIVE);
            assert_eq!(f.fee_shares, 0);
            assert_eq!(f.fee_cash, 20_000_000);
            assert_eq!(
                (f.cash_debit, f.cash_credit),
                if sell {
                    (0, 2_080_000_000)
                } else {
                    (2_120_000_000, 0)
                }
            );
        }
    }
    #[test]
    fn refuses_reorg_or_wrong_attribution() {
        let (mut r, p, o) = fixture(false);
        r["blockHash"] = json!(B256::ZERO);
        assert!(fills(&r, &p, &[o], 1).is_err());
        let (r, p, mut o) = fixture(false);
        o.token = U256::from(99);
        assert!(fills(&r, &p, &[o], 1).is_err());
        let (mut r, p, o) = fixture(false);
        r["logs"][0]["removed"] = json!(true);
        assert!(fills(&r, &p, &[o], 1).is_err());
    }
    #[test]
    fn shared_tx_uses_order_hash_and_log_index() {
        let (mut r, p, o) = fixture(false);
        let (_, _, mut second) = fixture(false);
        second.hash = B256::repeat_byte(9);
        let mut log = r["logs"][0].clone();
        log["topics"][1] = json!(second.hash);
        log["logIndex"] = json!("0x1");
        r["logs"].as_array_mut().unwrap().push(log);
        let got = fills(&r, &p, &[o, second], 1).unwrap();
        assert_eq!(got.len(), 2);
        assert_ne!(got[0].order_hash, got[1].order_hash);
        assert_eq!(got[0].trade_id, got[1].trade_id);
    }
}
