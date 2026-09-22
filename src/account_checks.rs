//! Block-pinned read-only checks. Never submits approvals or wallet operations.
use crate::{
    types::*,
    venues::{self, Secrets, Transport},
};
use alloy::primitives::{Address, U256, keccak256};
use anyhow::{Result, ensure};
use serde_json::{Value, json};
use std::sync::Arc;

pub struct Rpc {
    client: reqwest::Client,
    url: &'static str,
    pub block: String,
    pub block_hash: String,
}
impl Rpc {
    pub async fn new(venue: Venue) -> Result<Self> {
        let (url, chain) = match venue {
            Venue::Predict => ("https://bsc-dataseed.bnbchain.org/", 56),
            Venue::Poly => ("https://polygon.drpc.org", 137),
        };
        let mut r = Self {
            client: venues::http()?,
            url,
            block: String::new(),
            block_hash: String::new(),
        };
        let cid = r.query("eth_chainId", json!([])).await?;
        ensure!(hexint(&cid)? == U256::from(chain), "RPC chain mismatch");
        let b = r
            .query("eth_getBlockByNumber", json!(["latest", false]))
            .await?;
        r.block = b["number"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("missing block"))?
            .into();
        r.block_hash = b["hash"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("missing hash"))?
            .into();
        Ok(r)
    }
    pub async fn query(&self, method: &str, params: Value) -> Result<Value> {
        ensure!(
            [
                "eth_chainId",
                "eth_getBlockByNumber",
                "eth_call",
                "eth_getCode",
                "eth_getTransactionReceipt",
                "eth_blockNumber"
            ]
            .contains(&method),
            "read-only RPC method required"
        );
        // Only this allowlisted read-only RPC path retries. Order transport
        // keeps reqwest::retry::never() and exactly one submission attempt.
        let v: Value = retry_read(|| async {
            Ok(self
                .client
                .post(self.url)
                .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?)
        })
        .await?;
        ensure!(v.get("error").is_none(), "RPC query failed");
        v.get("result")
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("missing RPC result"))
    }
    pub async fn call(&self, to: Address, signature: &str, args: &[U256]) -> Result<U256> {
        let mut data = keccak256(signature.as_bytes())[..4].to_vec();
        for a in args {
            data.extend_from_slice(&a.to_be_bytes::<32>());
        }
        let v = self
            .query(
                "eth_call",
                json!([{"to":to,"data":format!("0x{}",hex::encode(data))},self.block]),
            )
            .await?;
        ensure!(
            v.as_str().is_some_and(|s| s.len() == 66),
            "unexpected ABI result"
        );
        hexint(&v)
    }
    pub async fn canonical(&self) -> Result<bool> {
        let b = self
            .query("eth_getBlockByNumber", json!([self.block, false]))
            .await?;
        Ok(b["hash"].as_str() == Some(&self.block_hash))
    }
}
async fn retry_read<T, F, Fut>(mut read: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    match read().await {
        Ok(v) => Ok(v),
        Err(_) => {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            read().await
        }
    }
}
fn hexint(v: &Value) -> Result<U256> {
    Ok(U256::from_str_radix(
        v.as_str()
            .ok_or_else(|| anyhow::anyhow!("hex quantity missing"))?
            .trim_start_matches("0x"),
        16,
    )?)
}
fn word(a: Address) -> U256 {
    U256::from_be_slice(a.as_slice())
}
fn address(n: U256) -> Result<Address> {
    let b = n.to_be_bytes::<32>();
    ensure!(
        b[..12].iter().all(|x| *x == 0),
        "invalid address ABI result"
    );
    Ok(Address::from_slice(&b[12..]))
}
pub async fn check(secrets: Arc<Secrets>, venue: Venue, markets: &[Market]) -> Result<Value> {
    let rpc = Rpc::new(venue).await?;
    let account = secrets.account;
    let signer = secrets.signer.address();
    let code = rpc
        .query("eth_getCode", json!([account, rpc.block]))
        .await?;
    ensure!(
        code.as_str().is_some_and(|s| s.len() > 2),
        "account contract absent"
    );
    let owner = match venue {
        Venue::Predict => address(
            rpc.call(
                "0x845ADb2C711129d4f3966735eD98a9F09fC4cE57".parse()?,
                "ecdsaValidatorStorage(address)",
                &[word(account)],
            )
            .await?,
        )?,
        Venue::Poly => address(rpc.call(account, "owner()", &[]).await?)?,
    };
    let collateral: Address = if venue == Venue::Predict {
        "0x55d398326f99059fF775485246999027B3197955"
    } else {
        "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
    }
    .parse()?;
    let balance = rpc
        .call(collateral, "balanceOf(address)", &[word(account)])
        .await?;
    let decimals = if venue == Venue::Predict { 18u32 } else { 6 };
    let needed = U256::from(5) * U256::from(10).pow(U256::from(decimals));
    let mut rules = Vec::new();
    for m in markets {
        let exchange: Address = if venue == Venue::Predict {
            venues::predict_exchange(m.neg_risk, m.yield_bearing)
        } else {
            venues::poly_exchange(m.neg_risk)
        }
        .parse()?;
        let (ctf, nonce, actual_collateral) = if venue == Venue::Predict {
            (
                address(rpc.call(exchange, "getCtf()", &[]).await?)?,
                Some(
                    rpc.call(exchange, "nonces(address)", &[word(account)])
                        .await?
                        .to_string(),
                ),
                address(rpc.call(exchange, "getCollateral()", &[]).await?)?,
            )
        } else {
            (
                "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045".parse()?,
                None,
                collateral,
            )
        };
        let allowance = rpc
            .call(
                actual_collateral,
                "allowance(address,address)",
                &[word(account), word(exchange)],
            )
            .await?;
        let approved = rpc
            .call(
                ctf,
                "isApprovedForAll(address,address)",
                &[word(account), word(exchange)],
            )
            .await?
            == U256::from(1);
        rules.push(json!({"window":m.window,"market_id":m.market_id,"exchange":exchange,"ctf":ctf,"collateral_matches":actual_collateral==collateral,"nonce":nonce,"allowance_raw":allowance.to_string(),"buy_allowance_at_least_five_units":allowance>=needed,"sell_operator_approved":approved,"market_trading_rules_verified":m.trading_verified}));
    }
    let transport = Transport {
        venue,
        client: venues::http()?,
        secrets,
        host: if venue == Venue::Predict {
            "https://api.predict.fun"
        } else {
            "https://clob.polymarket.com"
        }
        .into(),
    };
    let (cache, cache_ok) = if venue == Venue::Poly {
        match transport
            .read_account(
                "/balance-allowance",
                &[
                    ("asset_type", "COLLATERAL".into()),
                    ("signature_type", "3".into()),
                ],
            )
            .await
        {
            Ok(v) => (
                json!({"balance":v["balance"],"allowances":v["allowances"]}),
                true,
            ),
            Err(_) => (
                json!({"error":"authenticated allowance query failed"}),
                false,
            ),
        }
    } else {
        (Value::Null, true)
    };
    let canonical = rpc.canonical().await?;
    let approval_checks_passed = !rules.is_empty()
        && rules.iter().all(|r| {
            r["collateral_matches"] == true
                && r["buy_allowance_at_least_five_units"] == true
                && r["sell_operator_approved"] == true
        });
    Ok(
        json!({"venue":venue,"account":account,"signer":signer,"owner":owner,"owner_matches":owner==signer,"block":rpc.block,"block_hash":rpc.block_hash,"canonical":canonical,"balance_raw":balance.to_string(),"decimals":decimals,"balance_at_least_five_units":balance>=needed,"markets":rules,"api_balance_cache":cache,"account_checks_passed":owner==signer && canonical && approval_checks_passed && cache_ok,"live_ready":false,"orders_submitted":0,"approvals_submitted":0}),
    )
}

#[cfg(test)]
mod retry_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[tokio::test]
    async fn cold_read_recovers_once_and_stops_after_two_attempts() {
        let n = AtomicUsize::new(0);
        let result = retry_read(|| async {
            if n.fetch_add(1, Ordering::Relaxed) == 0 {
                anyhow::bail!("transient read failure");
            }
            Ok(137)
        })
        .await;
        assert_eq!(result.unwrap(), 137);
        assert_eq!(n.load(Ordering::Relaxed), 2);
        n.store(0, Ordering::Relaxed);
        let result: Result<()> = retry_read(|| async {
            n.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("persistent failure")
        })
        .await;
        assert!(result.is_err());
        assert_eq!(n.load(Ordering::Relaxed), 2);
    }
}
