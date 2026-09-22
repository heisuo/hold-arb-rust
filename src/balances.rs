use crate::types::*;
use alloy::primitives::{Address, U256};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicAccounts {
    pub predict_address: String,
    pub poly_address: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Balance {
    pub venue: Venue,
    pub currency: String,
    pub account: String,
    pub token: String,
    pub chain_id: u64,
    pub cash: Option<Fixed>,
    pub observed_ns: u64,
    pub error: Option<String>,
}
async fn query(client: &reqwest::Client, venue: Venue, account: &str) -> Result<Balance> {
    let address: Address = account.parse()?;
    let (rpc, token, chain, decimals, currency) = match venue {
        Venue::Predict => (
            "https://bsc-dataseed.bnbchain.org/",
            "0x55d398326f99059fF775485246999027B3197955",
            56,
            18,
            "USDT",
        ),
        Venue::Poly => (
            "https://polygon-bor-rpc.publicnode.com",
            "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB",
            137,
            6,
            "pUSD",
        ),
    };
    let data = format!("0x70a08231{:0>64}", hex::encode(address));
    let v:serde_json::Value=client.post(rpc).json(&serde_json::json!({"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":token,"data":data},"latest"]})).send().await?.error_for_status()?.json().await?;
    let hex = v["result"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("balance RPC failed"))?;
    let raw = U256::from_str_radix(hex.trim_start_matches("0x"), 16)?;
    let normalized = if decimals > 9 {
        raw / U256::from(10u64.pow(decimals - 9))
    } else {
        raw * U256::from(10u64.pow(9 - decimals))
    };
    ensure!(normalized <= U256::from(u64::MAX), "balance overflow");
    Ok(Balance {
        venue,
        currency: currency.into(),
        account: account.into(),
        token: token.into(),
        chain_id: chain,
        cash: Some(Fixed(normalized.to::<u64>())),
        observed_ns: utc_ns(),
        error: None,
    })
}
pub async fn snapshot(client: &reqwest::Client, a: &PublicAccounts) -> [Balance; 2] {
    let one = |v, addr: String| async move {
        match query(client, v, &addr).await {
            Ok(b) => b,
            Err(_) => Balance {
                venue: v,
                currency: if v == Venue::Predict { "USDT" } else { "pUSD" }.into(),
                account: addr,
                token: String::new(),
                chain_id: if v == Venue::Predict { 56 } else { 137 },
                cash: None,
                observed_ns: utc_ns(),
                error: Some("balance lookup unavailable; not zero".into()),
            },
        }
    };
    let (a, b) = tokio::join!(
        one(Venue::Predict, a.predict_address.clone()),
        one(Venue::Poly, a.poly_address.clone())
    );
    [a, b]
}
