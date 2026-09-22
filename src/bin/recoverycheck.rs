//! Read the user's previously executed test orders. No order or approval submission.
use anyhow::Result;
use hold_arb::{
    config::Config,
    telemetry,
    types::*,
    venues::{Secrets, Transport, authenticate, http},
};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc};
fn participant(p: &Value) -> Value {
    json!({"hash":p["hash"],"signer":p["signer"],"amount":p["amount"],"price":p["price"],"quoteType":p["quoteType"],"fee":p["fee"],"token":p["outcome"]["onChainId"]})
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let c = Config::load(Path::new(
        a.get(1)
            .ok_or_else(|| anyhow::anyhow!("usage: recoverycheck CONFIG"))?,
    ))?;
    let s = Arc::new(
        authenticate(
            Secrets::load(&c.predict_credentials, Venue::Predict)?,
            Venue::Predict,
        )
        .await?,
    );
    let t = Transport {
        venue: Venue::Predict,
        client: http()?,
        secrets: s.clone(),
        host: "https://api.predict.fun".into(),
    };
    let mut orders = Vec::new();
    for hash in [
        "0x123d7e16569d20f6059107ccfc6760921106ba7c621b28cbd26e961bcfe1d896",
        "0x8eea0d3dff2dbe84214047742c91470e920734fc656e926a45f3f9460ae00f3f",
    ] {
        let v = t.query_order(hash).await?;
        let d = &v["data"];
        let o = &d["order"];
        orders.push(json!({"success":v["success"],"requested_hash":hash,"data":{"amount":d["amount"],"amountFilled":d["amountFilled"],"status":d["status"],"id":d["id"],"marketId":d["marketId"],"order":{"hash":o["hash"],"maker":o["maker"],"signer":o["signer"],"tokenId":o["tokenId"],"side":o["side"]}}}));
    }
    let matches = t
        .read_account(
            "/v1/orders/matches",
            &[
                ("first", "10".into()),
                ("marketId", "2442815".into()),
                ("signerAddress", format!("{:#x}", s.account)),
            ],
        )
        .await?;
    let mut own = Vec::new();
    if let Some(rows) = matches["data"].as_array() {
        for r in rows {
            own.push(json!({"transactionHash":r["transactionHash"],"settlementId":r["settlementId"],"amountFilled":r["amountFilled"],"priceExecuted":r["priceExecuted"],"executedAt":r["executedAt"],"taker":participant(&r["taker"]),"makers":r["makers"].as_array().map(|a|a.iter().map(participant).collect::<Vec<_>>())}));
        }
    }
    let report = json!({"utc_ns":utc_ns(),"orders":orders,"matches":own,"orders_submitted":0});
    telemetry::atomic_json(&c.namespace().join("recoverycheck.json"), &report)?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
