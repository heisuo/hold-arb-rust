//! Authenticated, read-only private WS transport. The caller owns recovery and
//! reconciliation; connection/HTTP acknowledgement is never a confirmed fill.
use crate::{types::*, venues::Secrets};
use anyhow::{Result, ensure};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

pub struct WalletEvent {
    pub venue: Venue,
    pub received_ns: u64,
    pub data: Value,
}
/// A Poly trade id is not an order id. Extract taker/maker order hashes too;
/// the caller must intersect these with its own durable order inventory.
pub fn order_hashes(e: &WalletEvent) -> std::collections::HashSet<String> {
    let mut ids = std::collections::HashSet::new();
    let mut add = |v: &Value| {
        if let Some(s) = v.as_str()
            && s.len() == 66
            && s.starts_with("0x")
            && s[2..].bytes().all(|b| b.is_ascii_hexdigit())
        {
            ids.insert(s.to_lowercase());
        }
    };
    if e.venue == Venue::Predict {
        add(&e.data["orderHash"]);
    } else {
        add(&e.data["id"]);
        add(&e.data["taker_order_id"]);
        if let Some(makers) = e.data["maker_orders"].as_array() {
            for m in makers {
                add(&m["order_id"]);
            }
        }
    }
    ids
}
#[derive(Default, serde::Serialize)]
pub struct Observation {
    pub connected: bool,
    pub subscription_acknowledged: bool,
    pub keepalives: u64,
    pub wallet_events: u64,
    pub orders_submitted: u64,
}
pub async fn observe(
    venue: Venue,
    secrets: Arc<Secrets>,
    duration: Duration,
    events: mpsc::Sender<WalletEvent>,
) -> Result<Observation> {
    let url = if venue == Venue::Predict {
        "wss://ws.predict.fun/ws"
    } else {
        "wss://ws-subscriptions-clob.polymarket.com/ws/user"
    };
    let mut req = url.into_client_request()?;
    if venue == Venue::Predict {
        req.headers_mut()
            .insert("x-api-key", secrets.api_key.parse()?);
    }
    let (mut ws, _) = tokio::time::timeout(Duration::from_secs(10), connect_async(req)).await??;
    let sub = if venue == Venue::Predict {
        json!({"method":"subscribe","requestId":1,"params":[format!("predictWalletEvents/{}",secrets.jwt)]})
    } else {
        json!({"auth":{"apiKey":secrets.api_key,"secret":secrets.api_secret,"passphrase":secrets.passphrase},"type":"user"})
    };
    ws.send(Message::Text(sub.to_string().into())).await?;
    let mut stats = Observation {
        connected: true,
        ..Default::default()
    };
    let deadline = tokio::time::sleep(duration);
    tokio::pin!(deadline);
    let mut ping = tokio::time::interval(Duration::from_secs(10));
    let mut last_message = tokio::time::Instant::now();
    loop {
        tokio::select! {
            _=&mut deadline=>{let _=ws.close(None).await;return Ok(stats);},
            _=ping.tick()=>{
                ensure!(last_message.elapsed()<Duration::from_secs(35),"private WS heartbeat expired");
                if venue==Venue::Poly {ws.send(Message::Text("PING".into())).await?;}
            },
            msg=ws.next()=>{
                let msg=msg.ok_or_else(||anyhow::anyhow!("private WS closed"))??;
                last_message=tokio::time::Instant::now();
                match msg {
                    Message::Ping(p)=>ws.send(Message::Pong(p)).await?,
                    Message::Close(_)=>anyhow::bail!("private WS closed"),
                    Message::Text(text)=>{
                        if text=="PONG" {stats.keepalives+=1;continue;}
                        let v:Value=serde_json::from_str(&text)?;
                        let all=if let Some(a)=v.as_array(){a.clone()}else{vec![v]};
                        for v in all {
                            if venue==Venue::Predict {
                                if v["topic"]=="heartbeat" {ws.send(Message::Text(json!({"method":"heartbeat","data":v["data"]}).to_string().into())).await?;stats.keepalives+=1;continue;}
                                if v["type"]=="R" {ensure!(v["success"]==true,"private subscription rejected");stats.subscription_acknowledged=true;continue;}
                            }
                            ensure!(v.get("error").is_none() && v["success"]!=false,"private subscription error");
                            let data=if venue==Venue::Predict {v.get("data").unwrap_or(&v)}else{&v};
                            let is_event=if venue==Venue::Predict {data["orderHash"].is_string()}else{matches!(data["event_type"].as_str(),Some("order"|"trade"))};
                            if is_event {
                                // Never put the JWT-bearing topic/subscription envelope in logs.
                                let mut data=data.clone();
                                if venue==Venue::Poly { redact_api_owners(&mut data); }
                                events.try_send(WalletEvent{venue,received_ns:utc_ns(),data}).map_err(|_|anyhow::anyhow!("private event queue full/stopped; mandatory REST recovery"))?;
                                stats.wallet_events+=1;
                            }
                        }
                    },_=>{}
                }
            }
        }
    }
}
fn redact_api_owners(v: &mut Value) {
    match v {
        Value::Object(map) => {
            for k in ["owner", "trade_owner", "order_owner"] {
                map.remove(k);
            }
            for v in map.values_mut() {
                redact_api_owners(v);
            }
        }
        Value::Array(a) => {
            for v in a {
                redact_api_owners(v);
            }
        }
        _ => {}
    }
}
