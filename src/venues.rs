//! Pure signing and one-attempt HTTP transport. No approvals or order retry middleware.
use crate::{reconcile::Status, types::*};
use alloy::{
    primitives::{Address, B256, U256, keccak256},
    signers::{SignerSync, local::PrivateKeySigner},
    sol_types::{Eip712Domain, SolStruct, SolValue},
};
use anyhow::{Result, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{path::Path, str::FromStr, sync::Arc};

mod predict_order {
    alloy::sol! {struct Order {uint256 salt;address maker;address signer;address taker;uint256 tokenId;uint256 makerAmount;uint256 takerAmount;uint256 expiration;uint256 nonce;uint256 feeRateBps;uint8 side;uint8 signatureType;} struct Kernel {bytes32 hash;} }
}
alloy::sol! {struct ClobAuth {address address;string timestamp;uint256 nonce;string message;}}
const VALIDATOR: &str = "845adb2c711129d4f3966735ed98a9f09fc4ce57";
const POLY_TYPE: &str = "Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)";
pub fn predict_exchange(neg: bool, yielding: bool) -> &'static str {
    match (neg, yielding) {
        (false, false) => "0x8BC070BEdAB741406F4B1Eb65A72bee27894B689",
        (true, false) => "0x365fb81bd4A24D6303cd2F19c349dE6894D8d58A",
        (false, true) => "0x6bEb5a40C032AFc305961162d8204CDA16DECFa5",
        (true, true) => "0x8A289d458f5a134bA40015085A8F50Ffb681B41d",
    }
}
pub fn poly_exchange(neg: bool) -> &'static str {
    if neg {
        "0xe2222d279d744050d28e00520010520000310F59"
    } else {
        "0xE111180000d2663C0091e4f400237545B87B996B"
    }
}
fn domain(name: &'static str, version: &'static str, chain: u64, addr: Address) -> Eip712Domain {
    Eip712Domain {
        name: Some(name.into()),
        version: Some(version.into()),
        chain_id: Some(U256::from(chain)),
        verifying_contract: Some(addr),
        salt: None,
    }
}
#[derive(Clone)]
pub struct Secrets {
    pub signer: PrivateKeySigner,
    pub account: Address,
    pub api_key: String,
    pub api_secret: String,
    pub passphrase: String,
    pub jwt: String,
}
impl Secrets {
    pub fn load(path: &Path, venue: Venue) -> Result<Self> {
        let v: Value = serde_json::from_slice(&std::fs::read(path)?)?;
        let v = if venue == Venue::Predict {
            v.get("predict").unwrap_or(&v)
        } else {
            v.get("polymarket").unwrap_or(&v)
        };
        let key = v["signer_private_key"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("missing signer key in private config"))?;
        let signer =
            PrivateKeySigner::from_str(key).map_err(|_| anyhow::anyhow!("invalid signing key"))?;
        let account = v
            .get("account_address")
            .or_else(|| v.get("wallet_address"))
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow::anyhow!("missing account address"))?
            .parse()?;
        Ok(Self {
            signer,
            account,
            api_key: v["api_key"].as_str().unwrap_or("").into(),
            api_secret: v["api_secret"].as_str().unwrap_or("").into(),
            passphrase: v["passphrase"].as_str().unwrap_or("").into(),
            jwt: String::new(),
        })
    }
}
#[derive(Clone, Serialize, Deserialize)]
pub struct SignedLeg {
    pub venue: Venue,
    pub hash: String,
    pub body: String,
    pub intent: Intent,
    pub leg: Leg,
    pub signed_ns: u64,
    #[serde(default)]
    pub deadline_ns: u64,
    #[serde(default)]
    pub deadline_utc_ns: u64,
}
impl SignedLeg {
    pub fn original_quantity(&self) -> Result<u64> {
        if self.venue == Venue::Poly && self.leg.entry_cash.is_some() {
            let body: Value = serde_json::from_str(&self.body)?;
            let amount: u64 = body["order"]["takerAmount"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("missing signed shares"))?
                .parse()?;
            return amount
                .checked_mul(1000)
                .ok_or_else(|| anyhow::anyhow!("share overflow"));
        }
        Ok(self.leg.quantity)
    }
    /// Cold-path interpretation of the durable request, including historical
    /// Poly FOK buys. Empty mock/legacy payloads retain quantity semantics.
    pub fn buy_budget(&self) -> Result<Option<u64>> {
        if self.intent.kind != IntentKind::Entry || self.body.is_empty() {
            return Ok(None);
        }
        let body: Value = serde_json::from_str(&self.body)?;
        let (cash_mode, order, scale) = match self.venue {
            Venue::Predict => (
                body["data"]["isMinAmountOut"] == true,
                &body["data"]["order"],
                1_000_000_000u128,
            ),
            Venue::Poly => (
                body["orderType"] == "FOK" || body["orderType"] == "FAK",
                &body["order"],
                1u128,
            ),
        };
        ensure!(
            self.leg.entry_cash.is_none() || cash_mode,
            "cash intent encoded as quantity order"
        );
        if !cash_mode {
            return Ok(None);
        }
        let raw: u128 = order["makerAmount"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("cash buy lacks signed maker amount"))?
            .parse()?;
        let budget = if self.venue == Venue::Poly {
            raw.checked_mul(1000)
                .ok_or_else(|| anyhow::anyhow!("cash budget overflow"))?
        } else {
            ensure!(raw.is_multiple_of(scale), "cash budget precision mismatch");
            raw / scale
        };
        let budget = u64::try_from(budget)?;
        ensure!(
            budget > 0 && budget == mul(self.leg.price, self.leg.quantity),
            "signed budget differs from signal budget"
        );
        ensure!(
            self.leg.entry_cash.is_none_or(|c| c == budget),
            "intent cash budget mismatch"
        );
        Ok(Some(budget))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Observation {
    pub venue: Venue,
    pub hash: String,
    pub status: Status,
    pub send_ns: u64,
    pub response_ns: u64,
    pub http: Option<u16>,
    pub response: Value,
}
pub fn kernel_signature(signer: &PrivateKeySigner, account: Address, hash: B256) -> Result<String> {
    let k = predict_order::Kernel { hash };
    let digest = k.eip712_signing_hash(&domain("Kernel", "0.3.1", 56, account));
    let sig = signer.sign_message_sync(digest.as_slice())?;
    Ok(format!("0x01{VALIDATOR}{}", hex::encode(sig.as_bytes())))
}
pub fn prepare(
    s: &Secrets,
    m: &Market,
    i: Intent,
    salt: u64,
    timestamp_ms: u64,
    nonce: U256,
) -> Result<SignedLeg> {
    let l = i.legs[m.venue.index()].ok_or_else(|| anyhow::anyhow!("missing leg"))?;
    validate_price(l.price)?;
    ensure!(
        l.quantity > 0 && l.quantity % m.size_step.0 == 0 && l.price % m.tick.0 == 0,
        "quantity or tick violation"
    );
    let sell = i.kind != IntentKind::Entry;
    ensure!(
        i.kind != IntentKind::Emergency || l.price == m.tick.0,
        "emergency sell must use minimum market tick"
    );
    ensure!(
        !sell || l.entry_cash.is_none(),
        "sell cannot specify an entry cash budget"
    );
    let cash = l.entry_cash.unwrap_or_else(|| mul(l.price, l.quantity));
    ensure!(
        cash == mul(l.price, l.quantity),
        "entry cash must equal signal price times reference shares"
    );
    let cash_entry = !sell && l.entry_cash.is_some();
    let token = U256::from_str_radix(&m.tokens[l.outcome], 10)?;
    let (hash, body) = match m.venue {
        Venue::Predict => {
            ensure!(salt <= 2_147_483_648, "Predict salt out of SDK range");
            // Official SDK MARKET expiry is signing time + five minutes, for
            // both buys and sells. Market closing time is a separate gate;
            // truncating expiry to m.end causes the API's minimum-TTL rejection.
            let expiration = timestamp_ms / 1000 + 300;
            let shares = U256::from(l.quantity) * U256::from(1_000_000_000u64);
            let money = U256::from(cash) * U256::from(1_000_000_000u64);
            // SDK minimum-output slippage model: fixed collateral, reduced
            // signed minimum shares. Accept executable prices across the market.
            let slippage = if cash_entry {
                10_000 - (l.price as u128 * 10_000).div_ceil((UNIT - m.tick.0) as u128) as u64
            } else {
                0
            };
            let min_shares = shares * U256::from(10_000 - slippage) / U256::from(10_000);
            let o = predict_order::Order {
                salt: U256::from(salt),
                maker: s.account,
                signer: s.account,
                taker: Address::ZERO,
                tokenId: token,
                makerAmount: if sell { shares } else { money },
                takerAmount: if sell { money } else { min_shares },
                expiration: U256::from(expiration),
                nonce,
                feeRateBps: U256::from(m.fee_rate.0 * 10_000 / UNIT),
                side: u8::from(sell),
                signatureType: 0,
            };
            let hash = o.eip712_signing_hash(&domain(
                "predict.fun CTF Exchange",
                "1",
                56,
                predict_exchange(m.neg_risk, m.yield_bearing).parse()?,
            ));
            let sig = kernel_signature(&s.signer, s.account, hash)?;
            let order = json!({"salt":salt.to_string(),"maker":s.account,"signer":s.account,"taker":Address::ZERO,"tokenId":token.to_string(),"makerAmount":o.makerAmount.to_string(),"takerAmount":o.takerAmount.to_string(),"expiration":expiration,"nonce":nonce.to_string(),"feeRateBps":o.feeRateBps.to_string(),"side":u8::from(sell),"signatureType":0,"hash":hash,"signature":sig});
            (
                format!("{hash:#x}"),
                json!({"data":{"pricePerShare":(U256::from(l.price)*U256::from(1_000_000_000u64)).to_string(),"strategy":"MARKET","slippageBps":slippage.to_string(),"isFillOrKill":!sell,"isMinAmountOut":cash_entry,"isPostOnly":false,"selfTradePrevention":"CANCEL_TAKER","order":order}}),
            )
        }
        Venue::Poly => {
            ensure!(
                l.quantity % 1000 == 0 && cash.is_multiple_of(1000),
                "Poly six-decimal amount precision"
            );
            let mut o = polymarket_client_sdk_v2::clob::types::OrderV2::default();
            o.salt = U256::from(salt);
            o.maker = s.account;
            o.signer = s.account;
            o.tokenId = token;
            o.makerAmount = U256::from(if sell { l.quantity / 1000 } else { cash / 1000 });
            let min_shares = if cash_entry {
                // Official market-order amount precision is tick decimals + 2,
                // capped at collateral's six decimals. Market BUY amount is USD.
                let step = match m.tick.0 {
                    100_000_000 => 1_000_000,
                    10_000_000 => 100_000,
                    5_000_000 | 1_000_000 => 10_000,
                    2_500_000 | 100_000 => 1000,
                    _ => anyhow::bail!("unsupported Poly market tick"),
                };
                let shares = (cash as u128 * UNIT as u128 / (UNIT - m.tick.0) as u128) as u64;
                shares / step * step
            } else {
                l.quantity
            };
            o.takerAmount = U256::from(if sell { cash / 1000 } else { min_shares / 1000 });
            o.side = u8::from(sell);
            o.signatureType = 3;
            o.timestamp = U256::from(timestamp_ms);
            o.metadata = B256::ZERO;
            o.builder = B256::ZERO;
            let dom = domain(
                "Polymarket CTF Exchange",
                "2",
                137,
                poly_exchange(m.neg_risk).parse()?,
            );
            let content = o.eip712_hash_struct();
            let ds = dom.hash_struct();
            let type_string = format!(
                "TypedDataSign(Order contents,string name,string version,uint256 chainId,address verifyingContract,bytes32 salt){POLY_TYPE}"
            );
            let wrapper = keccak256(
                (
                    keccak256(type_string.as_bytes()),
                    content,
                    keccak256("DepositWallet"),
                    keccak256("1"),
                    U256::from(137),
                    s.account,
                    B256::ZERO,
                )
                    .abi_encode(),
            );
            let mut raw = vec![0x19, 0x01];
            raw.extend_from_slice(ds.as_slice());
            raw.extend_from_slice(wrapper.as_slice());
            let sig = s.signer.sign_hash_sync(&keccak256(raw))?;
            let signature = format!(
                "0x{}{}{}{}{:04x}",
                hex::encode(sig.as_bytes()),
                hex::encode(ds),
                hex::encode(content),
                hex::encode(POLY_TYPE),
                POLY_TYPE.len()
            );
            let hash = o.eip712_signing_hash(&dom);
            let order = json!({"salt":salt,"maker":s.account,"signer":s.account,"tokenId":token.to_string(),"makerAmount":o.makerAmount.to_string(),"takerAmount":o.takerAmount.to_string(),"side":if sell{"SELL"}else{"BUY"},"signatureType":3,"timestamp":timestamp_ms.to_string(),"metadata":B256::ZERO,"builder":B256::ZERO,"expiration":"0","signature":signature});
            (
                format!("{hash:#x}"),
                json!({"deferExec":false,"order":order,"owner":s.api_key,"orderType":if sell{"FAK"}else{"FOK"}}),
            )
        }
    };
    Ok(SignedLeg {
        venue: m.venue,
        hash,
        body: serde_json::to_string(&body)?,
        intent: i,
        leg: l,
        signed_ns: mono_ns(),
        deadline_ns: i
            .signal_ns
            .saturating_add(crate::deadline::MAX_SIGNAL_AGE_NS),
        deadline_utc_ns: i
            .signal_utc_ns
            .saturating_add(crate::deadline::MAX_SIGNAL_AGE_NS)
            .min(m.end * UNIT),
    })
}
pub fn http() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(std::time::Duration::from_secs(5))
        .connect_timeout(std::time::Duration::from_secs(3))
        .pool_idle_timeout(std::time::Duration::from_secs(60))
        .build()?)
}
fn hmac_signature(
    s: &Secrets,
    timestamp: &str,
    method: &str,
    path: &str,
    body: &str,
) -> Result<String> {
    let key = URL_SAFE.decode(&s.api_secret)?;
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(&key)?;
    mac.update(format!("{timestamp}{method}{path}{body}").as_bytes());
    Ok(URL_SAFE.encode(mac.finalize().into_bytes()))
}
pub struct Transport {
    pub venue: Venue,
    pub client: reqwest::Client,
    pub secrets: Arc<Secrets>,
    pub host: String,
}
impl Transport {
    fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: &str,
    ) -> Result<reqwest::RequestBuilder> {
        let mut r = self
            .client
            .request(method.clone(), format!("{}{path}", self.host));
        match self.venue {
            Venue::Predict => {
                r = r
                    .header("x-api-key", &self.secrets.api_key)
                    .bearer_auth(&self.secrets.jwt);
            }
            Venue::Poly => {
                let ts = (utc_ns() / UNIT).to_string();
                let signature = hmac_signature(&self.secrets, &ts, method.as_str(), path, body)?;
                r = r
                    .header(
                        "POLY_ADDRESS",
                        format!("{:#x}", self.secrets.signer.address()),
                    )
                    .header("POLY_TIMESTAMP", ts)
                    .header("POLY_SIGNATURE", signature)
                    .header("POLY_API_KEY", &self.secrets.api_key)
                    .header("POLY_PASSPHRASE", &self.secrets.passphrase);
            }
        }
        if !body.is_empty() {
            r = r
                .header("Content-Type", "application/json")
                .body(body.to_owned());
        }
        Ok(r)
    }
    pub async fn submit_once(&self, order: &SignedLeg) -> Observation {
        if order.deadline_ns == 0
            || order.deadline_utc_ns == 0
            || crate::deadline::expired(order, mono_ns(), utc_ns())
        {
            return crate::deadline::rejected(order);
        }
        let path = if self.venue == Venue::Predict {
            "/v1/orders"
        } else {
            "/order"
        };
        let send = mono_ns();
        let result = async {
            let r = self
                .request(reqwest::Method::POST, path, &order.body)?
                .send()
                .await?;
            let status = r.status().as_u16();
            let body: Value = r.json().await?;
            Ok::<_, anyhow::Error>((status, body))
        }
        .await;
        let (http, response, status) = match result {
            Ok((code, v)) => {
                let status = if code >= 500 || code == 408 || code == 429 {
                    Status::Unknown
                } else if code >= 400 || v["success"] == false {
                    Status::Rejected
                } else {
                    Status::Accepted
                };
                (Some(code), v, status)
            }
            Err(e) => (
                None,
                json!({"error":"transport failure; query by hash, do not resend",
                    "error_kind":e.downcast_ref::<reqwest::Error>().map(|e|if e.is_timeout(){"timeout"}else if e.is_connect(){"connect"}else if e.is_decode(){"decode"}else if e.is_body(){"body"}else{"request"}).unwrap_or("request_construction")}),
                Status::Unknown,
            ),
        };
        Observation {
            venue: self.venue,
            hash: order.hash.clone(),
            status,
            send_ns: send,
            response_ns: mono_ns(),
            http,
            response,
        }
    }
    pub async fn query_order(&self, hash: &str) -> Result<Value> {
        ensure!(
            hash.len() == 66
                && hash.starts_with("0x")
                && hash[2..].bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid order hash"
        );
        let path = if self.venue == Venue::Predict {
            format!("/v1/orders/{hash}")
        } else {
            format!("/data/order/{hash}")
        };
        if self.venue == Venue::Predict {
            crate::read_budget::acquire().await;
        }
        Ok(self
            .request(reqwest::Method::GET, &path, "")?
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }
    /// Explicit read-only endpoints. Query parameters are excluded from Poly HMAC.
    pub async fn read_account(&self, path: &str, query: &[(&str, String)]) -> Result<Value> {
        let allowed = match self.venue {
            Venue::Predict => ["/v1/account", "/v1/orders", "/v1/orders/matches"].contains(&path),
            Venue::Poly => ["/balance-allowance", "/data/orders", "/data/trades"].contains(&path),
        };
        ensure!(
            allowed,
            "endpoint is not an approved read-only account query"
        );
        if self.venue == Venue::Predict {
            crate::read_budget::acquire().await;
        }
        Ok(self
            .request(reqwest::Method::GET, path, "")?
            .query(query)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }
}
pub async fn authenticate(mut s: Secrets, v: Venue) -> Result<Secrets> {
    let c = http()?;
    match v {
        Venue::Predict => {
            crate::read_budget::acquire().await;
            let value: Value = c
                .get("https://api.predict.fun/v1/auth/message")
                .header("x-api-key", &s.api_key)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let msg = value["data"]["message"]
                .as_str()
                .or_else(|| value["data"].as_str())
                .ok_or_else(|| anyhow::anyhow!("auth challenge missing"))?;
            let hash = alloy::primitives::eip191_hash_message(msg);
            let signature = kernel_signature(&s.signer, s.account, hash)?;
            crate::read_budget::acquire().await;
            let v: Value = c
                .post("https://api.predict.fun/v1/auth")
                .header("x-api-key", &s.api_key)
                .json(&json!({"signer":s.account,"message":msg,"signature":signature}))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            s.jwt = v["data"]["token"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("missing auth token"))?
                .into();
        }
        Venue::Poly => {
            let ts: Value = c
                .get("https://clob.polymarket.com/time")
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let ts = ts
                .as_u64()
                .map(|n| n.to_string())
                .or_else(|| ts.as_str().map(str::to_owned))
                .ok_or_else(|| anyhow::anyhow!("invalid server time"))?;
            let o = ClobAuth {
                address: s.signer.address(),
                timestamp: ts.clone(),
                nonce: U256::ZERO,
                message: "This message attests that I control the given wallet".into(),
            };
            let dom = Eip712Domain {
                name: Some("ClobAuthDomain".into()),
                version: Some("1".into()),
                chain_id: Some(U256::from(137)),
                ..Default::default()
            };
            let sig = s.signer.sign_hash_sync(&o.eip712_signing_hash(&dom))?;
            let v: Value = c
                .get("https://clob.polymarket.com/auth/derive-api-key")
                .header("POLY_ADDRESS", format!("{:#x}", s.signer.address()))
                .header(
                    "POLY_SIGNATURE",
                    format!("0x{}", hex::encode(sig.as_bytes())),
                )
                .header("POLY_TIMESTAMP", ts)
                .header("POLY_NONCE", "0")
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            s.api_key = v["apiKey"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("missing derived API key"))?
                .into();
            s.api_secret = v["secret"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("missing API secret"))?
                .into();
            s.passphrase = v["passphrase"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("missing passphrase"))?
                .into();
        }
    }
    Ok(s)
}
#[derive(Serialize, Deserialize)]
pub struct Preflight {
    pub utc_ns: u64,
    pub geo: Value,
    pub poly_version: Value,
    pub allowed: bool,
    pub reasons: Vec<String>,
    pub api_geography: String,
    pub geography_policy_source: String,
}
/// Official API-specific policy, checked 2026-09-21. The website endpoint also
/// flags frontend-only restrictions. This classification is not an order test.
pub fn api_geography(geo: &Value) -> &'static str {
    match (geo["blocked"].as_bool(), geo["country"].as_str()) {
        (Some(false), Some(country)) if country.len() == 2 => "api_unrestricted_endpoint",
        (Some(true), Some("IE" | "JP" | "NL" | "KR")) => "frontend_only_official_policy",
        // Malta's sports-only exception is not generalized to all markets here.
        (Some(true), Some(_)) => "api_restricted_or_unverified",
        _ => "unknown",
    }
}
pub async fn public_preflight() -> Result<Preflight> {
    let c = http()?;
    let geo: Value = c
        .get("https://polymarket.com/api/geoblock")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let ver: Value = c
        .get("https://clob.polymarket.com/version")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut reasons = Vec::new();
    let geography = api_geography(&geo);
    if !["api_unrestricted_endpoint", "frontend_only_official_policy"].contains(&geography) {
        reasons.push("POLY_API_GEOGRAPHY_RESTRICTED_OR_UNKNOWN".into());
    }
    if ver["version"] != 2 {
        reasons.push("UNSUPPORTED_POLY_VERSION".into());
    }
    Ok(Preflight {
        utc_ns: utc_ns(),
        geo,
        poly_version: ver,
        allowed: reasons.is_empty(),
        reasons,
        api_geography: geography.into(),
        geography_policy_source: "https://docs.polymarket.com/api-reference/geoblock (2026-09-21)"
            .into(),
    })
}
