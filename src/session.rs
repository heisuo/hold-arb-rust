//! Lock-free snapshots for signing/sending; all authentication and account RPCs
//! run on the independent maintenance runtime, never an order runtime.
use crate::{
    broker::Sign,
    execution::Submit,
    types::*,
    venues::{self, Observation, Secrets, SignedLeg, Transport},
};
use alloy::primitives::U256;
use anyhow::{Result, ensure};
use arc_swap::ArcSwap;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use std::{collections::HashMap, sync::Arc};
pub const LEASE_NS: u64 = 90 * UNIT;

#[derive(Clone)]
pub struct Permit {
    pub market: Market,
    pub nonce: U256,
    pub checked_ns: u64,
    pub changed_ns: u64,
}
pub struct Snapshot {
    pub secrets: Arc<Secrets>,
    pub auth_until_utc: u64,
    pub permits: HashMap<u64, Permit>,
}
pub struct Session {
    pub venue: Venue,
    snapshot: ArcSwap<Snapshot>,
    send_client: crate::http_owner::OwnedClient,
    read_client: reqwest::Client,
}
pub fn auth_deadline(s: &Secrets, venue: Venue, now: u64) -> Result<u64> {
    if venue == Venue::Poly {
        return Ok(now + 3600 * UNIT);
    }
    let payload = s
        .jwt
        .split('.')
        .nth(1)
        .ok_or_else(|| anyhow::anyhow!("invalid JWT envelope"))?;
    // This only reads expiry from a token obtained over authenticated HTTPS.
    // It is not a replacement for exchange signature verification.
    let v: serde_json::Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload)?)?;
    let exp = v["exp"]
        .as_u64()
        .ok_or_else(|| anyhow::anyhow!("JWT expiry missing"))?;
    let until = exp
        .checked_mul(UNIT)
        .ok_or_else(|| anyhow::anyhow!("JWT expiry overflow"))?;
    ensure!(until > now + 30 * UNIT, "JWT expires too soon");
    Ok(until - 10 * UNIT)
}
impl Session {
    pub fn new(venue: Venue, secrets: Arc<Secrets>) -> Result<Self> {
        let until = auth_deadline(&secrets, venue, utc_ns())?;
        Ok(Self {
            venue,
            snapshot: ArcSwap::from_pointee(Snapshot {
                secrets,
                auth_until_utc: until,
                permits: HashMap::new(),
            }),
            send_client: crate::http_owner::OwnedClient::default(),
            read_client: venues::http()?,
        })
    }
    pub fn current(&self) -> Arc<Snapshot> {
        self.snapshot.load_full()
    }
    pub fn rotate_authenticated(&self, secrets: Arc<Secrets>) -> Result<()> {
        let old = self.current();
        ensure!(
            secrets.account == old.secrets.account
                && secrets.signer.address() == old.secrets.signer.address(),
            "session wallet changed"
        );
        ensure!(
            self.venue != Venue::Poly || secrets.api_key == old.secrets.api_key,
            "Poly API identity changed"
        );
        self.snapshot.store(Arc::new(Snapshot {
            auth_until_utc: auth_deadline(&secrets, self.venue, utc_ns())?,
            secrets,
            permits: old.permits.clone(),
        }));
        Ok(())
    }
    pub fn publish(
        &self,
        secrets: Arc<Secrets>,
        markets: Vec<(Market, U256)>,
        checked_ns: u64,
    ) -> Result<()> {
        let old = self.current();
        ensure!(
            secrets.account == old.secrets.account
                && secrets.signer.address() == old.secrets.signer.address(),
            "session wallet changed"
        );
        // Derivation should yield the same Poly API identity. Changing it would
        // invalidate already signed owner fields, requiring an explicit restart.
        ensure!(
            self.venue != Venue::Poly || secrets.api_key == old.secrets.api_key,
            "Poly API identity changed"
        );
        let until = if Arc::ptr_eq(&secrets, &old.secrets) {
            old.auth_until_utc
        } else {
            auth_deadline(&secrets, self.venue, utc_ns())?
        };
        let permits = markets
            .into_iter()
            .map(|(market, nonce)| {
                let changed_ns = old
                    .permits
                    .get(&market.window)
                    .filter(|p| p.nonce == nonce && crate::rules::same_rules(&p.market, &market))
                    .map_or_else(mono_ns, |p| p.changed_ns);
                (
                    market.window,
                    Permit {
                        market,
                        nonce,
                        checked_ns,
                        changed_ns,
                    },
                )
            })
            .collect();
        self.snapshot.store(Arc::new(Snapshot {
            secrets,
            auth_until_utc: until,
            permits,
        }));
        Ok(())
    }
    pub fn ready(&self, window: u64, now: u64, utc: u64) -> bool {
        let s = self.current();
        s.auth_until_utc > utc
            && s.permits.get(&window).is_some_and(|p| {
                permit_fresh(p, now)
                    && p.market.trading_verified
                    && p.market.window * UNIT <= utc
                    && utc < p.market.end * UNIT
            })
    }
    pub fn read_transport(&self) -> Transport {
        self.transport(self.read_client.clone(), self.current().secrets.clone())
    }
    /// Called only on the same permanent HTTP runtime that submits this venue.
    async fn warm_connection(&self) -> Result<()> {
        let client = self.send_client.client()?;
        let request = if self.venue == Venue::Predict {
            crate::read_budget::acquire().await;
            client
                .get("https://api.predict.fun/v1/auth/message")
                .header("x-api-key", &self.current().secrets.api_key)
        } else {
            client.get("https://clob.polymarket.com/time")
        };
        request.send().await?.error_for_status()?.bytes().await?;
        Ok(())
    }
    fn transport(&self, client: reqwest::Client, secrets: Arc<Secrets>) -> Transport {
        Transport {
            venue: self.venue,
            client,
            secrets,
            host: if self.venue == Venue::Predict {
                "https://api.predict.fun"
            } else {
                "https://clob.polymarket.com"
            }
            .into(),
        }
    }
    pub fn accepts(&self, o: &SignedLeg, now: u64, utc: u64) -> bool {
        let s = self.current();
        o.venue == self.venue
            && s.auth_until_utc > utc
            && s.permits.get(&o.intent.key.window).is_some_and(|p| {
                permit_fresh(p, now) && p.market.trading_verified && o.signed_ns >= p.changed_ns
            })
    }
}
fn permit_fresh(p: &Permit, now: u64) -> bool {
    p.checked_ns <= now && now - p.checked_ns < LEASE_NS
}
impl Sign for Session {
    fn sign(&self, market: &Market, intent: Intent) -> Result<SignedLeg> {
        let now = mono_ns();
        let s = self.current();
        let utc = utc_ns();
        let p = s
            .permits
            .get(&market.window)
            .ok_or_else(|| anyhow::anyhow!("no current market permit"))?;
        ensure!(
            s.auth_until_utc > utc && permit_fresh(p, now),
            "auth/account permit expired"
        );
        ensure!(
            crate::rules::same_rules(market, &p.market) && p.market.trading_verified,
            "market rules changed"
        );
        crate::deadline::validate_signal(market, intent, now, utc)?;
        let salt = (uuid::Uuid::new_v4().as_u128() & 0x7fff_ffff) as u64;
        let mut signed =
            venues::prepare(&s.secrets, market, intent, salt, utc / 1_000_000, p.nonce)?;
        // Start time, so a nonce/rule update DURING signing also rejects this order.
        signed.signed_ns = now;
        Ok(signed)
    }
}
#[async_trait::async_trait]
impl Submit for Session {
    async fn warm(&self) -> Result<()> {
        self.warm_connection().await
    }
    async fn once(&self, o: &SignedLeg) -> Observation {
        if !self.accepts(o, mono_ns(), utc_ns()) {
            let mut r = crate::deadline::rejected(o);
            r.response = serde_json::json!({"error":"auth/account/rules expired or changed before send","http_attempted":false});
            return r;
        }
        // Separate pool from metadata/RPC/recovery. No REST preflight here.
        let client = match self.send_client.client() {
            Ok(client) => client.clone(),
            Err(_) => {
                let mut r = crate::deadline::rejected(o);
                r.response = serde_json::json!({"error":"send pool runtime ownership violation","http_attempted":false});
                return r;
            }
        };
        self.transport(client, self.current().secrets.clone())
            .submit_once(o)
            .await
    }
}

pub fn nonce(report: &serde_json::Value, m: &Market) -> Result<U256> {
    ensure!(
        report["account_checks_passed"] == true,
        "account checks failed"
    );
    let rows = report["markets"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("account market checks missing"))?;
    let row = rows
        .iter()
        .find(|r| r["market_id"] == m.market_id && r["market_trading_rules_verified"] == true)
        .ok_or_else(|| anyhow::anyhow!("unchecked market"))?;
    if m.venue == Venue::Poly {
        return Ok(U256::ZERO);
    }
    Ok(U256::from_str_radix(
        row["nonce"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("nonce absent"))?,
        10,
    )?)
}

/// Entire operation is cold: checked metadata + block-pinned owner/approval/nonce
/// observations get a finite monotonic lease. Slow responses reduce the lease.
pub async fn refresh(
    c: &crate::config::Config,
    sessions: &[Arc<Session>; 2],
    windows: &[u64],
) -> Result<Vec<[Market; 2]>> {
    let started = mono_ns();
    ensure!(
        venues::public_preflight().await?.allowed,
        "venue version/geography preflight denied"
    );
    let client = venues::http()?;
    let mut per_venue: [Vec<Market>; 2] = [Vec::new(), Vec::new()];
    for window in windows {
        let original = crate::live::load_markets(&c.data_dir, *window)?;
        let s = sessions[0].current();
        let found = tokio::try_join!(
            crate::rules::refresh(&client, &original[0], &s.secrets.api_key),
            crate::rules::refresh(&client, &original[1], "")
        );
        let (a, b) = match found {
            Ok(pair) => pair,
            Err(_) if *window > utc_ns() / UNIT => continue,
            Err(e) => return Err(e),
        };
        per_venue[0].push(a);
        per_venue[1].push(b);
    }
    let mut checked = Vec::new();
    for v in 0..2 {
        let s = sessions[v].current();
        let secrets = if s.auth_until_utc <= utc_ns() + 180 * UNIT {
            Arc::new(venues::authenticate((*s.secrets).clone(), sessions[v].venue).await?)
        } else {
            s.secrets.clone()
        };
        let report =
            crate::account_checks::check(secrets.clone(), sessions[v].venue, &per_venue[v]).await?;
        let permits = per_venue[v]
            .iter()
            .map(|m| Ok((m.clone(), nonce(&report, m)?)))
            .collect::<Result<Vec<_>>>()?;
        checked.push((secrets, permits));
    }
    ensure!(
        mono_ns().saturating_sub(started) < LEASE_NS / 2,
        "maintenance observations too slow"
    );
    // Startup/maintenance runtimes may stop being driven. Dispatch owns all
    // warmups and send I/O; never touch its connection pool here.
    // No await between publication of the two venues. Per-leg send validates
    // its own lease again; cross-venue submission is never atomic.
    for (v, (secrets, permits)) in checked.into_iter().enumerate() {
        sessions[v].publish(secrets, permits, started)?;
    }
    let [a, b] = per_venue;
    Ok(a.into_iter().zip(b).map(|(a, b)| [a, b]).collect())
}
