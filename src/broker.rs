//! Isolated signing, sending and ledger actors. The strategy calls only try_submit.
//! Network reconciliation supplies verified facts; it never runs on these actors.
use crate::{
    coordinator::{Coordinator, Fact, Update},
    execution::{Dispatch, PreparedPair, RateLimit, Submit},
    journal::{Journal, Record, record},
    types::*,
    venues::{self, Observation, Secrets, SignedLeg},
};
use anyhow::{Result, ensure};
use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tokio::sync::{mpsc, oneshot};

pub trait Sign: Send + Sync + 'static {
    fn sign(&self, market: &Market, intent: Intent) -> Result<SignedLeg>;
}
/// The nonce and market limits must have been verified by a separate cold preflight.
pub struct LocalSign {
    pub secrets: Arc<Secrets>,
    pub nonce: alloy::primitives::U256,
}
impl Sign for LocalSign {
    fn sign(&self, market: &Market, intent: Intent) -> Result<SignedLeg> {
        ensure!(market.trading_verified, "market trading rules not verified");
        crate::deadline::validate_signal(market, intent, mono_ns(), utc_ns())?;
        let salt = (uuid::Uuid::new_v4().as_u128() & 0x7fff_ffff) as u64;
        venues::prepare(
            &self.secrets,
            market,
            intent,
            salt,
            utc_ns() / 1_000_000,
            self.nonce,
        )
    }
}
struct SignJob {
    market: Arc<Market>,
    intent: Intent,
    reply: oneshot::Sender<Result<SignedLeg>>,
}
#[derive(Clone)]
struct SignPool {
    normal: crossbeam_channel::Sender<SignJob>,
    urgent: crossbeam_channel::Sender<SignJob>,
}
impl SignPool {
    fn start(venue: usize, signer: Arc<dyn Sign>) -> Result<Self> {
        let (normal, nr) = crossbeam_channel::bounded::<SignJob>(64);
        let (urgent, ur) = crossbeam_channel::bounded::<SignJob>(8);
        for worker in 0..2 {
            let nr = nr.clone();
            let ur = ur.clone();
            let signer = signer.clone();
            std::thread::Builder::new()
                .name(format!("sign-{venue}-{worker}"))
                .spawn(move || {
                    loop {
                        let j = crossbeam_channel::select_biased! {recv(ur)->j=>j,recv(nr)->j=>j};
                        let Ok(j) = j else {
                            break;
                        };
                        let _ = j.reply.send(signer.sign(&j.market, j.intent));
                    }
                })?;
        }
        Ok(Self { normal, urgent })
    }
    async fn sign(&self, m: Arc<Market>, i: Intent) -> Result<SignedLeg> {
        let (reply, rx) = oneshot::channel();
        let tx = if i.kind == IntentKind::Emergency {
            &self.urgent
        } else {
            &self.normal
        };
        tx.try_send(SignJob {
            market: m,
            intent: i,
            reply,
        })
        .map_err(|_| anyhow::anyhow!("sign queue full/stopped"))?;
        rx.await
            .map_err(|_| anyhow::anyhow!("sign worker stopped"))?
    }
}
pub enum Event {
    Prepared(Box<PreparedPair>),
    Update(Update),
    Observation(Observation),
    Submitted(Intent),
    Failure {
        intent: Option<Intent>,
        code: &'static str,
    },
}
struct Request {
    intent: Intent,
    markets: [Arc<Market>; 2],
}
struct Register {
    pair: PreparedPair,
    reply: oneshot::Sender<Result<()>>,
}
struct VerifiedFact {
    fact: Fact,
    observed_ns: u64,
}
pub struct Recovery {
    pub ledger: Coordinator,
    pub consumed: HashSet<String>,
    pub claims: HashSet<PairKey>,
}
pub fn recover(records: &[Record], mode: &str) -> Result<Recovery> {
    let mut ledger = Coordinator::default();
    let mut consumed = HashSet::new();
    let mut claims = HashSet::new();
    for r in records {
        match r.kind.as_str() {
            "claimed_intent" => {
                let i: Intent = serde_json::from_value(r.body.clone())?;
                consumed.insert(i.id());
                if i.kind == IntentKind::Entry {
                    claims.insert(i.key);
                }
            }
            "durable_intent" => {
                let p: PreparedPair = serde_json::from_value(r.body.clone())?;
                consumed.insert(p.intent.id());
                if p.intent.kind == IntentKind::Entry {
                    claims.insert(p.intent.key);
                }
                ledger.register(p, mode)?;
            }
            "verified_fact" => {
                ledger.apply(serde_json::from_value(r.body.clone())?, r.utc_ns)?;
            }
            _ => {}
        }
    }
    Ok(Recovery {
        ledger,
        consumed,
        claims,
    })
}

#[derive(Clone)]
pub struct Broker {
    normal: mpsc::Sender<Request>,
    urgent: mpsc::Sender<Request>,
    facts: mpsc::Sender<VerifiedFact>,
    pub failed: Arc<AtomicBool>,
    recovery_blocked: Arc<AtomicBool>,
    pending: Arc<AtomicUsize>,
    dispatch_failed: Arc<AtomicBool>,
}
fn emit(tx: &crossbeam_channel::Sender<Event>, fail: &AtomicBool, e: Event) {
    if tx.try_send(e).is_err() {
        fail.store(true, Ordering::Release);
    }
}
impl Broker {
    pub fn start(
        signers: [Arc<dyn Sign>; 2],
        transports: [Arc<dyn Submit>; 2],
        journal: Journal,
        records: &[Record],
        mode: &str,
        limits: [RateLimit; 2],
        events: crossbeam_channel::Sender<Event>,
    ) -> Result<Self> {
        let recovery = recover(records, mode)?;
        let mut consumed = recovery.consumed;
        let failed = Arc::new(AtomicBool::new(false));
        let mut waiting: HashSet<String> =
            recovery.ledger.unresolved_hashes().into_iter().collect();
        let recovery_blocked = Arc::new(AtomicBool::new(!waiting.is_empty()));
        let pending = Arc::new(AtomicUsize::new(waiting.len()));
        let ledger_pending = pending.clone();
        let recovery_flag = recovery_blocked.clone();
        let (regtx, mut regrx) = mpsc::channel::<Register>(128);
        let (facts, mut factrx) = mpsc::channel::<VerifiedFact>(512);
        let mut ledger = recovery.ledger;
        let mode = mode.to_owned();
        let j = journal.clone();
        let fail = failed.clone();
        let ev = events.clone();
        std::thread::Builder::new().name("verified-ledger".into()).spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("ledger runtime");
            rt.block_on(async move {
                // At most one fact commit is pending. Registration remains runnable
                // while background fact durability waits on the journal's IO thread.
                let mut commits = tokio::task::JoinSet::<Result<VerifiedFact>>::new();
                loop {
                    tokio::select! { biased;
                        Some(r) = regrx.recv() => {
                            let result = ledger.register(r.pair, &mode);
                            ledger_pending.store(ledger.unresolved_hashes().len(),Ordering::Release);
                            if result.is_err() { fail.store(true, Ordering::Release); }
                            let _ = r.reply.send(result);
                        },
                        Some(result) = commits.join_next(), if !commits.is_empty() => {
                            let applied = match result {
                                Ok(Ok(f)) => {
                                    if let Fact::Status{hash,status:crate::reconcile::Status::Unknown,..}=&f.fact {waiting.insert(hash.clone());}
                                    let applied=ledger.apply(f.fact.clone(), f.observed_ns);
                                    if let Err(error) = &applied {
                                        eprintln!("LEDGER_FACT_CONFLICT: {error:#}");
                                        for u in ledger.mark_conflict(&f.fact) {emit(&ev,&fail,Event::Update(u));}
                                    }
                                    applied
                                },
                                _ => Err(anyhow::anyhow!("fact persistence failed")),
                            };
                            match applied {
                                Ok(updates) => {
                                    let unresolved:HashSet<_>=ledger.unresolved_hashes().into_iter().collect();
                                    ledger_pending.store(unresolved.len(),Ordering::Release);
                                    waiting.retain(|h|unresolved.contains(h));
                                    let blocked=!waiting.is_empty();
                                    recovery_flag.store(blocked,Ordering::Release);
                                    // Publish the submission state before its notification.
                                    // Consumers may submit immediately after observing an update.
                                    for u in updates { emit(&ev, &fail, Event::Update(u)); }
                                    emit(&ev,&fail,Event::Update(Update::RecoveryPause(blocked)));
                                },
                                Err(_) => {
                                    fail.store(true, Ordering::Release);
                                    emit(&ev, &fail, Event::Failure { intent: None, code: "LEDGER_FACT_CONFLICT" });
                                }
                            }
                        },
                        Some(f) = factrx.recv(), if commits.is_empty() => {
                            let j = j.clone();
                            commits.spawn(async move {
                                let mut r = record(uuid::Uuid::new_v4().to_string(), "verified_fact", &f.fact)?;
                                r.utc_ns = f.observed_ns;
                                j.append(r).await?;
                                Ok::<VerifiedFact, anyhow::Error>(f)
                            });
                        },
                        else => break,
                    }
                }
            });
        })?;
        let signers = [
            SignPool::start(0, signers[0].clone())?,
            SignPool::start(1, signers[1].clone())?,
        ];
        let (otx, orx) = crossbeam_channel::bounded(128);
        let dispatch = Dispatch::start(transports, journal.clone(), otx, limits)?;
        let dispatch_failed = dispatch.failed.clone();
        let fail = failed.clone();
        let ev = events.clone();
        let facttx = facts.clone();
        std::thread::Builder::new()
            .name("submit-observations".into())
            .spawn(move || {
                while let Ok(o) = orx.recv() {
                    let f = Fact::Status {
                        hash: o.hash.clone(),
                        status: o.status,
                        filled: if o.status == crate::reconcile::Status::Rejected {
                            Some(0)
                        } else {
                            None
                        },
                    };
                    if facttx
                        .try_send(VerifiedFact {
                            fact: f,
                            observed_ns: utc_ns(),
                        })
                        .is_err()
                    {
                        fail.store(true, Ordering::Release);
                    }
                    emit(&ev, &fail, Event::Observation(o));
                }
            })?;
        let (normal, mut nr) = mpsc::channel::<Request>(64);
        let (urgent, mut ur) = mpsc::channel::<Request>(8);
        let fail = failed.clone();
        let recovery_gate = recovery_blocked.clone();
        std::thread::Builder::new().name("pair-pipeline".into()).spawn(move||{
            let rt=tokio::runtime::Builder::new_current_thread().enable_all().build().expect("pair runtime");
            rt.block_on(async move {
                let mut jobs=tokio::task::JoinSet::new();
                loop {
                    let req=tokio::select! {biased;
                        Some(r)=ur.recv()=>r,
                        Some(r)=nr.recv()=>r,
                        Some(r)=jobs.join_next(),if !jobs.is_empty()=>{if r.is_err(){fail.store(true,Ordering::Release);}continue;},
                        else=>break
                    };
                    let i=req.intent;
                    if (fail.load(Ordering::Acquire)&&i.kind!=IntentKind::Emergency)||(i.kind==IntentKind::Entry && recovery_gate.load(Ordering::Acquire))||!consumed.insert(i.id()) {
                        emit(&events,&fail,Event::Failure{intent:Some(i),code:"PAUSED_OR_DUPLICATE"});continue;
                    }
                    let s=signers.clone();let dp=dispatch.clone();let reg=regtx.clone();let ev=events.clone();let fail=fail.clone();let failure_journal=journal.clone();
                    jobs.spawn(async move {
                        let result=async {
                            // Signing cannot move funds. The single durable pair record below
                            // also persists its claim; no separate pre-sign fsync is needed.
                            let signing=|v:usize| {let s=s[v].clone();let m=req.markets[v].clone();async move {if i.legs[v].is_some(){Ok::<_,anyhow::Error>(Some(s.sign(m,i).await?))}else{Ok(None)}}};
                            let (a,b)=tokio::try_join!(signing(0),signing(1))?;
                            let p=PreparedPair{intent:i,orders:[a,b]};
                            let (reply,rx)=oneshot::channel();reg.try_send(Register{pair:p.clone(),reply}).map_err(|_|anyhow::anyhow!("registration queue full/stopped"))?;
                            rx.await.map_err(|_|anyhow::anyhow!("ledger actor stopped"))??;
                            emit(&ev,&fail,Event::Prepared(Box::new(p.clone())));
                            dp.submit(p).await?;
                            emit(&ev,&fail,Event::Submitted(i));Ok::<_,anyhow::Error>(())
                        }.await;
                        if result.is_err(){
                            fail.store(true,Ordering::Release);
                            // Even a pre-HTTP failure consumes this once-only slot
                            // across restart. Durable orders are still reconciled.
                            if let Ok(r)=record(i.id(),"claimed_intent",i) {let _=failure_journal.append(r).await;}
                            emit(&ev,&fail,Event::Failure{intent:Some(i),code:"PAIR_PREPARATION_OR_DISPATCH_FAILED"});
                        }
                    });
                }
                while let Some(r)=jobs.join_next().await {if r.is_err(){fail.store(true,Ordering::Release);}}
            });
        })?;
        Ok(Self {
            normal,
            urgent,
            facts,
            failed,
            recovery_blocked,
            pending,
            dispatch_failed,
        })
    }
    pub fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire) || self.dispatch_failed.load(Ordering::Acquire)
    }
    pub fn recovery_pending(&self) -> bool {
        self.recovery_blocked.load(Ordering::Acquire)
    }
    pub fn pending_orders(&self) -> usize {
        self.pending.load(Ordering::Acquire)
    }
    /// No signing, JSON, disk or network on the calling thread.
    pub fn try_submit(&self, intent: Intent, markets: [Arc<Market>; 2]) -> Result<()> {
        ensure!(
            !self.dispatch_failed.load(Ordering::Acquire),
            "dispatcher failed closed"
        );
        ensure!(
            intent.kind == IntentKind::Emergency || !self.is_failed(),
            "broker paused"
        );
        ensure!(
            intent.kind != IntentKind::Entry || !self.recovery_pending(),
            "unknown order recovery pending"
        );
        let tx = if intent.kind == IntentKind::Emergency {
            &self.urgent
        } else {
            &self.normal
        };
        tx.try_send(Request { intent, markets })
            .map_err(|_| anyhow::anyhow!("pair queue full/stopped"))
    }
    /// This is for authenticated/verified observations, never public orderbook inference.
    pub fn fact(&self, fact: Fact, observed_ns: u64) -> Result<()> {
        self.facts
            .try_send(VerifiedFact { fact, observed_ns })
            .map_err(|_| {
                self.failed.store(true, Ordering::Release);
                anyhow::anyhow!("fact queue full/stopped")
            })
    }
}

/// Apply a small immutable ledger message on the strategy's owning thread.
pub fn apply_update(engine: &mut crate::strategy::Engine, u: &Update) {
    match u {
        Update::Pause => engine.paused = true,
        Update::RecoveryPause(blocked) => engine.recovery_paused = *blocked,
        Update::EntryTerminal {
            intent,
            net,
            cash,
            full,
        } => engine.entry_terminal(intent, *net, *cash, *full),
        Update::ExitTerminal { intent, sold } => engine.exit_terminal(intent, *sold),
        Update::Accounting(a) => {
            if a.completed_ns.is_some() && a.fees_verified && a.integrity_error.is_none() {
                engine.complete_exposure(a.key);
            }
        }
    }
}

/// Control-loop entry point: verified exposure is actionable immediately, even
/// when a quiet orderbook produces no subsequent quote. Does no IO or signing.
pub fn apply_update_and_poll(
    engine: &mut crate::strategy::Engine,
    u: &Update,
    now: u64,
    utc: u64,
    out: &mut crate::strategy::IntentBatch,
) {
    apply_update(engine, u);
    engine.poll_exits(now, utc, out);
}
