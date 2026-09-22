use crate::{
    journal::{Journal, record},
    types::*,
    venues::{Observation, SignedLeg, Transport},
};
use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::{Semaphore, mpsc};
#[derive(Clone, Copy)]
pub struct RateLimit {
    pub window_ns: u64,
    pub capacity: usize,
    pub emergency_reserve: usize,
}
struct Budget {
    limits: [RateLimit; 2],
    used: [std::collections::VecDeque<u64>; 2],
}
impl Budget {
    fn reserve(&mut self, legs: [bool; 2], emergency: bool, now: u64) -> bool {
        for v in 0..2 {
            while self.used[v]
                .front()
                .is_some_and(|t| now.saturating_sub(*t) >= self.limits[v].window_ns)
            {
                self.used[v].pop_front();
            }
        }
        for (v, needed) in legs.iter().enumerate() {
            let cap = self.limits[v].capacity
                - if emergency {
                    0
                } else {
                    self.limits[v].emergency_reserve
                };
            if *needed && self.used[v].len() >= cap {
                return false;
            }
        }
        for (v, needed) in legs.iter().enumerate() {
            if *needed {
                self.used[v].push_back(now);
            }
        }
        true
    }
}

#[async_trait]
pub trait Submit: Send + Sync + 'static {
    async fn once(&self, o: &SignedLeg) -> Observation;
    /// Read-only pool warmup, run only by the permanent submit runtime.
    async fn warm(&self) -> Result<()> {
        Ok(())
    }
}
#[async_trait]
impl Submit for Transport {
    async fn once(&self, o: &SignedLeg) -> Observation {
        self.submit_once(o).await
    }
}
#[derive(Clone, Serialize, Deserialize)]
pub struct PreparedPair {
    pub intent: Intent,
    pub orders: [Option<SignedLeg>; 2],
}
#[derive(Clone)]
struct Lanes {
    entry: mpsc::Sender<SignedLeg>,
    exit: mpsc::Sender<SignedLeg>,
    emergency: mpsc::Sender<SignedLeg>,
}
#[derive(Clone)]
pub struct Dispatch {
    lanes: [Lanes; 2],
    journal: Journal,
    pub failed: Arc<AtomicBool>,
    submitted: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    budget: Arc<std::sync::Mutex<Budget>>,
}
fn sender(l: &Lanes, k: IntentKind) -> &mpsc::Sender<SignedLeg> {
    match k {
        IntentKind::Entry | IntentKind::EntryRetry => &l.entry,
        IntentKind::TakeProfit => &l.exit,
        IntentKind::Emergency => &l.emergency,
    }
}
impl Dispatch {
    pub fn start(
        transports: [Arc<dyn Submit>; 2],
        journal: Journal,
        results: crossbeam_channel::Sender<Observation>,
        limits: [RateLimit; 2],
    ) -> Result<Self> {
        for l in limits {
            anyhow::ensure!(
                l.window_ns > 0 && l.capacity > l.emergency_reserve && l.capacity <= 10000,
                "invalid verified rate allocation"
            );
        }
        let budget = Arc::new(std::sync::Mutex::new(Budget {
            limits,
            used: std::array::from_fn(|_| std::collections::VecDeque::new()),
        }));
        let failed = Arc::new(AtomicBool::new(false));
        let submitted = Arc::new(std::sync::Mutex::new(
            crate::journal::recover(&journal.path, false)?
                .into_iter()
                .filter(|r| r.kind == "durable_intent")
                .map(|r| r.id)
                .collect(),
        ));
        let mut lanes = Vec::new();
        for (vi, transport) in transports.into_iter().enumerate() {
            let (entry, mut er) = mpsc::channel::<SignedLeg>(20);
            let (exit, mut xr) = mpsc::channel::<SignedLeg>(20);
            let (emergency, mut ur) = mpsc::channel::<SignedLeg>(2);
            lanes.push(Lanes {
                entry,
                exit,
                emergency,
            });
            let j = journal.clone();
            let result = results.clone();
            let fail = failed.clone();
            std::thread::Builder::new().name(format!("http-submit-{vi}")).spawn(move||{
    let rt=tokio::runtime::Builder::new_current_thread().enable_all().build().expect("submit runtime");
    rt.block_on(async move{
     let pools=[Arc::new(Semaphore::new(20)),Arc::new(Semaphore::new(20)),Arc::new(Semaphore::new(2))];
     // Both venues' rate capacity was reserved atomically before this queue.
     let mut tasks=tokio::task::JoinSet::new();
     let mut warmups=tokio::task::JoinSet::new();
     let mut warm_tick=tokio::time::interval(std::time::Duration::from_secs(15));
     warm_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
     loop{
      if er.is_closed() && xr.is_closed() && ur.is_closed() && er.is_empty() && xr.is_empty() && ur.is_empty(){break;}
      let (order,lane)=tokio::select!{biased;
       o=ur.recv(),if !ur.is_closed() || !ur.is_empty()=>{if let Some(o)=o{(o,2)}else{continue;}},
       o=xr.recv(),if !xr.is_closed() || !xr.is_empty()=>{if let Some(o)=o{(o,1)}else{continue;}},
       o=er.recv(),if !er.is_closed() || !er.is_empty()=>{if let Some(o)=o{(o,0)}else{continue;}},
       Some(r)=tasks.join_next(),if !tasks.is_empty()=>{if r.is_err(){fail.store(true,Ordering::Release);}continue;},
       Some(r)=warmups.join_next(),if !warmups.is_empty()=>{if r.is_err(){fail.store(true,Ordering::Release);}continue;},
       _=warm_tick.tick(),if warmups.is_empty()=>{
        let warmer=transport.clone();
        // Same permanently driven runtime as POST, separate future, no order
        // semaphore/queue reservation. Ready orders are selected before this.
        warmups.spawn(async move{let _=tokio::time::timeout(std::time::Duration::from_secs(6),warmer.warm()).await;});
        continue;
       },else=>break};
      let transport=transport.clone();let j=j.clone();let result=result.clone();let fail=fail.clone();let pool=pools[lane].clone();
      tasks.spawn(async move{
       let _permit=pool.acquire_owned().await.expect("send pool");
       // The pair and both hashes are already durable. Any durable order is
       // query-only on recovery, including a crash just before this POST.
       // A second per-leg fsync would add delay without improving at-most-once.
       let obs=if crate::deadline::expired(&order,mono_ns(),utc_ns()) {crate::deadline::rejected(&order)} else {transport.once(&order).await};
       drop(_permit);
       if j.append(record(format!("{}-{}",order.intent.id(),vi),"observation",&obs).expect("serializable")).await.is_err(){fail.store(true,Ordering::Release);return;}
       if result.try_send(obs).is_err(){fail.store(true,Ordering::Release);}
      });
     }warmups.abort_all();while let Some(r)=tasks.join_next().await{if r.is_err(){fail.store(true,Ordering::Release);}}
    });
   })?;
        }
        Ok(Self {
            lanes: lanes.try_into().ok().expect("two venues"),
            journal,
            failed,
            submitted,
            budget,
        })
    }
    /// Called off the strategy thread. Acquire both queue capacities before making intent durable.
    pub async fn submit(&self, pair: PreparedPair) -> Result<()> {
        anyhow::ensure!(
            pair.intent.kind != IntentKind::Entry || pair.intent.attempt == 0,
            "entry cannot be retried"
        );
        anyhow::ensure!(
            self.submitted.lock().unwrap().insert(pair.intent.id()),
            "intent already consumed; query hashes, never resend"
        );
        anyhow::ensure!(
            !self.failed.load(Ordering::Acquire),
            "dispatcher failed closed"
        );
        let mut permits = Vec::with_capacity(2);
        loop {
            let reserved = self.budget.lock().unwrap().reserve(
                pair.orders.each_ref().map(Option::is_some),
                pair.intent.kind == IntentKind::Emergency,
                mono_ns(),
            );
            if reserved {
                break;
            }
            anyhow::ensure!(
                pair.intent.kind == IntentKind::EntryRetry,
                "pair rate budget exhausted; neither leg queued"
            );
            // Repeated missing-side attempts may reach the existing rate cap.
            // Wait only in this async job, never block quote/sign/other submit
            // lanes. An expired signal is durably rejected without a POST;
            // the strategy can then evaluate a fresh quote for another attempt.
            if pair
                .orders
                .iter()
                .flatten()
                .any(|o| crate::deadline::expired(o, mono_ns(), utc_ns()))
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        for vi in 0..2 {
            if pair.orders[vi].is_some() {
                permits.push((
                    vi,
                    sender(&self.lanes[vi], pair.intent.kind)
                        .clone()
                        .try_reserve_owned()
                        .map_err(|_| anyhow::anyhow!("submit queue full"))?,
                ));
            }
        }
        self.journal
            .append(record(pair.intent.id(), "durable_intent", &pair)?)
            .await?;
        // A common decision after WAL delay suppresses both legs before either is queued.
        let expired = pair
            .orders
            .iter()
            .flatten()
            .any(|o| crate::deadline::expired(o, mono_ns(), utc_ns()));
        for (vi, permit) in permits {
            let mut order = pair.orders[vi].as_ref().unwrap().clone();
            if expired {
                order.deadline_ns = 1;
            }
            permit.send(order);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reconcile::Status;
    struct Mock {
        starts: crossbeam_channel::Sender<(u64, u64)>,
    }
    #[async_trait]
    impl Submit for Mock {
        async fn once(&self, o: &SignedLeg) -> Observation {
            let n = mono_ns();
            self.starts.send((o.intent.key.tier as u64, n)).unwrap();
            if o.intent.key.tier == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(5000)).await;
            }
            Observation {
                venue: o.venue,
                hash: o.hash.clone(),
                status: Status::Accepted,
                send_ns: n,
                response_ns: mono_ns(),
                http: Some(200),
                response: serde_json::json!({}),
            }
        }
    }
    fn pair(t: u8) -> PreparedPair {
        let i = Intent {
            key: PairKey {
                window: 0,
                direction: Direction::PredictYes,
                tier: t,
            },
            kind: IntentKind::Entry,
            attempt: 0,
            legs: [
                Some(Leg {
                    venue: Venue::Predict,
                    outcome: 0,
                    quantity: FIVE,
                    price: UNIT / 2,
                    cash_reserved: 3 * UNIT,
                    entry_cash: None,
                }),
                Some(Leg {
                    venue: Venue::Poly,
                    outcome: 1,
                    quantity: FIVE,
                    price: UNIT / 3,
                    cash_reserved: 2 * UNIT,
                    entry_cash: None,
                }),
            ],
            policy: ExitPolicy::Settlement,
            config_version: 1,
            signal_ns: mono_ns(),
            fill_based_tp: false,
            retry_missing_entry: false,
            signal_utc_ns: utc_ns(),
        };
        PreparedPair {
            intent: i,
            orders: std::array::from_fn(|v| {
                Some(SignedLeg {
                    venue: if v == 0 { Venue::Predict } else { Venue::Poly },
                    hash: format!("{t}-{v}"),
                    body: "{}".into(),
                    intent: i,
                    leg: i.legs[v].unwrap(),
                    signed_ns: mono_ns(),
                    deadline_ns: 0,
                    deadline_utc_ns: 0,
                })
            }),
        }
    }
    #[tokio::test]
    async fn rate_limited_retry_expires_without_post_or_fatal_pause() {
        let dir = tempfile::tempdir().unwrap();
        let (j, _) = Journal::start(&dir.path().join("wal")).unwrap();
        let (st, sr) = crossbeam_channel::bounded(8);
        let (rt, rr) = crossbeam_channel::bounded(8);
        let dp = Dispatch::start(
            [
                Arc::new(Mock { starts: st.clone() }),
                Arc::new(Mock { starts: st }),
            ],
            j,
            rt,
            [RateLimit {
                window_ns: UNIT,
                capacity: 2,
                emergency_reserve: 1,
            }; 2],
        )
        .unwrap();
        dp.submit(pair(1)).await.unwrap();
        for _ in 0..2 {
            rr.recv_timeout(std::time::Duration::from_secs(2)).unwrap();
        }
        let mut retry = pair(2);
        retry.intent.kind = IntentKind::EntryRetry;
        retry.intent.attempt = 1;
        retry.intent.legs[1] = None;
        retry.orders[1] = None;
        let o = retry.orders[0].as_mut().unwrap();
        o.intent = retry.intent;
        o.deadline_ns = mono_ns() + 30_000_000;
        dp.submit(retry).await.unwrap();
        let rejected = rr.recv_timeout(std::time::Duration::from_secs(2)).unwrap();
        assert_eq!(rejected.status, Status::Rejected);
        assert_eq!(rejected.send_ns, 0);
        assert_eq!(rejected.response["http_attempted"], false);
        assert_eq!(sr.try_iter().count(), 2);
        assert!(!dp.failed.load(Ordering::Acquire));
        let rows = crate::journal::recover(&dir.path().join("wal"), false).unwrap();
        assert_eq!(
            rows.iter().filter(|r| r.kind == "durable_intent").count(),
            2
        );
    }
    #[tokio::test]
    async fn expired_pair_is_durable_but_neither_leg_reaches_transport() {
        let d = tempfile::tempdir().unwrap();
        let (j, _) = Journal::start(&d.path().join("j")).unwrap();
        let (st, sr) = crossbeam_channel::bounded(4);
        let (rt, rr) = crossbeam_channel::bounded(4);
        let dp = Dispatch::start(
            [
                Arc::new(Mock { starts: st.clone() }),
                Arc::new(Mock { starts: st }),
            ],
            j,
            rt,
            [RateLimit {
                window_ns: UNIT,
                capacity: 24,
                emergency_reserve: 2,
            }; 2],
        )
        .unwrap();
        let mut p = pair(1);
        p.orders[0].as_mut().unwrap().deadline_ns = 1;
        dp.submit(p).await.unwrap();
        for _ in 0..2 {
            let o = rr.recv_timeout(std::time::Duration::from_secs(2)).unwrap();
            assert_eq!(o.status, Status::Rejected);
            assert_eq!(o.send_ns, 0);
            assert_eq!(o.response["http_attempted"], false);
        }
        assert!(sr.try_recv().is_err());
    }
    #[tokio::test]
    async fn slow_response_does_not_serialize_next_tier() {
        let d = tempfile::tempdir().unwrap();
        let (j, _) = Journal::start(&d.path().join("j")).unwrap();
        let (st, sr) = crossbeam_channel::bounded(20);
        let (rt, rr) = crossbeam_channel::bounded(20);
        let dp = Dispatch::start(
            [
                Arc::new(Mock { starts: st.clone() }),
                Arc::new(Mock { starts: st }),
            ],
            j,
            rt,
            [RateLimit {
                window_ns: UNIT,
                capacity: 24,
                emergency_reserve: 2,
            }; 2],
        )
        .unwrap();
        dp.submit(pair(0)).await.unwrap();
        dp.submit(pair(1)).await.unwrap();
        assert!(dp.submit(pair(1)).await.is_err());
        let mut starts = Vec::new();
        for _ in 0..4 {
            starts.push(sr.recv_timeout(std::time::Duration::from_secs(2)).unwrap());
        }
        let first = starts.iter().map(|x| x.1).min().unwrap();
        assert!(
            starts
                .iter()
                .filter(|x| x.0 == 1)
                .all(|x| x.1 - first < 400_000_000)
        );
        for _ in 0..4 {
            rr.recv_timeout(std::time::Duration::from_secs(7)).unwrap();
        }
        assert!(!dp.failed.load(Ordering::Acquire));
    }
}
