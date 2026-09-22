use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use hold_arb::{
    archive::{ArchiveEvent, Recorder},
    config::Config,
    ipc::Ring,
    market::{self, Parser},
    telemetry,
    types::*,
};
use std::{
    cell::RefCell,
    collections::HashMap,
    path::PathBuf,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

#[derive(Clone)]
struct Output {
    ring: Rc<RefCell<Ring>>,
    rec: Option<Recorder>,
    health: Rc<RefCell<FeedHealth>>,
}
#[derive(Default, serde::Serialize)]
struct FeedHealth {
    frames: u64,
    gaps: u64,
    connections: u64,
    resyncs: u64,
    discovery_failures: u64,
    latest_event: String,
    windows: std::collections::BTreeMap<u64, WindowHealth>,
}
#[derive(Default, serde::Serialize)]
struct WindowHealth {
    frames: u64,
    last_recv_ns: [u64; 2],
    valid: [bool; 2],
    invalid_since_ns: [u64; 2],
    end: u64,
}
impl Output {
    fn archive(&self, event: ArchiveEvent) {
        if let Some(rec) = &self.rec {
            rec.send(event);
        }
    }
    fn emit(&self, mut f: Frame) {
        f.boot = self.ring.borrow().boot;
        let _ = self.ring.borrow_mut().push(f);
        if self.rec.is_some() {
            self.archive(ArchiveEvent::Frame(f));
        }
        let mut h = self.health.borrow_mut();
        h.frames += 1;
        let w = h.windows.entry(f.window).or_default();
        w.frames += 1;
        w.last_recv_ns = f.books.map(|b| b.recv_ns);
        w.valid = f.books.map(|b| b.valid != 0);
        for i in 0..2 {
            if w.valid[i] {
                w.invalid_since_ns[i] = 0;
            } else if w.invalid_since_ns[i] == 0 {
                w.invalid_since_ns[i] = utc_ns();
            }
        }
        w.end = f.end;
    }
    fn event(&self, m: &Market, k: &str, d: &str) {
        {
            let mut h = self.health.borrow_mut();
            match k {
                "gap" => h.gaps += 1,
                "connected" => h.connections += 1,
                "resync_state" => h.resyncs += 1,
                _ => {}
            }
            h.latest_event = format!("{} {k}: {d}", m.slug).chars().take(400).collect();
        }
        if self.rec.is_none() {
            return;
        }
        self.archive(ArchiveEvent::Event {
            venue: m.venue.name().into(),
            slug: m.slug.clone(),
            kind: k.into(),
            detail: d.into(),
        });
    }
}
async fn stream(m: Market, key: String, out: Output, stop: Arc<AtomicBool>) -> Result<()> {
    let mut epoch = 0;
    while utc_ns() / UNIT < m.end + 10 && !stop.load(Ordering::Relaxed) {
        epoch += 1;
        let mut parser = Parser::new(m.clone(), epoch);
        out.emit(parser.invalid());
        let result=async {
   let url=if m.venue==Venue::Predict{"wss://ws.predict.fun/ws"}else{"wss://ws-subscriptions-clob.polymarket.com/ws/market"};let mut req=url.into_client_request()?;
   if m.venue==Venue::Predict{req.headers_mut().insert("x-api-key",key.parse()?);}
   let(mut ws,_)=tokio::time::timeout(std::time::Duration::from_secs(15),connect_async(req)).await??;
   let sub=if m.venue==Venue::Predict{serde_json::json!({"method":"subscribe","requestId":1,"params":[format!("predictOrderbook/{}",m.market_id)]})}else{serde_json::json!({"type":"market","assets_ids":m.tokens,"initial_dump":true})};ws.send(Message::Text(sub.to_string().into())).await?;out.event(&m,"connected",&epoch.to_string());
   let mut ping=tokio::time::interval(std::time::Duration::from_secs(10));let mut tick=tokio::time::interval(std::time::Duration::from_secs(1));let connected=mono_ns();let mut last_book=connected;let mut initially_ready=false;
   loop{tokio::select!{
    _=tick.tick()=>{if utc_ns()/UNIT>=m.end+10||stop.load(Ordering::Relaxed){return Ok::<(),anyhow::Error>(());}anyhow::ensure!(mono_ns()-last_book<45*UNIT,"book timeout");anyhow::ensure!(initially_ready||mono_ns()-connected<20*UNIT,"initial snapshot timeout");anyhow::ensure!(parser.pending_since.iter().all(|t|*t==0||mono_ns()-*t<3*UNIT),"resnapshot timeout");},
    _=ping.tick()=>{if m.venue==Venue::Poly{ws.send(Message::Text("PING".into())).await?;}},
    msg=ws.next()=>{let msg=msg.ok_or_else(||anyhow::anyhow!("socket closed"))??;let recv=utc_ns();let mono=mono_ns();match msg{
     Message::Text(text)=>{if text=="PONG"{continue;}let v:serde_json::Value=serde_json::from_str(&text)?;let events=if let Some(a)=v.as_array(){a.clone()}else{vec![v]};for e in events{
       if e["topic"]=="heartbeat"{ws.send(Message::Text(serde_json::json!({"method":"heartbeat","data":e["data"]}).to_string().into())).await?;continue;}
       anyhow::ensure!(e["type"]!="R"||e["success"]!=false,"subscription rejected");
       let before=parser.pending_since;if let Some(f)=parser.event(&e,recv,mono)?{last_book=mono;initially_ready|=parser.books.iter().all(|b|b.ready);if before!=parser.pending_since{out.event(&m,"resync_state",if parser.pending_since==[0;2]{"ready"}else{"pending snapshot"});}out.emit(f);}
     }},Message::Ping(p)=>ws.send(Message::Pong(p)).await?,Message::Close(_)=>anyhow::bail!("socket closed"),_=>{}
    }}
   }}
  }.await;
        out.emit(parser.invalid());
        if let Err(e) = result {
            let safe = e.to_string().replace(&key, "[REDACTED]");
            out.event(&m, "gap", &safe.chars().take(300).collect::<String>());
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
    Ok(())
}
async fn venue_main(
    c: Config,
    v: Venue,
    key: String,
    rec: Option<Recorder>,
    stop: Arc<AtomicBool>,
) -> Result<()> {
    let ring = Ring::create(
        &c.ipc_dir.join(format!("{}.ring", v.name())),
        c.collector.ring_capacity,
    )?;
    let out = Output {
        ring: Rc::new(RefCell::new(ring)),
        rec,
        health: Rc::new(RefCell::new(FeedHealth::default())),
    };
    let http = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()?;
    let mut jobs = HashMap::new();
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
    while !stop.load(Ordering::Relaxed) {
        tick.tick().await;
        let now = utc_ns() / UNIT;
        let start = now / 300 * 300;
        for w in [
            Some(start),
            if start + 300 - now <= c.collector.prewarm_seconds {
                Some(start + 300)
            } else {
                None
            },
        ]
        .into_iter()
        .flatten()
        {
            if jobs.contains_key(&w) {
                continue;
            }
            let http = http.clone();
            let key = key.clone();
            let output = out.clone();
            let stop = stop.clone();
            let metadata_dir = c.data_dir.join("markets");
            let j = tokio::task::spawn_local(async move {
                while utc_ns() / UNIT < w + 300 && !stop.load(Ordering::Relaxed) {
                    match market::discover(&http, v, w, &key).await {
                        Ok(m) => {
                            if output.rec.is_some() {
                                output.archive(ArchiveEvent::Market(Box::new(m.clone())));
                            }
                            // Filesystem metadata publication is off the WS receiver's runtime.
                            let mm = m.clone();
                            let p = metadata_dir.join(format!("{}-{}.json", v.name(), w));
                            tokio::task::spawn_blocking(move || telemetry::atomic_json(&p, &mm))
                                .await??;
                            return stream(m, key, output, stop).await;
                        }
                        Err(_) => {
                            output.health.borrow_mut().discovery_failures += 1;
                            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                        }
                    }
                }
                Ok(())
            });
            jobs.insert(w, j);
        }
        let old: Vec<u64> = jobs.keys().copied().filter(|w| now > *w + 310).collect();
        for w in old {
            if let Some(j) = jobs.remove(&w) {
                j.abort();
            }
        }
        // This heartbeat I/O also runs outside the receiver thread.
        let dir = c.data_dir.clone();
        let stats = out.ring.borrow().stats();
        let dropped = out
            .rec
            .as_ref()
            .map_or(0, |r| r.dropped.load(Ordering::Relaxed));
        let failed = out
            .rec
            .as_ref()
            .map_or(0, |r| r.failed.load(Ordering::Relaxed));
        let archive_enabled = out.rec.is_some();
        // Only constant-size counters and at most current/next/just-ended health remain.
        // Quote prices/quantities never enter the health file.
        let health = {
            let mut h = out.health.borrow_mut();
            h.windows.retain(|_, w| now <= w.end + 10);
            serde_json::to_value(&*h)?
        };
        tokio::task::spawn_blocking(move || {
            telemetry::heartbeat(
                &dir,
                &format!("marketd-{}", v.name()),
                serde_json::json!({
                    "ipc_dropped":stats.0,"backlog":stats.2,"archive_enabled":archive_enabled,
                    "archive_dropped":dropped,"archive_failed":failed,"feed":health
                }),
            )
        })
        .await??;
    }
    for j in jobs.into_values() {
        j.abort();
    }
    Ok(())
}
fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let p = PathBuf::from(
        args.get(1)
            .map(String::as_str)
            .unwrap_or("config.local.toml"),
    );
    let c = Config::load(&p)?;
    hold_arb::read_budget::init(&c.ipc_dir)?;
    let key = std::env::var("PREDICT_API_KEY")
        .map_err(|_| anyhow::anyhow!("marketd needs PREDICT_API_KEY only, never a signing key"))?;
    let duration = args.get(2).and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    let stop = Arc::new(AtomicBool::new(false));
    let rec = if c.collector.archive_enabled {
        Some(Recorder::start(
            &c.data_dir.join("history"),
            c.collector.archive_queue,
            c.collector.rounds_per_archive,
            c.collector.min_free_bytes,
        )?)
    } else {
        None
    };
    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut threads = Vec::new();
    for v in [Venue::Predict, Venue::Poly] {
        let c = c.clone();
        let key = key.clone();
        let rec = rec.clone();
        let stop = stop.clone();
        let done_tx = done_tx.clone();
        threads.push(
            std::thread::Builder::new()
                .name(format!("ws-{}", v.name()))
                .spawn(move || {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()?;
                        tokio::task::LocalSet::new().block_on(&rt, venue_main(c, v, key, rec, stop))
                    }));
                    let ok = matches!(&result, Ok(Ok(())));
                    let _ = done_tx.send((v.name(), ok));
                    match result {
                        Ok(r) => r,
                        Err(_) => anyhow::bail!("receiver panic"),
                    }
                })?,
        );
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let unexpected = rt.block_on(async {
        tokio::select! {
            _ = async { if duration > 0 { tokio::time::sleep(std::time::Duration::from_secs(duration)).await; }
                else { std::future::pending::<()>().await; } } => None,
            _ = tokio::signal::ctrl_c() => None,
            ended = done_rx.recv() => ended,
        }
    });
    stop.store(true, Ordering::Relaxed);
    for t in threads {
        t.join().map_err(|_| anyhow::anyhow!("receiver panic"))??;
    }
    if let Some(rec) = rec {
        rec.finish()?;
    }
    anyhow::ensure!(
        unexpected.is_none(),
        "receiver terminated unexpectedly: {unexpected:?}"
    );
    Ok(())
}
