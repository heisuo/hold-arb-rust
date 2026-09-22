//! Isolated diagnostic: production Ring code and arbd's bounded drain/wait policy.
//! Does not open production IPC paths, read credentials, or submit orders.
use anyhow::{Result, ensure};
use hold_arb::{ipc::Ring, types::*};
use serde_json::json;
use std::{
    path::PathBuf,
    process::{Command, Stdio},
    time::Duration,
};

fn summary(mut values: Vec<u64>) -> serde_json::Value {
    values.sort_unstable();
    if values.is_empty() {
        return json!({"count":0});
    }
    let at = |p: usize| values[(values.len() - 1) * p / 1000] as f64 / 1000.0;
    json!({"count":values.len(),"p50_us":at(500),"p95_us":at(950),
        "p99_us":at(990),"p999_us":at(999),"max_us":*values.last().unwrap() as f64/1000.0,
        "over_100us":values.iter().filter(|&&n|n>100_000).count(),
        "over_1ms":values.iter().filter(|&&n|n>1_000_000).count()})
}

fn producer(dir: PathBuf, venue: usize, bursts: bool, seconds: u64) -> Result<()> {
    let mut ring = Ring::create(&dir.join(format!("{venue}.ring")), 65536)?;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let start = loop {
        if let Ok(text) = std::fs::read_to_string(dir.join("go")) {
            break text.parse::<u64>()?;
        }
        ensure!(
            std::time::Instant::now() < deadline,
            "startup handshake timed out"
        );
        std::thread::sleep(Duration::from_millis(1));
    };
    let interval = if venue == 0 {
        50_000_000
    } else if bursts {
        20_000_000
    } else {
        1_000_000
    };
    let batch = if venue == 1 && bursts { 20 } else { 1 };
    let groups = seconds * UNIT / interval;
    let mut seq = 0;
    let mut late = Vec::with_capacity(groups as usize);
    for g in 0..groups {
        let due = start + g * interval;
        let now = mono_ns();
        if now < due {
            std::thread::sleep(Duration::from_nanos(due - now));
        }
        late.push(mono_ns().saturating_sub(due));
        for _ in 0..batch {
            let f = Frame {
                schema: SCHEMA,
                venue: venue as u64,
                seq,
                published_ns: mono_ns(),
                ..Default::default()
            };
            ensure!(ring.push(f), "diagnostic queue overflow");
            seq += 1;
        }
    }
    std::fs::write(
        dir.join(format!("{venue}.done")),
        serde_json::to_vec(&json!({
        "sent":seq,"dropped":ring.stats().0,"producer_schedule_lateness":summary(late)}))?,
    )?;
    Ok(())
}

fn run(bursts: bool, seconds: u64) -> Result<serde_json::Value> {
    let dir = tempfile::Builder::new()
        .prefix("hold-arb-ipc-probe-")
        .tempdir_in("/dev/shm")?;
    let exe = std::env::current_exe()?;
    let mut children = Vec::new();
    for v in 0..2 {
        children.push(
            Command::new(&exe)
                .arg("producer")
                .arg(dir.path())
                .arg(v.to_string())
                .arg(if bursts { "burst" } else { "steady" })
                .arg(seconds.to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .spawn()?,
        );
    }
    let result = (|| -> Result<serde_json::Value> {
        let mut rings: [Option<Ring>; 2] = [None, None];
        let deadline = std::time::Instant::now() + Duration::from_secs(8);
        while rings.iter().any(Option::is_none) {
            for (v, r) in rings.iter_mut().enumerate() {
                if r.is_none() {
                    *r = Ring::open(&dir.path().join(format!("{v}.ring"))).ok();
                }
            }
            ensure!(
                std::time::Instant::now() < deadline,
                "producer failed to create ring"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        let mut rings = rings.map(Option::unwrap);
        let start = mono_ns() + 100_000_000;
        std::fs::write(dir.path().join("go"), start.to_string())?;
        let target = [seconds * 20, seconds * 1000];
        let mut samples: [Vec<u64>; 2] =
            std::array::from_fn(|v| Vec::with_capacity(target[v] as usize));
        let mut totals = [0u64; 2];
        let mut backlog = [0u64; 2];
        let mut waits = 0;
        while totals != target {
            ensure!(
                mono_ns() < start + (seconds + 5) * UNIT,
                "consumer timed out"
            );
            let mut received = false;
            for v in 0..2 {
                backlog[v] = backlog[v].max(rings[v].stats().2);
                for _ in 0..256 {
                    let Some(f) = rings[v].pop() else {
                        break;
                    };
                    let read_at = mono_ns();
                    ensure!(
                        f.seq == totals[v] && f.venue == v as u64,
                        "frame missing or corrupted"
                    );
                    received = true;
                    totals[v] += 1;
                    // First second warms mappings and scheduler; every subsequent frame counts.
                    if f.published_ns >= start + UNIT {
                        samples[v].push(read_at - f.published_ns);
                    }
                }
            }
            if !received {
                waits += 1;
                rings[0].wait(100);
            }
        }
        let dropped = rings.each_ref().map(|r| r.stats().0);
        Ok(
            json!({"scenario":if bursts {"poly_20_frame_bursts_every_20ms"}else{"steady"},
            "seconds":seconds,"warmup_seconds":1,"producer_processes":2,
            "consumer_processes":1,"predict_hz":20,"poly_average_hz":1000,
            "consumer_wait_us":100,"wakeup_ring":"predict","max_batch_per_venue":256,
            "received":totals,"dropped":dropped,"max_backlog":backlog,"idle_waits":waits,
            "predict_publish_to_read":summary(std::mem::take(&mut samples[0])),
            "poly_publish_to_read":summary(std::mem::take(&mut samples[1]))}),
        )
    })();
    for child in &mut children {
        if result.is_err() {
            let _ = child.kill();
        }
        ensure!(
            child.wait()?.success() || result.is_err(),
            "producer exited unsuccessfully"
        );
    }
    let mut result = result?;
    for v in 0..2 {
        result[format!("producer_{v}")] =
            serde_json::from_slice(&std::fs::read(dir.path().join(format!("{v}.done")))?)?;
    }
    Ok(result)
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    if args.get(1).is_some_and(|s| s == "producer") {
        return producer(
            PathBuf::from(&args[2]),
            args[3].parse()?,
            args[4] == "burst",
            args[5].parse()?,
        );
    }
    let seconds = args.get(1).map(|s| s.parse()).transpose()?.unwrap_or(15);
    ensure!(
        (2..=25).contains(&seconds),
        "duration must be 2..25 seconds per scenario"
    );
    let result = json!({"mode":"ISOLATED_CROSS_PROCESS_IPC_DIAGNOSTIC","utc_ns":utc_ns(),
        "production_services_untouched":true,"real_orders":0,
        "measurement":"immediately before Ring.push to immediately after Ring.pop using CLOCK_MONOTONIC",
        "excludes":["exchange/network latency","WS parsing","strategy computation","signing and orders"],
        "limitation":"synthetic producers with production ring/drain/wait code; not timestamps from running marketd/arbd",
        "scenarios":[run(false,seconds)?,run(true,seconds)?]});
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}
