use hold_arb::{ipc::Ring, types::*};
fn main() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("bench.ring");
    let mut w = Ring::create(&p, 1024).unwrap();
    let mut r = Ring::open(&p).unwrap();
    let mut times = Vec::with_capacity(100_000);
    for n in 0..100_000 {
        let start = mono_ns();
        assert!(w.push(Frame {
            seq: n,
            ..Default::default()
        }));
        assert_eq!(r.pop().unwrap().seq, n);
        times.push(mono_ns() - start);
    }
    times.sort_unstable();
    println!(
        "IPC same-thread microbenchmark ns: p50={} p95={} p99={} max={}; NOT end-to-end or cross-process",
        times[50_000],
        times[95_000],
        times[99_000],
        times.last().unwrap()
    );
}
