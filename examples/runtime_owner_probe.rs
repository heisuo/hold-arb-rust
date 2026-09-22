//! Local HTTP-only reproduction: reuse a pool whose owning runtime is not driven.
use std::{
    io::{Read, Write},
    net::TcpListener,
    time::Duration,
};
fn main() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let url = format!("http://{}/", listener.local_addr()?);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { break };
            std::thread::spawn(move || {
                loop {
                    let mut bytes = Vec::new();
                    let mut b = [0u8; 1];
                    while !bytes.ends_with(b"\r\n\r\n") {
                        if s.read_exact(&mut b).is_err() {
                            return;
                        }
                        bytes.push(b[0]);
                    }
                    if s.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok",
                    )
                    .is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    let owner = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(300))
        .build()?;
    owner.block_on(async { client.get(&url).send().await?.bytes().await })?;
    let other = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let reused = other.block_on(async { client.get(&url).send().await?.bytes().await });
    let fresh = other.block_on(async {
        reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_millis(300))
            .build()?
            .get(&url)
            .send()
            .await?
            .bytes()
            .await
    });
    let resumed = owner.block_on(async { client.get(&url).send().await?.bytes().await });
    println!(
        "{}",
        serde_json::json!({"network":"localhost_only","orders_submitted":0,"warm_on_owner_ok":true,"reuse_with_owner_not_driven_error":reused.err().map(|e|e.to_string()),"fresh_on_other_ok":fresh.is_ok(),"reuse_after_owner_resumed_ok":resumed.is_ok()})
    );
    Ok(())
}
