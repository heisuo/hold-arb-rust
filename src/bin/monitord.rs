//! Isolated display process: no exchange clients, credentials, or write access to trading data.
use arc_swap::ArcSwap;
use axum::{
    Router,
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use hold_arb::monitor::Projection;
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
#[derive(Default)]
struct Cache {
    state: Bytes,
    pages: Vec<Bytes>,
}
type Shared = Arc<ArcSwap<Cache>>;
fn response(body: Bytes, mime: &'static str) -> Response {
    ([("content-type",mime),("cache-control","no-store"),("x-content-type-options","nosniff"),("content-security-policy","default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")],body).into_response()
}
async fn state(State(cache): State<Shared>) -> Response {
    response(cache.load().state.clone(), "application/json")
}
async fn history(State(cache): State<Shared>, Path(page): Path<usize>) -> Response {
    let c = cache.load();
    match page.checked_sub(1).and_then(|n| c.pages.get(n)) {
        Some(b) => response(b.clone(), "application/json"),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let root = PathBuf::from(
        args.get(1)
            .map(String::as_str)
            .unwrap_or("/var/lib/hold-arb"),
    );
    let rings = PathBuf::from(
        args.get(2)
            .map(String::as_str)
            .unwrap_or("/dev/shm/hold-arb"),
    );
    let port: u16 = args.get(3).map(String::as_str).unwrap_or("18790").parse()?;
    let cache = Arc::new(ArcSwap::from_pointee(Cache {
        state: Bytes::from_static(b"{\"warming\":true}"),
        pages: Vec::new(),
    }));
    let writer = cache.clone();
    std::thread::Builder::new()
        .name("monitor-projection".into())
        .spawn(move || {
            let mut projection = Projection::new(root, rings);
            loop {
                let start = Instant::now();
                let snapshot = projection.snapshot();
                if let (Ok(state), Ok(pages)) = (
                    serde_json::to_vec(&snapshot.state),
                    snapshot
                        .history
                        .iter()
                        .map(serde_json::to_vec)
                        .collect::<Result<Vec<_>, _>>(),
                ) {
                    writer.store(Arc::new(Cache {
                        state: Bytes::from(state),
                        pages: pages.into_iter().map(Bytes::from).collect(),
                    }));
                }
                std::thread::sleep(
                    Duration::from_secs(1)
                        .saturating_sub(start.elapsed())
                        .max(Duration::from_millis(50)),
                );
            }
        })?;
    let app = Router::new()
        .route(
            "/",
            get(|| async {
                response(
                    Bytes::from_static(include_bytes!("../../web/monitor/index.html")),
                    "text/html; charset=utf-8",
                )
            }),
        )
        .route(
            "/app.js",
            get(|| async {
                response(
                    Bytes::from_static(include_bytes!("../../web/monitor/app.js")),
                    "text/javascript; charset=utf-8",
                )
            }),
        )
        .route(
            "/style.css",
            get(|| async {
                response(
                    Bytes::from_static(include_bytes!("../../web/monitor/style.css")),
                    "text/css; charset=utf-8",
                )
            }),
        )
        .route("/api/state", get(state))
        .route("/api/history/{page}", get(history))
        .with_state(cache);
    // Always loopback. Only the authenticated HTTPS proxy is publicly reachable.
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)).await?;
    axum::serve(listener, app).await?;
    Ok(())
}
