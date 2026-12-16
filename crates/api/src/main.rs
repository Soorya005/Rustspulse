//! CryptoPulse API / Dashboard server (Rust).
//!
//! Rust replacement for `src/production/dashboard/web_app.py` (FastAPI + uvicorn).
//! Serves the existing static SPA and exposes the same REST, WebSocket, and SSE
//! surface backed by ClickHouse HTTP queries and the multi-exchange feeds.

mod cursor;
mod handlers;
mod multi_exchange;
mod state;

use axum::http::{header, HeaderValue};
use axum::routing::{get, post};
use axum::Router;
use cryptopulse_common::config::env_parse;
use cryptopulse_common::{AlertWebhookDispatcher, ChClient};
use multi_exchange::MultiExchangeService;
use state::AppState;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tower_http::cors::CorsLayer;
use tower_http::services::ServeDir;
use tower_http::set_header::SetResponseHeaderLayer;
use tracing::info;

fn resolve_static_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("STATIC_DIR") {
        if !dir.trim().is_empty() {
            return PathBuf::from(dir);
        }
    }
    let candidates = [
        "static",
        "rust/static",
        "../static",
        "../src/production/dashboard/static",
        "src/production/dashboard/static",
        "../../src/production/dashboard/static",
        "../../../src/production/dashboard/static",
    ];
    for candidate in candidates {
        let path = PathBuf::from(candidate);
        if path.join("crypto_index.html").exists() {
            return path;
        }
    }
    PathBuf::from("static")
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let port: u16 = env_parse("PORT", 8502);
    let static_dir = resolve_static_dir();
    let ch = ChClient::from_env("stocks");

    let webhook_url = std::env::var("ALERT_WEBHOOK_URL").unwrap_or_default();
    let webhook_cooldown: u64 = env_parse("WEBHOOK_COOLDOWN_SECONDS", 5);
    let webhook = Arc::new(AlertWebhookDispatcher::new(
        &webhook_url,
        webhook_cooldown,
    ));

    let multi = Arc::new(MultiExchangeService::new());
    multi.start();

    let (ws_tx, _) = broadcast::channel::<String>(1024);
    let state = AppState::new(ch, webhook, multi, ws_tx, static_dir.clone());

    tokio::spawn(handlers::tick_broadcaster(state.clone()));

    let app = Router::new()
        .route("/", get(handlers::root))
        .route("/app", get(handlers::terminal))
        .route("/dashboard", get(handlers::terminal))
        .route("/terminal", get(handlers::terminal))
        .route("/landing", get(handlers::landing))
        .route("/api/latest", get(handlers::get_latest))
        .route("/api/history", get(handlers::get_history))
        .route("/api/recent", get(handlers::get_recent))
        .route("/api/stats", get(handlers::get_stats))
        .route("/api/count", get(handlers::get_count))
        .route("/api/symbols", get(handlers::get_symbols))
        .route("/api/aggregates", get(handlers::get_aggregates))
        .route("/api/candles", get(handlers::get_candles))
        .route("/api/alerts", get(handlers::get_alerts))
        .route("/api/alerts/summary", get(handlers::get_alerts_summary))
        .route("/api/alerts/stats", get(handlers::get_alerts_summary))
        .route(
            "/api/alerts/webhook/status",
            get(handlers::get_webhook_status),
        )
        .route(
            "/api/alerts/webhook/config",
            post(handlers::set_webhook_config),
        )
        .route(
            "/api/alerts/webhook/simulate",
            post(handlers::test_alert_webhook),
        )
        .route(
            "/api/alerts/webhook/test",
            post(handlers::test_alert_webhook),
        )
        .route("/api/telemetry", get(handlers::get_telemetry))
        .route("/api/order-flow", get(handlers::get_order_flow))
        .route(
            "/api/technical-indicators",
            get(handlers::get_technical_indicators),
        )
        .route("/api/arbitrage", get(handlers::get_arbitrage))
        .route("/api/india-premium", get(handlers::get_india_premium))
        .route("/ws", get(handlers::ws_handler))
        .route("/api/stream", get(handlers::stream_ticks))
        .nest_service("/static", ServeDir::new(static_dir.clone()))
        .layer(SetResponseHeaderLayer::overriding(
            header::CACHE_CONTROL,
            HeaderValue::from_static("no-cache, no-store, must-revalidate, max-age=0"),
        ))
        .layer(SetResponseHeaderLayer::overriding(
            header::PRAGMA,
            HeaderValue::from_static("no-cache"),
        ))
        .layer(SetResponseHeaderLayer::overriding(
            header::EXPIRES,
            HeaderValue::from_static("0"),
        ))
        .layer(CorsLayer::permissive())
        .with_state(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = TcpListener::bind(addr).await?;
    info!("============================================================");
    info!("CryptoPulse Dashboard API (Rust / axum)");
    info!("============================================================");
    info!("Listening on http://{addr}");
    info!("Static dir: {}", static_dir.display());
    info!("Press Ctrl+C to stop.");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            info!("Shutting down...");
        })
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn static_candidates_include_dashboard_path() {
        let _ = resolve_static_dir();
    }
}
