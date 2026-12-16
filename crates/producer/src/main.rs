//! Real-Time Crypto Producer (Rust)
//!
//! Rust port of `src/production/producer/crypto_producer.py`:
//! streams real-time cryptocurrency prices from the public Coinbase WebSocket
//! feed to Kafka, enriched inline with USD/INR exchange rates.
//!
//! Symbols: BTC, ETH, SOL, XRP, DOGE, LTC (vs USD)

use chrono::{SecondsFormat, Utc};
use cryptopulse_common::config::{env_or, env_parse};
use cryptopulse_common::ExchangeRateManager;
use futures_util::{SinkExt, StreamExt};
use kafka::producer::{Producer, Record, RequiredAcks};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{error, info, warn};
use uuid::Uuid;

const KAFKA_TOPIC: &str = "stock-ticks";
const DEFAULT_WS_URL: &str = "wss://ws-feed.exchange.coinbase.com";
const PRODUCTS: [&str; 6] = [
    "BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD", "DOGE-USD", "LTC-USD",
];

fn symbol_name(product_id: &str) -> String {
    match product_id {
        "BTC-USD" => "BTC".to_string(),
        "ETH-USD" => "ETH".to_string(),
        "SOL-USD" => "SOL".to_string(),
        "XRP-USD" => "XRP".to_string(),
        "DOGE-USD" => "DOGE".to_string(),
        "LTC-USD" => "LTC".to_string(),
        other => other.replace("-USD", ""),
    }
}

fn parse_number(data: &Value, key: &str) -> Option<f64> {
    match data.get(key) {
        Some(Value::String(s)) => s.trim().parse::<f64>().ok(),
        Some(Value::Number(n)) => n.as_f64(),
        _ => None,
    }
    .filter(|v| v.is_finite())
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

/// Parse and transform a Coinbase WebSocket ticker message into a dual-currency tick.
/// Returns `(partition_key, serialized_json, tick_json)`.
async fn process_ticker_message(
    message: &str,
    rate_mgr: &ExchangeRateManager,
) -> Option<(String, String, Value)> {
    let data: Value = match serde_json::from_str(message) {
        Ok(v) => v,
        Err(e) => {
            warn!("Error processing message: {e}");
            return None;
        }
    };
    if data.get("type").and_then(|v| v.as_str()) != Some("ticker") {
        return None;
    }

    let product_id = data
        .get("product_id")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let symbol = symbol_name(product_id);
    let price = match parse_number(&data, "price") {
        Some(v) => v,
        None => return None,
    };
    // Keep exact floating-point volume to prevent VWAP distortion on fractional crypto trades.
    let volume = match parse_number(&data, "last_size") {
        Some(v) => v,
        None => return None,
    };
    if price <= 0.0 || volume <= 0.0 {
        return None;
    }

    let (rate, rate_ts) = rate_mgr.get_rate().await;
    let price_inr = rate.map(|r| round2(price * r));

    let tick = json!({
        "event_id": Uuid::new_v4().simple().to_string(),
        "symbol": symbol,
        "price": price,
        "price_usd": price,
        "price_inr": price_inr,
        "exchange_rate": rate,
        "rate_timestamp": rate_ts,
        "volume": volume,
        "timestamp": Utc::now().to_rfc3339_opts(SecondsFormat::Micros, false),
    });
    let serialized = tick.to_string();
    Some((symbol, serialized, tick))
}

fn spawn_producer_thread(
    hosts: Vec<String>,
    topic: String,
    mut rx: mpsc::Receiver<(String, String)>,
) {
    std::thread::spawn(move || {
        let mut producer = loop {
            match Producer::from_hosts(hosts.clone())
                .with_ack_timeout(Duration::from_secs(2))
                .with_required_acks(RequiredAcks::One)
                .create()
            {
                Ok(p) => break p,
                Err(e) => {
                    error!("[kafka] Failed to connect to Kafka: {e}; retrying in 3s");
                    std::thread::sleep(Duration::from_secs(3));
                }
            }
        };

        while let Some((key, value)) = rx.blocking_recv() {
            let record = Record::from_key_value(topic.as_str(), key, value);
            if let Err(e) = producer.send(&record) {
                error!("[kafka] Failed to deliver tick: {e}");
            }
        }
    });
}

async fn run_connection(
    url: String,
    rate_mgr: Arc<ExchangeRateManager>,
    tx: mpsc::Sender<(String, String)>,
) -> anyhow::Result<()> {
    let (ws_stream, _) = connect_async(&url).await?;
    info!("WebSocket connected to Coinbase");
    let (mut write, mut read) = ws_stream.split();

    let subscribe = json!({
        "type": "subscribe",
        "product_ids": PRODUCTS,
        "channels": ["ticker"],
    });
    write.send(Message::Text(subscribe.to_string().into())).await?;
    info!("Subscribed to: BTC, ETH, SOL, XRP, DOGE, LTC");

    while let Some(msg) = read.next().await {
        match msg? {
            Message::Text(text) => {
                if let Some((symbol, serialized, tick)) =
                    process_ticker_message(&text, &rate_mgr).await
                {
                    info!(
                        "Sent: {} | ${} | Vol: {}",
                        symbol,
                        tick.get("price").and_then(|v| v.as_f64()).unwrap_or_default(),
                        tick.get("volume").and_then(|v| v.as_f64()).unwrap_or_default()
                    );
                    if tx.send((symbol, serialized)).await.is_err() {
                        anyhow::bail!("Kafka producer channel closed");
                    }
                }
            }
            Message::Ping(_) | Message::Pong(_) => {}
            Message::Close(frame) => {
                info!("WebSocket closed: {frame:?}");
                break;
            }
            Message::Binary(_) | Message::Frame(_) => {}
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let bootstrap = env_or("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    let topic = env_or("KAFKA_TOPIC", KAFKA_TOPIC);
    let ws_url = env_or("COINBASE_WS_URL", DEFAULT_WS_URL);
    let fx_ttl: u64 = env_parse("FX_CACHE_TTL_SECONDS", 600);

    let hosts: Vec<String> = bootstrap
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    info!("============================================================");
    info!("Real-Time Crypto Producer (Coinbase WebSocket) — Rust");
    info!("============================================================");
    info!("Kafka: {bootstrap}/{topic}");
    info!("Symbols: BTC, ETH, SOL, XRP, DOGE, LTC");
    info!("Press Ctrl+C to stop.");

    let rate_mgr = Arc::new(ExchangeRateManager::new(fx_ttl));
    let (tx, rx) = mpsc::channel::<(String, String)>(8192);
    spawn_producer_thread(hosts, topic, rx);

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("Shutting down...");
                break;
            }
            result = run_connection(ws_url.clone(), rate_mgr.clone(), tx.clone()) => {
                match result {
                    Ok(()) => warn!("WebSocket closed; reconnecting in 3s"),
                    Err(e) => error!("WebSocket error: {e}; reconnecting in 3s"),
                }
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => break,
                    _ = tokio::time::sleep(Duration::from_secs(3)) => {}
                }
            }
        }
    }
    drop(tx);
    // Give the producer thread a brief moment to drain pending records.
    tokio::time::sleep(Duration::from_millis(250)).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_manager() -> ExchangeRateManager {
        ExchangeRateManager::new(0)
    }

    #[tokio::test]
    async fn ignores_non_ticker_messages() {
        let mgr = test_manager();
        let msg = r#"{"type":"subscriptions","channels":[]}"#;
        assert!(process_ticker_message(msg, &mgr).await.is_none());
    }

    #[tokio::test]
    async fn rejects_non_positive_price() {
        let mgr = test_manager();
        let msg = r#"{"type":"ticker","product_id":"BTC-USD","price":"0","last_size":"0.1"}"#;
        assert!(process_ticker_message(msg, &mgr).await.is_none());
    }

    #[test]
    fn maps_symbols() {
        assert_eq!(symbol_name("BTC-USD"), "BTC");
        assert_eq!(symbol_name("ADA-USD"), "ADA");
        assert_eq!(round2(1.005), 1.0);
    }

    #[test]
    fn now_iso_is_parseable() {
        let s = cryptopulse_common::timeutil::now_iso();
        assert!(cryptopulse_common::timeutil::parse_ts(&s).is_some());
    }
}
