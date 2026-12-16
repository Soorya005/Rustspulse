//! Anomaly Detector — Rolling Z-score on per-symbol price returns (Rust).
//!
//! Reads:  Kafka topic `stock-ticks`
//! Writes: ClickHouse `stocks.market_alerts` + external webhook (Discord/Telegram/Slack/generic)
//!
//! Algorithm (matches `anomaly_detector.py`):
//! For each symbol, maintain a rolling window of price *returns*:
//!     r_t = (price_t - price_{t-1}) / price_{t-1}
//!
//! - First tick for a symbol only initializes `last_price`.
//! - Each subsequent tick computes the return, scores it against the PRIOR
//!   window only (`n_prior = len(window)`), then appends the return.
//! - Alert fires when `n_prior >= MIN_SAMPLES`, `stdev(window) > 1e-10`, and
//!   `|Z| >= THRESHOLD` (sample standard deviation, ddof=1).
//!
//! Rolling history is in-memory only and resets on restart, matching the Python
//! detector's documented behaviour. `auto_offset_reset=latest` semantics are
//! preserved via `FetchOffset::Latest`.

use chrono::{DateTime, Utc};
use cryptopulse_common::config::{env_or, env_parse};
use cryptopulse_common::jsonutil::round_to;
use cryptopulse_common::timeutil::{ch_dt, ch_dt6, iso_utc, parse_ts};
use cryptopulse_common::{AlertWebhookDispatcher, ChClient, Tick};
use kafka::consumer::{Consumer, FetchOffset, GroupOffsetStorage};
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

const CLICKHOUSE_DATABASE: &str = "stocks";
const KAFKA_TOPIC: &str = "stock-ticks";

#[derive(Debug, Clone, Copy)]
struct Settings {
    threshold: f64,
    min_samples: usize,
    window_size: usize,
    webhook_cooldown_secs: u64,
}

impl Settings {
    fn from_env() -> Self {
        Self {
            threshold: env_parse("ANOMALY_THRESHOLD", 3.0),
            min_samples: env_parse("ANOMALY_MIN_SAMPLES", 10),
            window_size: env_parse("ANOMALY_WINDOW_SIZE", 30),
            webhook_cooldown_secs: env_parse("WEBHOOK_COOLDOWN_SECONDS", 15),
        }
    }
}

struct SymbolState {
    last_price: Option<f64>,
    window: VecDeque<f64>,
}

impl SymbolState {
    fn new() -> Self {
        Self {
            last_price: None,
            window: VecDeque::new(),
        }
    }
}

struct Alert {
    symbol: String,
    alert_time: DateTime<Utc>,
    price: f64,
    ret: f64,
    z: f64,
    n_prior: usize,
    source: String,
}

/// Compute the Z-score of `current_return` against the observations already in
/// `window` (prior observations only). Returns `None` when there are fewer than
/// `min_samples` observations or the sample stdev is near zero.
fn compute_z_score(
    window: &VecDeque<f64>,
    current_return: f64,
    min_samples: usize,
) -> Option<(f64, f64, f64)> {
    let n = window.len();
    if n < min_samples || n < 2 {
        return None;
    }
    let mean = window.iter().sum::<f64>() / n as f64;
    let variance = window
        .iter()
        .map(|x| (x - mean).powi(2))
        .sum::<f64>()
        / (n as f64 - 1.0);
    let sigma = variance.sqrt();
    if sigma < 1e-10 {
        return None;
    }
    Some(((current_return - mean) / sigma, mean, sigma))
}

/// Process one tick for a symbol, mutating state exactly like the Python loop.
/// Returns an `Alert` when the threshold is breached.
fn evaluate_tick(
    state: &mut SymbolState,
    symbol: &str,
    price: f64,
    timestamp: &str,
    source: &str,
    settings: &Settings,
) -> Option<Alert> {
    if symbol.is_empty() || price <= 0.0 || timestamp.is_empty() {
        return None;
    }

    let prev = match state.last_price {
        None => {
            // First tick: initialize price only; no return can be computed.
            state.last_price = Some(price);
            return None;
        }
        Some(p) if p <= 0.0 => {
            state.last_price = Some(price);
            return None;
        }
        Some(p) => p,
    };

    let ret = (price - prev) / prev;
    let n_prior = state.window.len();
    let scored = compute_z_score(&state.window, ret, settings.min_samples);

    // Append AFTER scoring (previous-observations-only guarantee).
    state.window.push_back(ret);
    while state.window.len() > settings.window_size {
        state.window.pop_front();
    }
    state.last_price = Some(price);

    let (z, _mu, _sigma) = scored?;
    if z.abs() >= settings.threshold {
        let alert_time = parse_ts(timestamp).unwrap_or_else(Utc::now);
        Some(Alert {
            symbol: symbol.to_string(),
            alert_time,
            price,
            ret,
            z,
            n_prior,
            source: source.to_string(),
        })
    } else {
        None
    }
}

fn alert_row(alert: &Alert, settings: &Settings) -> Value {
    json!({
        "symbol": alert.symbol,
        "alert_time": ch_dt6(alert.alert_time),
        "observed_price": alert.price,
        "price_return": alert.ret,
        "z_score": alert.z,
        "threshold": settings.threshold,
        "window_size": settings.window_size,
        "sample_count": alert.n_prior,
        "source": alert.source,
        "created_at": ch_dt(Utc::now()),
    })
}

fn alert_webhook_payload(alert: &Alert, settings: &Settings) -> Value {
    json!({
        "event": "MARKET_VOLATILITY_ALERT",
        "symbol": alert.symbol,
        "alert_time": iso_utc(alert.alert_time),
        "price_usd": alert.price,
        "price_return_pct": round_to(alert.ret * 100.0, 3),
        "z_score": round_to(alert.z, 2),
        "threshold": settings.threshold,
        "window_size": settings.window_size,
        "sample_count": alert.n_prior,
        "source": alert.source,
    })
}

fn spawn_kafka_consumer(hosts: Vec<String>, topic: String, group: String, tx: mpsc::Sender<Tick>) {
    std::thread::spawn(move || {
        let mut consumer = loop {
            match Consumer::from_hosts(hosts.clone())
                .with_topic(topic.clone())
                .with_group(group.clone())
                .with_fallback_offset(FetchOffset::Latest)
                .with_offset_storage(Some(GroupOffsetStorage::Kafka))
                .create()
            {
                Ok(c) => break c,
                Err(e) => {
                    error!("[kafka] Failed to create consumer: {e}; retrying in 3s");
                    std::thread::sleep(Duration::from_secs(3));
                }
            }
        };

        loop {
            match consumer.poll() {
                Ok(mss) => {
                    if mss.is_empty() {
                        std::thread::sleep(Duration::from_millis(25));
                        continue;
                    }
                    for ms in mss.iter() {
                        for m in ms.messages() {
                            match serde_json::from_slice::<Tick>(m.value) {
                                Ok(tick) => {
                                    if tx.blocking_send(tick).is_err() {
                                        return;
                                    }
                                }
                                Err(e) => {
                                    warn!(
                                        "[anomaly-detector] skipping malformed message at offset {}: {e}",
                                        m.offset
                                    );
                                }
                            }
                        }
                        if let Err(e) = consumer.consume_messageset(ms) {
                            warn!("[anomaly-detector] failed to mark message set consumed: {e}");
                        }
                    }
                    if let Err(e) = consumer.commit_consumed() {
                        warn!("[anomaly-detector] failed to commit offsets: {e}");
                    }
                }
                Err(e) => {
                    error!("[anomaly-detector] Kafka poll error: {e}");
                    std::thread::sleep(Duration::from_secs(1));
                }
            }
        }
    });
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
    let group = env_or("KAFKA_GROUP_ID", "anomaly-detector-v1");
    let webhook_url = std::env::var("ALERT_WEBHOOK_URL")
        .unwrap_or_default()
        .trim()
        .to_string();
    let settings = Settings::from_env();

    let hosts: Vec<String> = bootstrap
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    info!("============================================================");
    info!("Anomaly Detector — Rolling Z-score on price returns (Rust)");
    info!("============================================================");
    info!("Kafka:      {bootstrap} / topic={topic} / group={group}");
    info!(
        "Threshold:  |Z| >= {}",
        settings.threshold
    );
    info!("Min samples before scoring: {}", settings.min_samples);
    info!("Rolling window size:        {}", settings.window_size);
    info!("NOTE: Rolling history is in-memory only; restart resets state.");
    info!("NOTE: fallback offset = latest -- live events only.");

    let ch = ChClient::from_env(CLICKHOUSE_DATABASE);
    let webhook = Arc::new(AlertWebhookDispatcher::new(
        &webhook_url,
        settings.webhook_cooldown_secs,
    ));

    let (tx, mut rx) = mpsc::channel::<Tick>(10_000);
    spawn_kafka_consumer(hosts, topic, group, tx);

    let mut states: HashMap<String, SymbolState> = HashMap::new();
    info!("Listening for trades...");

    loop {
        tokio::select! {
            maybe_tick = rx.recv() => {
                let Some(tick) = maybe_tick else { break; };
                let price = tick.effective_price();
                let source = tick.source_or_default().to_string();
                let state = states.entry(tick.symbol.clone()).or_insert_with(SymbolState::new);

                if let Some(alert) = evaluate_tick(
                    state,
                    &tick.symbol,
                    price,
                    &tick.timestamp,
                    &source,
                    &settings,
                ) {
                    info!(
                        "  ALERT  symbol={}  Z={:+.3}  ret={:+.4}  price={:.4}  n_prior={}",
                        alert.symbol, alert.z, alert.ret, alert.price, alert.n_prior
                    );

                    if let Err(e) = ch.insert("market_alerts", &[alert_row(&alert, &settings)]).await {
                        error!("[anomaly-detector] ClickHouse insert failed: {e}");
                    }

                    let payload = alert_webhook_payload(&alert, &settings);
                    let (success, msg) = webhook.dispatch(&payload, false).await;
                    if success || (!msg.is_empty() && !msg.starts_with("No webhook URL")) {
                        info!("  [webhook] {msg}");
                    }
                }
            }
            _ = tokio::signal::ctrl_c() => {
                info!("Shutting down...");
                break;
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(min_samples: usize, window_size: usize, threshold: f64) -> Settings {
        Settings {
            threshold,
            min_samples,
            window_size,
            webhook_cooldown_secs: 15,
        }
    }

    #[test]
    fn z_score_uses_sample_stdev_of_prior_window() {
        let window: VecDeque<f64> = vec![0.01, -0.01, 0.02, -0.02, 0.01, -0.01].into();
        let (z, mu, sigma) = compute_z_score(&window, 0.5, 3).unwrap();
        let expected_mean = 0.0;
        let expected_var: f64 = window
            .iter()
            .map(|x| (x - expected_mean).powi(2))
            .sum::<f64>()
            / (window.len() as f64 - 1.0);
        let expected_sigma = expected_var.sqrt();
        assert!((mu - expected_mean).abs() < 1e-12);
        assert!((sigma - expected_sigma).abs() < 1e-12);
        assert!((z - (0.5 / expected_sigma)).abs() < 1e-9);
    }

    #[test]
    fn requires_min_samples() {
        let window: VecDeque<f64> = vec![0.01, -0.01].into();
        assert!(compute_z_score(&window, 0.5, 3).is_none());
        assert!(compute_z_score(&window, 0.5, 2).is_some());
    }

    #[test]
    fn rejects_zero_sigma() {
        let window: VecDeque<f64> = vec![0.0; 15].into();
        assert!(compute_z_score(&window, 0.5, 10).is_none());
    }

    #[test]
    fn first_tick_initializes_without_scoring() {
        let mut state = SymbolState::new();
        let s = settings(3, 30, 3.0);
        assert!(evaluate_tick(&mut state, "BTC", 100.0, "2026-01-01T00:00:00Z", "coinbase", &s).is_none());
        assert_eq!(state.last_price, Some(100.0));
        assert!(state.window.is_empty());
    }

    #[test]
    fn fires_alert_on_spike_after_warmup() {
        let mut state = SymbolState::new();
        let s = settings(5, 30, 3.0);
        // Alternating small returns to build a non-zero sigma window.
        let prices = [100.0, 101.0, 100.0, 101.0, 100.0, 101.0, 100.0];
        for p in prices {
            assert!(evaluate_tick(&mut state, "BTC", p, "2026-01-01T00:00:00Z", "coinbase", &s).is_none());
        }
        // Huge jump should trigger an alert and score against prior window only.
        let alert = evaluate_tick(&mut state, "BTC", 150.0, "2026-01-01T00:00:01Z", "coinbase", &s)
            .expect("expected alert");
        assert_eq!(alert.symbol, "BTC");
        assert!(alert.z.abs() >= 3.0);
        assert_eq!(alert.n_prior, 6);
        assert_eq!(alert.source, "coinbase");
    }

    #[test]
    fn window_is_bounded() {
        let mut state = SymbolState::new();
        let s = settings(2, 5, 100.0);
        let mut price = 100.0;
        for i in 0..30 {
            // Deterministic zig-zag so sigma stays non-zero but no alert fires.
            price += if i % 2 == 0 { 1.0 } else { -1.0 };
            evaluate_tick(&mut state, "BTC", price, "2026-01-01T00:00:00Z", "coinbase", &s);
        }
        assert_eq!(state.window.len(), 5);
    }
}
