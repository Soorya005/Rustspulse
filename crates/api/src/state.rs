//! Shared application state, in-memory caches and ClickHouse-backed stat fetchers.
//!
//! Mirrors the module-level caches from `web_app.py`:
//! - `latest_prices_cache` (updated by the tick broadcaster)
//! - `_stats_24h_cache` (2s TTL)
//! - `_aggregates_1m_cache` (2s TTL)
//! - `_official_24h_cache` (60s TTL, Coinbase public stats)
//! - `_cached_telemetry` (2s TTL)

use cryptopulse_common::jsonutil::{as_f64, get_f64, get_str, is_truthy, round_to};
use cryptopulse_common::{AlertWebhookDispatcher, ChClient, ALLOWED_SYMBOLS};
use futures_util::future::join_all;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, Mutex, RwLock};

use crate::multi_exchange::MultiExchangeService;

pub type SymbolMap = HashMap<String, Value>;

#[derive(Clone)]
pub struct AppState {
    pub ch: ChClient,
    pub webhook: Arc<AlertWebhookDispatcher>,
    pub multi: Arc<MultiExchangeService>,
    pub latest_prices: Arc<RwLock<SymbolMap>>,
    pub ws_tx: broadcast::Sender<String>,
    pub stats_24h_cache: Arc<Mutex<Option<(Instant, SymbolMap)>>>,
    pub agg_1m_cache: Arc<Mutex<Option<(Instant, SymbolMap)>>>,
    pub official_24h_cache: Arc<Mutex<Option<(Instant, SymbolMap)>>>,
    pub telemetry_cache: Arc<Mutex<Option<(Instant, Value)>>>,
    pub http: reqwest::Client,
    pub static_dir: PathBuf,
}

impl AppState {
    pub fn new(
        ch: ChClient,
        webhook: Arc<AlertWebhookDispatcher>,
        multi: Arc<MultiExchangeService>,
        ws_tx: broadcast::Sender<String>,
        static_dir: PathBuf,
    ) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(4))
            .build()
            .expect("failed to build API HTTP client");
        Self {
            ch,
            webhook,
            multi,
            latest_prices: Arc::new(RwLock::new(HashMap::new())),
            ws_tx,
            stats_24h_cache: Arc::new(Mutex::new(None)),
            agg_1m_cache: Arc::new(Mutex::new(None)),
            official_24h_cache: Arc::new(Mutex::new(None)),
            telemetry_cache: Arc::new(Mutex::new(None)),
            http,
            static_dir,
        }
    }

    // ---------------------------------------------------------------------
    // 24h stats (ClickHouse + official Coinbase merge)
    // ---------------------------------------------------------------------

    pub async fn get_official_24h(&self) -> SymbolMap {
        {
            let guard = self.official_24h_cache.lock().await;
            if let Some((ts, map)) = guard.as_ref() {
                if !map.is_empty() && ts.elapsed() < Duration::from_secs(60) {
                    return map.clone();
                }
            }
        }
        let fetched = self.fetch_official_24h().await;
        if !fetched.is_empty() {
            *self.official_24h_cache.lock().await = Some((Instant::now(), fetched.clone()));
            return fetched;
        }
        let guard = self.official_24h_cache.lock().await;
        guard
            .as_ref()
            .map(|(_, map)| map.clone())
            .unwrap_or_default()
    }

    async fn fetch_official_24h(&self) -> SymbolMap {
        let futs = ALLOWED_SYMBOLS.iter().map(|sym| {
            let http = self.http.clone();
            let sym = sym.to_string();
            async move {
                let url = format!("https://api.exchange.coinbase.com/products/{sym}-USD/stats");
                let resp = http
                    .get(&url)
                    .header(reqwest::header::USER_AGENT, "CryptoPulse/1.0")
                    .timeout(Duration::from_millis(2500))
                    .send()
                    .await
                    .ok()?;
                if !resp.status().is_success() {
                    return None;
                }
                let data: Value = resp.json().await.ok()?;
                let parse = |k: &str| -> Option<f64> {
                    data.get(k)
                        .filter(|v| is_truthy(v))
                        .and_then(as_f64)
                };
                Some((
                    sym,
                    json!({
                        "high": parse("high"),
                        "low": parse("low"),
                        "open": parse("open"),
                        "volume": parse("volume"),
                        "last": parse("last"),
                    }),
                ))
            }
        });
        join_all(futs).await.into_iter().flatten().collect()
    }

    pub async fn get_stats_24h(&self) -> SymbolMap {
        {
            let guard = self.stats_24h_cache.lock().await;
            if let Some((ts, map)) = guard.as_ref() {
                if ts.elapsed() < Duration::from_secs(2) {
                    return map.clone();
                }
            }
        }
        if let Some(fetched) = self.fetch_stats_24h().await {
            *self.stats_24h_cache.lock().await = Some((Instant::now(), fetched.clone()));
            return fetched;
        }
        let guard = self.stats_24h_cache.lock().await;
        guard.as_ref().map(|(_, m)| m.clone()).unwrap_or_default()
    }

    async fn fetch_stats_24h(&self) -> Option<SymbolMap> {
        const BASE_QUERY: &str = r#"
        SELECT
            symbol,
            min(price) as min_price,
            max(price) as max_price,
            round(sum(volume * price) / nullif(sum(volume), 0), 4) as vwap,
            sum(volume) as total_volume,
            argMin(price, timestamp) as open_price,
            argMax(price, timestamp) as close_price,
            count() as tick_count
        FROM stocks.ticks
        WHERE timestamp >= now() - INTERVAL 24 HOUR
        GROUP BY symbol
        "#;
        let mut rows = self.ch.query(BASE_QUERY).await.ok()?;
        if rows.is_empty() {
            let fallback = BASE_QUERY.replace(
                "timestamp >= now() - INTERVAL 24 HOUR",
                "timestamp >= (SELECT max(timestamp) - INTERVAL 24 HOUR FROM stocks.ticks)",
            );
            rows = self.ch.query(&fallback).await.ok()?;
        }

        let official = self.get_official_24h().await;
        let mut res = SymbolMap::new();

        for r in &rows {
            let Some(sym) = get_str(r, "symbol") else {
                continue;
            };
            let sym = sym.to_string();
            let mut ch_min = get_f64(r, "min_price");
            let mut ch_max = get_f64(r, "max_price");
            let mut open_p = get_f64(r, "open_price");
            let close_p = get_f64(r, "close_price");
            let mut vol = get_f64(r, "total_volume").unwrap_or(0.0);

            if let Some(off) = official.get(&sym) {
                if let Some(low) = get_f64(off, "low") {
                    ch_min = Some(ch_min.map_or(low, |m| m.min(low)));
                }
                if let Some(high) = get_f64(off, "high") {
                    ch_max = Some(ch_max.map_or(high, |m| m.max(high)));
                }
                if let Some(o) = get_f64(off, "open") {
                    open_p = Some(o);
                }
                if let Some(v) = get_f64(off, "volume") {
                    vol = vol.max(v);
                }
            }

            let chg = match (close_p, open_p) {
                (Some(c), Some(o)) if o > 0.0 => round_to(((c - o) / o) * 100.0, 2),
                _ => 0.0,
            };

            res.insert(
                sym,
                json!({
                    "min_price": ch_min,
                    "max_price": ch_max,
                    "vwap": r.get("vwap").cloned().unwrap_or(Value::Null),
                    "volume": vol,
                    "open_price": open_p,
                    "close_price": close_p,
                    "change_pct": chg,
                    "tick_count": r.get("tick_count").cloned().unwrap_or(json!(0)),
                }),
            );
        }

        for (sym, off) in &official {
            if res.contains_key(sym) {
                continue;
            }
            let low = get_f64(off, "low");
            let high = get_f64(off, "high");
            let open = get_f64(off, "open");
            let last = get_f64(off, "last").or(open);
            let vol = get_f64(off, "volume").unwrap_or(0.0);
            let chg = match (open, last) {
                (Some(o), Some(l)) if o > 0.0 => round_to(((l - o) / o) * 100.0, 2),
                _ => 0.0,
            };
            res.insert(
                sym.clone(),
                json!({
                    "min_price": low,
                    "max_price": high,
                    "vwap": last,
                    "volume": vol,
                    "open_price": open,
                    "close_price": last,
                    "change_pct": chg,
                    "tick_count": 0,
                }),
            );
        }

        Some(res)
    }

    // ---------------------------------------------------------------------
    // 1-minute aggregates
    // ---------------------------------------------------------------------

    pub async fn get_agg_1m(&self) -> SymbolMap {
        {
            let guard = self.agg_1m_cache.lock().await;
            if let Some((ts, map)) = guard.as_ref() {
                if ts.elapsed() < Duration::from_secs(2) {
                    return map.clone();
                }
            }
        }
        if let Some(fetched) = self.fetch_agg_1m().await {
            *self.agg_1m_cache.lock().await = Some((Instant::now(), fetched.clone()));
            return fetched;
        }
        let guard = self.agg_1m_cache.lock().await;
        guard.as_ref().map(|(_, m)| m.clone()).unwrap_or_default()
    }

    async fn fetch_agg_1m(&self) -> Option<SymbolMap> {
        let query = r#"
        SELECT
            symbol,
            argMax(vwap, window_end) as vwap,
            argMax(avg_price, window_end) as avg_price,
            argMax(min_price, window_end) as min_price,
            argMax(max_price, window_end) as max_price,
            argMax(total_volume, window_end) as total_volume,
            argMax(tick_count, window_end) as tick_count,
            max(window_end) as latest_window
        FROM stocks.ticks_1m_agg
        GROUP BY symbol
        "#;
        let rows = self.ch.query(query).await.ok()?;
        let mut res = SymbolMap::new();
        for r in &rows {
            let Some(sym) = get_str(r, "symbol") else {
                continue;
            };
            res.insert(
                sym.to_string(),
                json!({
                    "vwap": r.get("vwap").cloned().unwrap_or(Value::Null),
                    "avg_price": r.get("avg_price").cloned().unwrap_or(Value::Null),
                    "min_price": r.get("min_price").cloned().unwrap_or(Value::Null),
                    "max_price": r.get("max_price").cloned().unwrap_or(Value::Null),
                    "total_volume": r.get("total_volume").cloned().unwrap_or(Value::Null),
                    "tick_count": r.get("tick_count").cloned().unwrap_or(Value::Null),
                    "window_end": r
                        .get("latest_window")
                        .map(json_value_to_string)
                        .unwrap_or_default(),
                }),
            );
        }
        Some(res)
    }
}

/// Stringify a JSON value the way Python's `str(row)` does for timestamps.
pub fn json_value_to_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}
