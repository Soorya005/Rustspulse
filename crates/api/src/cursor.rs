//! Keyset-style cursor tracking for the live tick stream (WebSocket + SSE).
//!
//! Rust port of `cursor_tracker.py`: bounded lookback window, multi-page
//! draining per poll, and a deduplication map keyed by an event signature.
//! Unlike the Python version (which relies on a ClickHouse-only `event_id`
//! column and `cityHash64`), the signature is computed in Rust from
//! `(symbol, price, volume, timestamp)` so it also works against the minimal
//! `stocks.ticks` schema created by the deployment scripts.

use chrono::{DateTime, Duration, Utc};
use cryptopulse_common::jsonutil::{as_f64, get_f64, get_str};
use cryptopulse_common::timeutil::{ch_dt, parse_ts};
use cryptopulse_common::ChClient;
use serde_json::{json, Value};
use std::collections::HashMap;

#[derive(Debug, Clone)]
struct TickRow {
    ts: DateTime<Utc>,
    timestamp: String,
    symbol: String,
    price: f64,
    volume: f64,
    price_usd: Option<f64>,
    price_inr: Option<f64>,
    exchange_rate: Option<f64>,
    rate_timestamp: Option<String>,
    signature: String,
}

impl TickRow {
    fn from_json(v: &Value) -> Option<Self> {
        let timestamp = match v.get("timestamp") {
            Some(Value::String(s)) => s.clone(),
            Some(other) if !other.is_null() => other.to_string(),
            _ => return None,
        };
        let ts = parse_ts(&timestamp)?;
        let symbol = get_str(v, "symbol")?.to_string();
        let price = get_f64(v, "price").unwrap_or(0.0);
        let volume = get_f64(v, "volume").unwrap_or(0.0);
        let price_usd = v.get("price_usd").and_then(as_f64);
        let price_inr = v.get("price_inr").and_then(as_f64);
        let exchange_rate = v.get("exchange_rate").and_then(as_f64);
        let rate_timestamp = v
            .get("rate_timestamp")
            .filter(|x| !x.is_null())
            .map(|x| match x {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            });
        let signature = format!("{symbol}|{price}|{volume}|{timestamp}");
        Some(Self {
            ts,
            timestamp,
            symbol,
            price,
            volume,
            price_usd,
            price_inr,
            exchange_rate,
            rate_timestamp,
            signature,
        })
    }

    fn to_json(&self) -> Value {
        json!({
            "timestamp": self.timestamp,
            "symbol": self.symbol,
            "price": self.price,
            "volume": self.volume,
            "price_usd": self.price_usd,
            "price_inr": self.price_inr,
            "exchange_rate": self.exchange_rate,
            "rate_timestamp": self.rate_timestamp,
        })
    }
}

pub struct SseCursorTracker {
    lookback_secs: i64,
    batch_size: usize,
    max_pages_per_poll: usize,
    is_primed: bool,
    high_watermark_ts: Option<DateTime<Utc>>,
    seen_signatures: HashMap<String, DateTime<Utc>>,
}

impl SseCursorTracker {
    pub fn new(lookback_seconds: i64, batch_size: usize, max_pages_per_poll: usize) -> Self {
        Self {
            lookback_secs: lookback_seconds,
            batch_size,
            max_pages_per_poll,
            is_primed: false,
            high_watermark_ts: None,
            seen_signatures: HashMap::new(),
        }
    }

    /// Fetch the next batch of events. On first call primes from the most recent
    /// events (last 10 minutes, falling back to the latest rows overall).
    pub async fn fetch_next_events(
        &mut self,
        ch: &ChClient,
        symbol_filter: &str,
    ) -> anyhow::Result<Vec<Value>> {
        if !self.is_primed {
            let prime_query = format!(
                "SELECT timestamp, symbol, price, volume, price_usd, price_inr, \
                 exchange_rate, rate_timestamp \
                 FROM stocks.ticks WHERE timestamp >= now() - INTERVAL 10 MINUTE {symbol_filter} \
                 ORDER BY timestamp DESC, symbol ASC, price ASC, volume ASC LIMIT {}",
                self.batch_size
            );
            let mut rows = ch.query(&prime_query).await?;
            if rows.is_empty() {
                let fallback = format!(
                    "SELECT timestamp, symbol, price, volume, price_usd, price_inr, \
                     exchange_rate, rate_timestamp \
                     FROM stocks.ticks WHERE 1=1 {symbol_filter} \
                     ORDER BY timestamp DESC, symbol ASC, price ASC, volume ASC LIMIT {}",
                    self.batch_size
                );
                rows = ch.query(&fallback).await?;
            }
            self.is_primed = true;
            if rows.is_empty() {
                return Ok(Vec::new());
            }
            let mut primed: Vec<TickRow> = rows.iter().filter_map(TickRow::from_json).collect();
            primed.reverse();
            for r in &primed {
                self.seen_signatures.insert(r.signature.clone(), r.ts);
                if self.high_watermark_ts.map_or(true, |hw| r.ts > hw) {
                    self.high_watermark_ts = Some(r.ts);
                }
            }
            return Ok(primed.iter().map(TickRow::to_json).collect());
        }

        let Some(watermark) = self.high_watermark_ts else {
            return Ok(Vec::new());
        };
        let lookback_boundary = watermark - Duration::seconds(self.lookback_secs);
        let cur_ts = ch_dt(lookback_boundary);

        let mut new_events: Vec<Value> = Vec::new();
        let mut pages_fetched = 0usize;
        let mut offset = 0usize;

        while pages_fetched < self.max_pages_per_poll {
            let query = format!(
                "SELECT timestamp, symbol, price, volume, price_usd, price_inr, \
                 exchange_rate, rate_timestamp \
                 FROM stocks.ticks \
                 WHERE timestamp >= toDateTime('{cur_ts}') {symbol_filter} \
                 ORDER BY timestamp ASC, symbol ASC, price ASC, volume ASC \
                 LIMIT {} OFFSET {offset}",
                self.batch_size
            );
            let rows = ch.query(&query).await?;
            pages_fetched += 1;
            if rows.is_empty() {
                break;
            }
            let row_count = rows.len();
            for r in rows.iter().filter_map(TickRow::from_json) {
                if let std::collections::hash_map::Entry::Vacant(e) =
                    self.seen_signatures.entry(r.signature.clone())
                {
                    e.insert(r.ts);
                    new_events.push(r.to_json());
                }
                if self.high_watermark_ts.map_or(true, |hw| r.ts > hw) {
                    self.high_watermark_ts = Some(r.ts);
                }
            }
            if row_count < self.batch_size {
                break;
            }
            offset += row_count;
        }

        // Prune dedup signatures that fell out of the lookback window.
        if let Some(hw) = self.high_watermark_ts {
            let prune_cutoff = hw - Duration::seconds(self.lookback_secs);
            self.seen_signatures.retain(|_, ts| *ts >= prune_cutoff);
        }

        Ok(new_events)
    }
}
