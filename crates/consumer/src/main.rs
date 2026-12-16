//! Streaming Consumer: Kafka (`stock-ticks`) -> ClickHouse.
//!
//! Rust replacement for `spark_streaming_clickhouse_consumer.py`. Implements the
//! same two-stream architecture without a JVM:
//!
//! 1. **Raw stream** (`RAW_BATCH_SECONDS`, default 1s): append ticks to
//!    `stocks.ticks`.
//! 2. **Windowed aggregation stream** (`AGG_BATCH_SECONDS`, default 5s): 1-minute
//!    tumbling windows per symbol computing VWAP, average/min/max price, volume,
//!    tick count and INR equivalents, written to `stocks.ticks_1m_agg`
//!    (`ReplacingMergeTree` deduplicates updates on `(symbol, window_start)`).
//!
//! Event-time semantics match Spark Structured Streaming:
//! - Watermark = max observed event time - `WATERMARK_SECONDS` (default 30s).
//! - Events older than the watermark are dropped from both streams.
//! - Windows whose end is at or before the watermark are finalized and evicted.

use chrono::{DateTime, TimeZone, Utc};
use cryptopulse_common::config::{env_or, env_parse};
use cryptopulse_common::timeutil::{ch_dt, ch_dt3, ch_dt6, parse_ts};
use cryptopulse_common::{ChClient, Tick};
use kafka::consumer::{Consumer, FetchOffset, GroupOffsetStorage};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

const CLICKHOUSE_DATABASE: &str = "stocks";
const MAX_RETRY_BUFFER: usize = 50_000;

#[derive(Debug, Clone, Copy)]
struct Settings {
    watermark_secs: i64,
    window_secs: i64,
    raw_batch_secs: u64,
    agg_batch_secs: u64,
}

impl Settings {
    fn from_env() -> Self {
        Self {
            watermark_secs: env_parse("WATERMARK_SECONDS", 30),
            window_secs: env_parse("WINDOW_SECONDS", 60),
            raw_batch_secs: env_parse("RAW_BATCH_SECONDS", 1),
            agg_batch_secs: env_parse("AGG_BATCH_SECONDS", 5),
        }
    }
}

#[derive(Debug, Clone)]
struct WindowAgg {
    symbol: String,
    start: i64,
    end: i64,
    sum_price_volume: f64,
    sum_volume: f64,
    sum_price: f64,
    min_price: f64,
    max_price: f64,
    tick_count: u64,
    inr_sum_price_volume: f64,
    inr_sum_volume: f64,
    inr_sum_price: f64,
    inr_min_price: f64,
    inr_max_price: f64,
    inr_tick_count: u64,
}

impl WindowAgg {
    fn new(symbol: &str, start: i64, end: i64) -> Self {
        Self {
            symbol: symbol.to_string(),
            start,
            end,
            sum_price_volume: 0.0,
            sum_volume: 0.0,
            sum_price: 0.0,
            min_price: f64::INFINITY,
            max_price: f64::NEG_INFINITY,
            tick_count: 0,
            inr_sum_price_volume: 0.0,
            inr_sum_volume: 0.0,
            inr_sum_price: 0.0,
            inr_min_price: f64::INFINITY,
            inr_max_price: f64::NEG_INFINITY,
            inr_tick_count: 0,
        }
    }

    fn update(&mut self, price: f64, volume: f64, price_inr: Option<f64>) {
        self.sum_price_volume += price * volume;
        self.sum_volume += volume;
        self.sum_price += price;
        if price < self.min_price {
            self.min_price = price;
        }
        if price > self.max_price {
            self.max_price = price;
        }
        self.tick_count += 1;

        if let Some(inr) = price_inr {
            self.inr_sum_price_volume += inr * volume;
            self.inr_sum_volume += volume;
            self.inr_sum_price += inr;
            if inr < self.inr_min_price {
                self.inr_min_price = inr;
            }
            if inr > self.inr_max_price {
                self.inr_max_price = inr;
            }
            self.inr_tick_count += 1;
        }
    }

    fn to_row(&self) -> Value {
        let window_start = Utc
            .timestamp_opt(self.start, 0)
            .single()
            .unwrap_or_else(Utc::now);
        let window_end = Utc
            .timestamp_opt(self.end, 0)
            .single()
            .unwrap_or_else(Utc::now);
        let vwap = if self.sum_volume > 0.0 {
            self.sum_price_volume / self.sum_volume
        } else {
            0.0
        };
        let avg_price = if self.tick_count > 0 {
            self.sum_price / self.tick_count as f64
        } else {
            0.0
        };
        let has_inr = self.inr_tick_count > 0;
        let vwap_inr = if self.inr_sum_volume > 0.0 {
            Some(self.inr_sum_price_volume / self.inr_sum_volume)
        } else {
            None
        };
        let avg_price_inr = if has_inr {
            Some(self.inr_sum_price / self.inr_tick_count as f64)
        } else {
            None
        };
        let min_price_inr = if has_inr {
            Some(self.inr_min_price)
        } else {
            None
        };
        let max_price_inr = if has_inr {
            Some(self.inr_max_price)
        } else {
            None
        };

        json!({
            "symbol": self.symbol,
            "window_start": ch_dt6(window_start),
            "window_end": ch_dt6(window_end),
            "vwap": vwap,
            "avg_price": avg_price,
            "min_price": self.min_price,
            "max_price": self.max_price,
            "total_volume": self.sum_volume,
            "tick_count": self.tick_count,
            "vwap_inr": vwap_inr,
            "avg_price_inr": avg_price_inr,
            "min_price_inr": min_price_inr,
            "max_price_inr": max_price_inr,
        })
    }
}

struct Aggregator {
    watermark_secs: i64,
    window_secs: i64,
    max_seen_secs: Option<i64>,
    windows: HashMap<(String, i64), WindowAgg>,
    late_dropped: u64,
}

impl Aggregator {
    fn new(watermark_secs: i64, window_secs: i64) -> Self {
        Self {
            watermark_secs,
            window_secs,
            max_seen_secs: None,
            windows: HashMap::new(),
            late_dropped: 0,
        }
    }

    /// Feed an event. Returns `false` if dropped as late beyond the watermark.
    fn process(&mut self, tick: &Tick, ts: DateTime<Utc>) -> bool {
        let secs = ts.timestamp();
        if let Some(max_seen) = self.max_seen_secs {
            if secs < max_seen - self.watermark_secs {
                self.late_dropped += 1;
                return false;
            }
        }
        self.max_seen_secs = Some(match self.max_seen_secs {
            Some(m) => m.max(secs),
            None => secs,
        });

        let start = secs.div_euclid(self.window_secs) * self.window_secs;
        let end = start + self.window_secs;
        let key = (tick.symbol.clone(), start);
        let agg = self
            .windows
            .entry(key)
            .or_insert_with(|| WindowAgg::new(&tick.symbol, start, end));
        agg.update(tick.price, tick.volume, tick.price_inr);
        true
    }

    fn rows(&self) -> Vec<Value> {
        let mut values: Vec<&WindowAgg> = self.windows.values().collect();
        values.sort_by(|a, b| {
            a.start
                .cmp(&b.start)
                .then_with(|| a.symbol.cmp(&b.symbol))
        });
        values.into_iter().map(WindowAgg::to_row).collect()
    }

    /// Drop windows finalized past the watermark.
    fn prune(&mut self) -> usize {
        let Some(max_seen) = self.max_seen_secs else {
            return 0;
        };
        let cutoff = max_seen - self.watermark_secs;
        let before = self.windows.len();
        self.windows.retain(|_, w| w.end > cutoff);
        before - self.windows.len()
    }
}

fn tick_to_row(tick: &Tick, ts: DateTime<Utc>) -> Value {
    let event_id = match Uuid::parse_str(&tick.event_id) {
        Ok(u) => u.to_string(),
        Err(_) => Uuid::new_v4().to_string(),
    };
    let rate_timestamp = tick
        .rate_timestamp
        .as_deref()
        .and_then(parse_ts)
        .map(ch_dt);
    json!({
        "event_id": event_id,
        "symbol": tick.symbol,
        "price": tick.price,
        "volume": tick.volume,
        "timestamp": ch_dt3(ts),
        "price_usd": tick.price_usd,
        "price_inr": tick.price_inr,
        "exchange_rate": tick.exchange_rate,
        "rate_timestamp": rate_timestamp,
    })
}

fn spawn_kafka_consumer(
    hosts: Vec<String>,
    topic: String,
    group: String,
    tx: mpsc::Sender<Tick>,
) {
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
                                        "[consumer] skipping malformed message at offset {}: {e}",
                                        m.offset
                                    );
                                }
                            }
                        }
                        if let Err(e) = consumer.consume_messageset(ms) {
                            warn!("[consumer] failed to mark message set consumed: {e}");
                        }
                    }
                    if let Err(e) = consumer.commit_consumed() {
                        warn!("[consumer] failed to commit offsets: {e}");
                    }
                }
                Err(e) => {
                    error!("[consumer] Kafka poll error: {e}");
                    std::thread::sleep(Duration::from_secs(1));
                }
            }
        }
    });
}

async fn flush_raw(ch: &ChClient, buf: &mut Vec<Value>) {
    if buf.is_empty() {
        return;
    }
    let rows = std::mem::take(buf);
    let count = rows.len();
    if let Err(e) = ch.insert("ticks", &rows).await {
        error!("[raw] ClickHouse insert failed for {count} ticks: {e}");
        if rows.len() <= MAX_RETRY_BUFFER {
            *buf = rows;
        } else {
            warn!("[raw] dropping batch: retry buffer limit exceeded");
        }
    } else {
        debug!("[raw] wrote {count} ticks to stocks.ticks");
    }
}

async fn flush_aggregates(ch: &ChClient, agg: &mut Aggregator) {
    let rows = agg.rows();
    if !rows.is_empty() {
        let count = rows.len();
        if let Err(e) = ch.insert("ticks_1m_agg", &rows).await {
            error!("[agg] ClickHouse insert failed for {count} windows: {e}");
        } else {
            debug!("[agg] wrote {count} windows to stocks.ticks_1m_agg");
        }
    }
    let pruned = agg.prune();
    if pruned > 0 {
        debug!("[agg] evicted {pruned} finalized windows");
    }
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
    let topic = env_or("KAFKA_TOPIC", "stock-ticks");
    let group = env_or("KAFKA_GROUP_ID", "rust-stream-consumer-v1");
    let settings = Settings::from_env();

    let hosts: Vec<String> = bootstrap
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    let ch = ChClient::from_env(CLICKHOUSE_DATABASE);
    info!("============================================================");
    info!("Streaming Consumer (Kafka -> ClickHouse) — Rust");
    info!("============================================================");
    info!("Kafka:      {bootstrap} / topic={topic} / group={group}");
    info!("ClickHouse: db={CLICKHOUSE_DATABASE} (raw=ticks, agg=ticks_1m_agg)");
    info!(
        "Watermark:  {}s | Window: {}s tumbling",
        settings.watermark_secs, settings.window_secs
    );
    info!(
        "Triggers:   raw={}s, agg={}s",
        settings.raw_batch_secs, settings.agg_batch_secs
    );

    let (tx, mut rx) = mpsc::channel::<Tick>(10_000);
    spawn_kafka_consumer(hosts, topic, group, tx);

    let mut agg = Aggregator::new(settings.watermark_secs, settings.window_secs);
    let mut raw_buf: Vec<Value> = Vec::new();

    let mut raw_tick = tokio::time::interval(Duration::from_secs(settings.raw_batch_secs.max(1)));
    let mut agg_tick = tokio::time::interval(Duration::from_secs(settings.agg_batch_secs.max(1)));
    raw_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    agg_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            maybe_tick = rx.recv() => {
                let Some(tick) = maybe_tick else { break; };
                let Some(ts) = parse_ts(&tick.timestamp) else {
                    warn!("[consumer] dropping tick with invalid timestamp: {}", tick.timestamp);
                    continue;
                };
                if agg.process(&tick, ts) {
                    raw_buf.push(tick_to_row(&tick, ts));
                    if raw_buf.len() >= 5_000 {
                        flush_raw(&ch, &mut raw_buf).await;
                    }
                } else {
                    debug!("[consumer] dropped late tick for {}", tick.symbol);
                }
            }
            _ = raw_tick.tick() => {
                flush_raw(&ch, &mut raw_buf).await;
            }
            _ = agg_tick.tick() => {
                flush_aggregates(&ch, &mut agg).await;
            }
            _ = tokio::signal::ctrl_c() => {
                info!("Shutting down... flushing buffers");
                flush_raw(&ch, &mut raw_buf).await;
                flush_aggregates(&ch, &mut agg).await;
                break;
            }
        }
    }

    info!(
        "Consumer stopped. Late events dropped: {}",
        agg.late_dropped
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_tick(symbol: &str, price: f64, volume: f64, inr: Option<f64>, ts: &str) -> Tick {
        Tick {
            event_id: String::new(),
            symbol: symbol.into(),
            price,
            price_usd: Some(price),
            price_inr: inr,
            exchange_rate: inr.map(|i| i / price),
            rate_timestamp: Some("2026-01-01 00:00:00".into()),
            volume,
            timestamp: ts.into(),
            source: None,
        }
    }

    #[test]
    fn aggregates_vwap_and_bounds_in_window() {
        let mut agg = Aggregator::new(30, 60);
        let t1 = make_tick("BTC", 100.0, 2.0, Some(9500.0), "2026-01-01T00:00:10+00:00");
        let t2 = make_tick("BTC", 110.0, 3.0, Some(10450.0), "2026-01-01T00:00:20+00:00");
        agg.process(&t1, parse_ts(&t1.timestamp).unwrap());
        agg.process(&t2, parse_ts(&t2.timestamp).unwrap());

        let rows = agg.rows();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row["symbol"], "BTC");
        assert_eq!(row["tick_count"], 2);
        assert!((row["vwap"].as_f64().unwrap() - 106.0).abs() < 1e-9);
        assert_eq!(row["min_price"], 100.0);
        assert_eq!(row["max_price"], 110.0);
        assert!((row["avg_price"].as_f64().unwrap() - 105.0).abs() < 1e-9);
        assert_eq!(row["total_volume"], 5.0);
        // INR vwap = (9500*2 + 10450*3) / 5 = 10070
        assert!((row["vwap_inr"].as_f64().unwrap() - 10070.0).abs() < 1e-9);
        assert_eq!(row["min_price_inr"], 9500.0);
        assert_eq!(row["max_price_inr"], 10450.0);
    }

    #[test]
    fn separates_windows_and_symbols() {
        let mut agg = Aggregator::new(30, 60);
        let a = make_tick("BTC", 100.0, 1.0, None, "2026-01-01T00:00:10+00:00");
        let c = make_tick("ETH", 10.0, 1.0, None, "2026-01-01T00:00:15+00:00");
        let b = make_tick("BTC", 101.0, 1.0, None, "2026-01-01T00:01:10+00:00");
        for t in [&a, &c, &b] {
            agg.process(t, parse_ts(&t.timestamp).unwrap());
        }
        assert_eq!(agg.rows().len(), 3);
    }

    #[test]
    fn drops_late_events_beyond_watermark() {
        let mut agg = Aggregator::new(30, 60);
        let base = make_tick("BTC", 100.0, 1.0, None, "2026-01-01T00:01:00+00:00");
        agg.process(&base, parse_ts(&base.timestamp).unwrap());
        let late = make_tick("BTC", 100.0, 1.0, None, "2026-01-01T00:00:20+00:00");
        assert!(!agg.process(&late, parse_ts(&late.timestamp).unwrap()));
        assert_eq!(agg.late_dropped, 1);
        let on_time = make_tick("BTC", 100.0, 1.0, None, "2026-01-01T00:00:35+00:00");
        assert!(agg.process(&on_time, parse_ts(&on_time.timestamp).unwrap()));
    }

    #[test]
    fn prunes_finalized_windows() {
        let mut agg = Aggregator::new(30, 60);
        let early = make_tick("BTC", 100.0, 1.0, None, "2026-01-01T00:00:10+00:00");
        agg.process(&early, parse_ts(&early.timestamp).unwrap());
        // window ends at 00:01:00; advance max_seen to 00:01:31 => cutoff 00:01:01
        let later = make_tick("BTC", 101.0, 1.0, None, "2026-01-01T00:01:31+00:00");
        agg.process(&later, parse_ts(&later.timestamp).unwrap());
        assert_eq!(agg.prune(), 1);
        assert_eq!(agg.rows().len(), 1);
    }

    #[test]
    fn handles_missing_inr_values() {
        let mut agg = Aggregator::new(30, 60);
        let t = make_tick("BTC", 100.0, 1.0, None, "2026-01-01T00:00:10+00:00");
        agg.process(&t, parse_ts(&t.timestamp).unwrap());
        let row = &agg.rows()[0];
        assert!(row["vwap_inr"].is_null());
        assert!(row["avg_price_inr"].is_null());
        assert!(row["min_price_inr"].is_null());
        assert!(row["max_price_inr"].is_null());
    }

    #[test]
    fn normalizes_event_id_uuid() {
        let mut tick = make_tick("BTC", 100.0, 1.0, None, "2026-01-01T00:00:10+00:00");
        tick.event_id = "0123456789abcdef0123456789abcdef".into();
        let row = tick_to_row(&tick, parse_ts(&tick.timestamp).unwrap());
        assert_eq!(
            row["event_id"],
            "01234567-89ab-cdef-0123-456789abcdef"
        );
        assert_eq!(row["timestamp"], "2026-01-01 00:00:10.000");
    }
}
