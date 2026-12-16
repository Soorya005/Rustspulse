//! USD -> INR exchange rate manager with TTL caching, validation and failover.
//!
//! Direct port of `ExchangeRateManager` from `crypto_producer.py`:
//! 1. Primary:     Frankfurter API (ECB reference rates)
//! 2. Secondary:   Open Exchange Rates open endpoint
//! 3. Stale cache: last known valid rate if all upstream calls fail
//! 4. Unavailable: `(None, None)` — never fabricates a fallback rate.

use chrono::{DateTime, NaiveDate, Utc};
use reqwest::Client;
use serde_json::Value;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::jsonutil::as_f64;

const USER_AGENT: &str = "CryptoProducer/1.0";
const FRANKFURTER_URL: &str = "https://api.frankfurter.app/latest?from=USD&to=INR";
const OPEN_ER_URL: &str = "https://open.er-api.com/v6/latest/USD";

pub struct ExchangeRateManager {
    cache_ttl: Duration,
    http: Client,
    inner: Mutex<Inner>,
}

struct Inner {
    cached_rate: Option<f64>,
    rate_timestamp: Option<String>,
    last_fetch: Option<Instant>,
}

impl ExchangeRateManager {
    pub fn new(cache_ttl_seconds: u64) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("failed to build FX HTTP client");
        Self {
            cache_ttl: Duration::from_secs(cache_ttl_seconds),
            http,
            inner: Mutex::new(Inner {
                cached_rate: None,
                rate_timestamp: None,
                last_fetch: None,
            }),
        }
    }

    /// Validate that a rate is finite and strictly greater than zero.
    pub fn validate_rate(rate: f64) -> Option<f64> {
        if rate.is_finite() && rate > 0.0 {
            Some(rate)
        } else {
            None
        }
    }

    fn store(&self, rate: f64, ts: Option<String>, fetched_at: Instant) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.cached_rate = Some(rate);
            inner.rate_timestamp = ts;
            inner.last_fetch = Some(fetched_at);
        }
    }

    /// Returns `(rate, rate_timestamp)`.
    /// - Cache hit: returns cached pair without refreshing the provider timestamp.
    /// - Cache expired: fetches fresh rate from primary -> secondary.
    /// - Failover: retains stale cached rate if all upstream calls fail.
    /// - Unavailable: returns `(None, None)` if no valid rate was ever fetched.
    pub async fn get_rate(&self) -> (Option<f64>, Option<String>) {
        if let Ok(inner) = self.inner.lock() {
            if let (Some(rate), Some(last)) = (inner.cached_rate, inner.last_fetch) {
                if last.elapsed() < self.cache_ttl {
                    return (Some(rate), inner.rate_timestamp.clone());
                }
            }
        }

        let now = Instant::now();

        match self.fetch_frankfurter().await {
            Ok((rate, ts)) => {
                self.store(rate, ts.clone(), now);
                return (Some(rate), ts);
            }
            Err(e) => tracing::warn!(
                "[exchange-rate] Frankfurter failed: {e}, trying secondary..."
            ),
        }

        match self.fetch_open_er().await {
            Ok((rate, ts)) => {
                self.store(rate, ts.clone(), now);
                return (Some(rate), ts);
            }
            Err(e) => tracing::warn!("[exchange-rate] Secondary API failed: {e}"),
        }

        if let Ok(inner) = self.inner.lock() {
            if let Some(rate) = inner.cached_rate {
                tracing::warn!(
                    "[exchange-rate] Retaining stale cached rate {rate} from {:?}",
                    inner.rate_timestamp
                );
                return (Some(rate), inner.rate_timestamp.clone());
            }
        }

        tracing::warn!(
            "[exchange-rate] No exchange rate available from any provider. Marking INR unavailable."
        );
        (None, None)
    }

    async fn fetch_frankfurter(&self) -> anyhow::Result<(f64, Option<String>)> {
        let resp = self
            .http
            .get(FRANKFURTER_URL)
            .header(reqwest::header::USER_AGENT, USER_AGENT)
            .send()
            .await?;
        if !resp.status().is_success() {
            anyhow::bail!("Frankfurter returned HTTP status {}", resp.status().as_u16());
        }
        let data: Value = resp.json().await?;
        if !data.is_object() {
            anyhow::bail!("Frankfurter response is not a valid JSON object");
        }
        let raw_rate = data
            .get("rates")
            .and_then(|r| r.get("INR"))
            .ok_or_else(|| anyhow::anyhow!("Missing 'INR' field in Frankfurter rates payload"))?;
        let rate = as_f64(raw_rate).ok_or_else(|| anyhow::anyhow!("Invalid INR rate value"))?;
        let rate = Self::validate_rate(rate)
            .ok_or_else(|| anyhow::anyhow!("Invalid exchange rate value: {rate}"))?;

        // Frankfurter publishes reference date 'YYYY-MM-DD' (ECB daily fix).
        let ts = data
            .get("date")
            .and_then(|d| d.as_str())
            .and_then(|s| NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d").ok())
            .map(|d| format!("{} 00:00:00", d.format("%Y-%m-%d")));

        Ok((rate, ts))
    }

    async fn fetch_open_er(&self) -> anyhow::Result<(f64, Option<String>)> {
        let resp = self
            .http
            .get(OPEN_ER_URL)
            .header(reqwest::header::USER_AGENT, USER_AGENT)
            .send()
            .await?;
        if !resp.status().is_success() {
            anyhow::bail!(
                "Open ER returned HTTP status {}",
                resp.status().as_u16()
            );
        }
        let data: Value = resp.json().await?;
        if !data.is_object() {
            anyhow::bail!("Open ER response is not a valid JSON object");
        }
        let raw_rate = data
            .get("rates")
            .and_then(|r| r.get("INR"))
            .ok_or_else(|| anyhow::anyhow!("Missing 'INR' field in Open ER rates payload"))?;
        let rate = as_f64(raw_rate).ok_or_else(|| anyhow::anyhow!("Invalid INR rate value"))?;
        let rate = Self::validate_rate(rate)
            .ok_or_else(|| anyhow::anyhow!("Invalid exchange rate value: {rate}"))?;

        // Open ER publishes 'time_last_update_utc' e.g. 'Sat, 17 Oct 2026 00:02:32 +0000'.
        let ts = data
            .get("time_last_update_utc")
            .and_then(|v| v.as_str())
            .and_then(parse_open_er_timestamp);

        Ok((rate, ts))
    }
}

fn parse_open_er_timestamp(raw: &str) -> Option<String> {
    if let Ok(dt) = DateTime::parse_from_rfc2822(raw.trim()) {
        return Some(dt.with_timezone(&Utc).format("%Y-%m-%d %H:%M:%S").to_string());
    }
    // Fallback: provider value without the trailing offset (first 25 chars).
    let short: String = raw.trim().chars().take(25).collect();
    if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(short.trim(), "%a, %d %b %Y %H:%M:%S") {
        return Some(ndt.format("%Y-%m-%d %H:%M:%S").to_string());
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_rates() {
        assert_eq!(ExchangeRateManager::validate_rate(94.5), Some(94.5));
        assert_eq!(ExchangeRateManager::validate_rate(0.0), None);
        assert_eq!(ExchangeRateManager::validate_rate(-1.0), None);
        assert_eq!(ExchangeRateManager::validate_rate(f64::NAN), None);
        assert_eq!(ExchangeRateManager::validate_rate(f64::INFINITY), None);
    }

    #[test]
    fn parses_open_er_timestamp() {
        let ts = parse_open_er_timestamp("Sat, 17 Oct 2026 00:02:32 +0000");
        assert_eq!(ts.as_deref(), Some("2026-10-17 00:02:32"));
    }

    #[test]
    fn unconfigured_manager_returns_none_without_network() {
        // TTL of 600s with no cached rate; stub by checking initial state only.
        let mgr = ExchangeRateManager::new(600);
        let inner = mgr.inner.lock().unwrap();
        assert!(inner.cached_rate.is_none());
        assert!(inner.last_fetch.is_none());
    }
}
