//! Domain models shared by every service.

use serde::{Deserialize, Serialize};

/// Symbols supported by the dashboard/API (kept in sync with the Python backend).
pub const ALLOWED_SYMBOLS: [&str; 6] = ["BTC", "ETH", "SOL", "XRP", "DOGE", "LTC"];

/// A single dual-currency tick as published to Kafka (`stock-ticks`).
///
/// Mirrors the JSON contract emitted by `crypto_producer.py` and consumed by the
/// Spark consumer + anomaly detector.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tick {
    #[serde(default)]
    pub event_id: String,
    pub symbol: String,
    pub price: f64,
    #[serde(default)]
    pub price_usd: Option<f64>,
    #[serde(default)]
    pub price_inr: Option<f64>,
    #[serde(default)]
    pub exchange_rate: Option<f64>,
    #[serde(default)]
    pub rate_timestamp: Option<String>,
    #[serde(default)]
    pub volume: f64,
    pub timestamp: String,
    #[serde(default)]
    pub source: Option<String>,
}

impl Tick {
    /// Python uses `data.get("price_usd") or data.get("price")`, i.e. a zero
    /// `price_usd` falls back to the legacy `price` field.
    pub fn effective_price(&self) -> f64 {
        match self.price_usd {
            Some(v) if v != 0.0 && v.is_finite() => v,
            _ => self.price,
        }
    }

    pub fn source_or_default(&self) -> &str {
        self.source.as_deref().unwrap_or("coinbase")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn price_usd_zero_falls_back_to_price() {
        let tick = Tick {
            event_id: String::new(),
            symbol: "BTC".into(),
            price: 100.0,
            price_usd: Some(0.0),
            price_inr: None,
            exchange_rate: None,
            rate_timestamp: None,
            volume: 1.0,
            timestamp: "2026-01-01T00:00:00+00:00".into(),
            source: None,
        };
        assert_eq!(tick.effective_price(), 100.0);
    }

    #[test]
    fn parses_producer_payload() {
        let raw = r#"{
            "event_id": "abc",
            "symbol": "ETH",
            "price": 2543.18,
            "price_usd": 2543.18,
            "price_inr": 241480.4,
            "exchange_rate": 94.95,
            "rate_timestamp": "2026-01-01 00:00:00",
            "volume": 0.25,
            "timestamp": "2026-01-01T00:00:00.123456+00:00"
        }"#;
        let tick: Tick = serde_json::from_str(raw).unwrap();
        assert_eq!(tick.symbol, "ETH");
        assert_eq!(tick.volume, 0.25);
        assert_eq!(tick.effective_price(), 2543.18);
    }
}
