//! Multi-channel alert webhook dispatcher.
//!
//! Direct port of `webhook_dispatcher.py`: auto-detects Discord, Telegram, Slack
//! or generic JSON webhooks from the URL, enforces a per-symbol cooldown, and
//! formats platform-specific payloads.

use chrono::Utc;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Instant;

use crate::jsonutil::{as_f64, is_truthy, round_to};
use crate::timeutil::now_iso;
use reqwest::Client;
use url::Url;

const USER_AGENT: &str = "CryptoStreamingPipeline/2.0";

pub struct AlertWebhookDispatcher {
    inner: Mutex<Inner>,
    cooldown_secs: u64,
    http: Client,
}

struct Inner {
    url: String,
    last_dispatched: HashMap<String, Instant>,
}

impl AlertWebhookDispatcher {
    pub fn new(webhook_url: &str, cooldown_seconds: u64) -> Self {
        let http = Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .expect("failed to build webhook HTTP client");
        Self {
            inner: Mutex::new(Inner {
                url: webhook_url.trim().to_string(),
                last_dispatched: HashMap::new(),
            }),
            cooldown_secs: cooldown_seconds,
            http,
        }
    }

    pub fn cooldown_secs(&self) -> u64 {
        self.cooldown_secs
    }

    pub fn set_url(&self, url: &str) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.url = url.trim().to_string();
        }
    }

    pub fn url(&self) -> String {
        self.inner
            .lock()
            .map(|i| i.url.clone())
            .unwrap_or_default()
    }

    pub fn is_configured(&self) -> bool {
        !self.url().is_empty()
    }

    pub fn get_platform(&self) -> &'static str {
        platform_for(&self.url())
    }

    pub fn get_masked_url(&self) -> String {
        let url = self.url();
        if url.is_empty() {
            return "Not Configured".to_string();
        }
        if url.chars().count() <= 18 {
            return "***".to_string();
        }
        let prefix: String = url.chars().take(15).collect();
        let suffix: String = url
            .chars()
            .rev()
            .take(6)
            .collect::<String>()
            .chars()
            .rev()
            .collect();
        format!("{prefix}...{suffix}")
    }

    /// Dispatch an alert to the configured webhook.
    /// Returns `(success, status_message)`.
    pub async fn dispatch(&self, alert: &Value, force: bool) -> (bool, String) {
        let symbol = alert
            .get("symbol")
            .and_then(|v| v.as_str())
            .unwrap_or("UNKNOWN")
            .to_string();

        let (url, platform) = {
            let inner = match self.inner.lock() {
                Ok(i) => i,
                Err(_) => return (false, "Webhook dispatcher lock poisoned".to_string()),
            };
            if inner.url.is_empty() {
                return (
                    false,
                    "No webhook URL configured (simulation only)".to_string(),
                );
            }
            if !force {
                if let Some(last) = inner.last_dispatched.get(&symbol) {
                    let elapsed = last.elapsed().as_secs_f64();
                    if elapsed < self.cooldown_secs as f64 {
                        let remaining = (self.cooldown_secs as f64 - elapsed) as i64;
                        return (
                            false,
                            format!("Throttled: {symbol} in cooldown ({remaining}s remaining)"),
                        );
                    }
                }
            }
            (inner.url.clone(), platform_for(&inner.url))
        };

        let (payload, target_url) = match platform {
            "discord" => (build_discord_payload(alert), url),
            "telegram" => {
                let (payload, clean_url) = build_telegram_payload(alert, &url);
                (payload, clean_url)
            }
            "slack" => (build_slack_payload(alert), url),
            _ => (build_generic_payload(alert), url),
        };

        let result = self
            .http
            .post(&target_url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(reqwest::header::USER_AGENT, USER_AGENT)
            .json(&payload)
            .send()
            .await;

        match result {
            Ok(resp) => {
                let status = resp.status();
                if status.is_success() {
                    if let Ok(mut inner) = self.inner.lock() {
                        inner.last_dispatched.insert(symbol, Instant::now());
                    }
                    (
                        true,
                        format!("Delivered to {platform} (HTTP {})", status.as_u16()),
                    )
                } else {
                    let body = resp.text().await.unwrap_or_default();
                    let snippet: String = body.chars().take(200).collect();
                    (
                        false,
                        format!(
                            "Webhook delivery failed ({platform}): HTTP {} {}",
                            status.as_u16(),
                            snippet
                        ),
                    )
                }
            }
            Err(e) => (false, format!("Webhook delivery failed ({platform}): {e}")),
        }
    }
}

pub fn platform_for(url: &str) -> &'static str {
    let u = url.to_ascii_lowercase();
    if u.is_empty() {
        return "none";
    }
    if u.contains("discord.com/api/webhooks") || u.contains("discordapp.com/api/webhooks") {
        return "discord";
    }
    if u.contains("api.telegram.org/bot") {
        return "telegram";
    }
    if u.contains("hooks.slack.com/services") {
        return "slack";
    }
    "generic"
}

fn value_or(data: &Value, key: &str) -> Option<Value> {
    data.get(key).filter(|v| !v.is_null()).cloned()
}

fn f64_or(data: &Value, key: &str, default: f64) -> f64 {
    data.get(key).and_then(as_f64).unwrap_or(default)
}

fn price_usd(data: &Value) -> f64 {
    if let Some(v) = data.get("price_usd").filter(|v| is_truthy(v)) {
        if let Some(f) = as_f64(v) {
            return f;
        }
    }
    f64_or(data, "observed_price", 0.0)
}

fn return_pct(data: &Value) -> f64 {
    if let Some(v) = data.get("price_return_pct").filter(|v| !v.is_null()) {
        if let Some(f) = as_f64(v) {
            return f;
        }
    }
    if let Some(v) = data.get("price_return") {
        if let Some(f) = as_f64(v) {
            return round_to(f * 100.0, 3);
        }
    }
    0.0
}

fn price_inr(data: &Value, price_usd: f64) -> f64 {
    if let Some(v) = data.get("price_inr").filter(|v| is_truthy(v)) {
        if let Some(f) = as_f64(v) {
            return f;
        }
    }
    let fx = f64_or(data, "exchange_rate", 94.96);
    price_usd * fx
}

fn group_digits(int_part: &str) -> String {
    let mut out = String::new();
    let len = int_part.len();
    for (i, c) in int_part.chars().enumerate() {
        if i > 0 && (len - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out
}

fn fmt_money(value: f64, decimals: usize) -> String {
    let neg = value < 0.0;
    let s = format!("{:.*}", decimals, value.abs());
    let (int_part, frac) = match s.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (s.as_str(), None),
    };
    let mut out = String::new();
    if neg {
        out.push('-');
    }
    out.push_str(&group_digits(int_part));
    if let Some(f) = frac {
        out.push('.');
        out.push_str(f);
    }
    out
}

fn fmt_price_usd(price: f64) -> String {
    if price >= 1.0 {
        format!("${}", fmt_money(price, 2))
    } else {
        format!("${:.4}", price)
    }
}

fn fmt_price_inr(price: f64) -> String {
    format!("₹{}", fmt_money(price, 2))
}

fn anomaly_title(ret_pct: f64) -> &'static str {
    if ret_pct >= 0.0 {
        "Price Spike (Pump)"
    } else {
        "Sharp Drop (Dump)"
    }
}

fn build_discord_payload(data: &Value) -> Value {
    let symbol = data
        .get("symbol")
        .and_then(|v| v.as_str())
        .unwrap_or("CRYPTO");
    let price_usd = price_usd(data);
    let ret_pct = return_pct(data);
    let z_score = f64_or(data, "z_score", 0.0);
    let is_spike = ret_pct >= 0.0;
    let title = anomaly_title(ret_pct);
    let color: u32 = if is_spike { 0x00FF88 } else { 0xFF3366 };
    let price_inr = price_inr(data, price_usd);
    let threshold = f64_or(data, "threshold", 3.0);
    let alert_time = value_or(data, "alert_time")
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_else(|| Utc::now().format("%Y-%m-%d %H:%M:%S UTC").to_string());

    let fields = vec![
        json!({"name": "Asset", "value": format!("**{symbol}**"), "inline": true}),
        json!({"name": "Anomaly Type", "value": title, "inline": true}),
        json!({"name": "Z-Score", "value": format!("**{z_score:+.2}σ**"), "inline": true}),
        json!({"name": "Price (USD)", "value": fmt_price_usd(price_usd), "inline": true}),
        json!({"name": "Price (INR)", "value": fmt_price_inr(price_inr), "inline": true}),
        json!({"name": "Return", "value": format!("{ret_pct:+.3}%"), "inline": true}),
        json!({"name": "Threshold", "value": format!("≥ {threshold:.1}σ (Gaussian)"), "inline": true}),
        json!({"name": "Timestamp", "value": alert_time, "inline": true}),
        json!({"name": "Pipeline Source", "value": "Coinbase Pro -> Kafka -> Spark", "inline": true}),
    ];

    json!({
        "username": "Market Volatility Sentinel",
        "embeds": [{
            "title": format!("Market Volatility Alert: {symbol}"),
            "description": "Statistical anomaly detected on real-time stream exceeding distribution bounds.",
            "color": color,
            "fields": fields,
            "footer": {"text": "Dual-Currency Real-Time Financial Streaming Pipeline"},
            "timestamp": now_iso(),
        }]
    })
}

fn telegram_target(url: &str) -> (String, String) {
    match Url::parse(url) {
        Ok(parsed) => {
            let chat_id = parsed
                .query_pairs()
                .find(|(k, _)| k == "chat_id")
                .map(|(_, v)| v.to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| parsed.fragment().unwrap_or("").to_string());
            let mut clean = parsed.clone();
            clean.set_query(None);
            clean.set_fragment(None);
            (chat_id, clean.to_string())
        }
        Err(_) => (String::new(), url.to_string()),
    }
}

fn build_telegram_payload(data: &Value, url: &str) -> (Value, String) {
    let symbol = data
        .get("symbol")
        .and_then(|v| v.as_str())
        .unwrap_or("CRYPTO");
    let price_usd = price_usd(data);
    let ret_pct = f64_or(data, "price_return_pct", 0.0);
    let z_score = f64_or(data, "z_score", 0.0);
    let title = anomaly_title(ret_pct);
    let price_inr = price_inr(data, price_usd);
    let threshold = f64_or(data, "threshold", 3.0);
    let alert_time = value_or(data, "alert_time")
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_else(|| Utc::now().format("%H:%M:%S UTC").to_string());

    let text = format!(
        "<b>Market Volatility Alert: {symbol}</b>\n\n\
         <b>Type:</b> {title}\n\
         <b>Z-Score Deviation:</b> {z_score:+.2}σ\n\
         <b>Price (USD):</b> {}\n\
         <b>Price (INR):</b> {}\n\
         <b>Price Return:</b> {ret_pct:+.3}%\n\
         <b>Threshold:</b> ≥ {threshold:.1}σ\n\
         <b>Timestamp:</b> {alert_time}\n\n\
         <i>Dual-Currency Real-Time Streaming Pipeline</i>",
        fmt_price_usd(price_usd),
        fmt_price_inr(price_inr),
    );
    let (chat_id, clean_url) = telegram_target(url);
    (
        json!({
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": true,
        }),
        clean_url,
    )
}

fn build_slack_payload(data: &Value) -> Value {
    let symbol = data
        .get("symbol")
        .and_then(|v| v.as_str())
        .unwrap_or("CRYPTO");
    let price_usd = price_usd(data);
    let ret_pct = f64_or(data, "price_return_pct", 0.0);
    let z_score = f64_or(data, "z_score", 0.0);
    let is_spike = ret_pct >= 0.0;
    let title = anomaly_title(ret_pct);
    let color = if is_spike { "#00ff88" } else { "#ff3366" };
    let threshold = f64_or(data, "threshold", 3.0);
    let text = format!(
        "*{title}* | Z={z_score:+.2}σ | Price: ${} | Return: {ret_pct:+.3}% | Threshold: ≥ {threshold:.1}σ",
        fmt_money(price_usd, 2)
    );
    json!({
        "attachments": [{
            "color": color,
            "title": format!("Market Volatility Alert: {symbol}"),
            "text": text,
            "footer": "Dual-Currency Real-Time Financial Streaming Pipeline",
            "ts": Utc::now().timestamp(),
        }]
    })
}

fn build_generic_payload(data: &Value) -> Value {
    let alert_time = value_or(data, "alert_time")
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_else(now_iso);
    let observed_price = data
        .get("price_usd")
        .filter(|v| is_truthy(v))
        .cloned()
        .or_else(|| data.get("observed_price").cloned())
        .unwrap_or(Value::Null);
    json!({
        "event": "MARKET_VOLATILITY_ALERT",
        "symbol": data.get("symbol").cloned().unwrap_or(Value::Null),
        "alert_time": alert_time,
        "observed_price_usd": observed_price,
        "price_return_pct": data.get("price_return_pct").cloned().unwrap_or(Value::Null),
        "z_score": data.get("z_score").cloned().unwrap_or(Value::Null),
        "threshold": data.get("threshold").cloned().unwrap_or(json!(3.0)),
        "window_size": data.get("window_size").cloned().unwrap_or(json!(30)),
        "source": data.get("source").cloned().unwrap_or(json!("anomaly_detector")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_alert() -> Value {
        json!({
            "event": "MARKET_VOLATILITY_ALERT",
            "symbol": "BTC",
            "alert_time": "2026-01-01T00:00:00+00:00",
            "price_usd": 67420.5,
            "price_inr": 6400000.0,
            "price_return_pct": 0.425,
            "price_return": 0.00425,
            "z_score": 3.85,
            "threshold": 3.0,
            "window_size": 30,
            "source": "anomaly_detector"
        })
    }

    #[test]
    fn detects_platforms() {
        assert_eq!(platform_for(""), "none");
        assert_eq!(
            platform_for("https://discord.com/api/webhooks/123/abc"),
            "discord"
        );
        assert_eq!(platform_for("https://api.telegram.org/bot123:abc/sendMessage"), "telegram");
        assert_eq!(platform_for("https://hooks.slack.com/services/T/B/X"), "slack");
        assert_eq!(platform_for("https://example.com/hook"), "generic");
    }

    #[test]
    fn discord_payload_contains_fields() {
        let p = build_discord_payload(&sample_alert());
        let fields = p["embeds"][0]["fields"].as_array().unwrap();
        assert_eq!(fields.len(), 9);
        assert_eq!(p["embeds"][0]["color"], 65416);
        assert!(p["embeds"][0]["fields"][3]["value"]
            .as_str()
            .unwrap()
            .contains("67,420.50"));
    }

    #[test]
    fn telegram_url_extracts_chat_id() {
        let (payload, url) = build_telegram_payload(
            &sample_alert(),
            "https://api.telegram.org/botTOKEN/sendMessage?chat_id=12345&parse_mode=HTML",
        );
        assert_eq!(payload["chat_id"], "12345");
        assert_eq!(url, "https://api.telegram.org/botTOKEN/sendMessage");
    }

    #[test]
    fn generic_payload_passthrough() {
        let p = build_generic_payload(&sample_alert());
        assert_eq!(p["event"], "MARKET_VOLATILITY_ALERT");
        assert_eq!(p["observed_price_usd"], 67420.5);
        assert_eq!(p["window_size"], 30);
    }

    #[test]
    fn masked_url_hides_secret() {
        let d = AlertWebhookDispatcher::new("https://discord.com/api/webhooks/123456/secret-token", 5);
        assert_eq!(d.get_platform(), "discord");
        let masked = d.get_masked_url();
        assert!(masked.starts_with("https://discord"));
        assert!(masked.contains("..."));
        assert!(!masked.contains("secret-token"));
        assert_eq!(d.cooldown_secs(), 5);
    }
}
