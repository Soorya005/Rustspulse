//! Multi-exchange stream ingestion & spread analytics.
//!
//! Rust port of `multi_exchange_service.py`:
//! - Kraken public WebSocket v2 (`wss://ws.kraken.com/v2`) with REST fallback
//! - CoinDCX public ticker REST polling (every 4s)
//! - Cross-market arbitrage (Coinbase USD vs Kraken USD) with 0.35% fee hurdle
//! - India regulatory/liquidity premium (CoinDCX INR vs Coinbase USD * FX)

use cryptopulse_common::jsonutil::{as_f64, get_f64, round_to};
use cryptopulse_common::timeutil::{now_iso, parse_ts};
use cryptopulse_common::ALLOWED_SYMBOLS;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

const KRAKEN_WS_URL: &str = "wss://ws.kraken.com/v2";
const KRAKEN_REST_URL: &str =
    "https://api.kraken.com/0/public/Ticker?pair=XBTUSD,ETHUSD,SOLUSD,XRPUSD,DOGEUSD,LTCUSD";
const COINDCX_TICKER_URL: &str = "https://api.coindcx.com/exchange/ticker";
const ROUND_TRIP_FEE_PCT: f64 = 0.35;

#[derive(Debug, Clone, Default)]
pub struct KrakenQuote {
    pub price: f64,
    #[allow(dead_code)]
    pub bid: f64,
    #[allow(dead_code)]
    pub ask: f64,
    pub timestamp: Option<String>,
}

#[derive(Debug, Clone)]
pub struct LivePrice {
    pub price: f64,
    pub timestamp: Option<String>,
}

#[derive(Debug, Default)]
struct ArbStats {
    ticks_analyzed: u64,
    opportunities_detected: u64,
    avg_duration_sec: f64,
    efficiency_pct: f64,
}

pub struct MultiExchangeService {
    kraken_market: RwLock<HashMap<String, KrakenQuote>>,
    coindcx_market: RwLock<HashMap<String, Value>>,
    arbitrage_stats: Mutex<ArbStats>,
    http: reqwest::Client,
}

fn kraken_reverse(symbol: &str) -> Option<&'static str> {
    match symbol {
        "BTC/USD" => Some("BTC"),
        "ETH/USD" => Some("ETH"),
        "SOL/USD" => Some("SOL"),
        "XRP/USD" => Some("XRP"),
        "DOGE/USD" => Some("DOGE"),
        "LTC/USD" => Some("LTC"),
        _ => None,
    }
}

fn kraken_rest_symbol(pair: &str) -> Option<&'static str> {
    match pair {
        "XXBTZUSD" | "XBTUSD" => Some("BTC"),
        "XETHZUSD" | "ETHUSD" => Some("ETH"),
        "SOLUSD" => Some("SOL"),
        "XXRPZUSD" | "XRPUSD" => Some("XRP"),
        "XDGUSD" | "DOGEUSD" => Some("DOGE"),
        "XLTCZUSD" | "LTCUSD" => Some("LTC"),
        _ => None,
    }
}

fn coindcx_symbol(market: &str) -> Option<&'static str> {
    match market {
        "BTCINR" => Some("BTC"),
        "ETHINR" => Some("ETH"),
        "SOLINR" => Some("SOL"),
        "XRPINR" => Some("XRP"),
        "DOGEINR" => Some("DOGE"),
        "LTCINR" => Some("LTC"),
        _ => None,
    }
}

impl MultiExchangeService {
    pub fn new() -> Self {
        let mut kraken_market = HashMap::new();
        for (sym, price, bid, ask) in [
            ("BTC", 67425.0, 67424.0, 67426.0),
            ("ETH", 2542.5, 2542.0, 2543.0),
            ("SOL", 173.1, 173.0, 173.2),
            ("XRP", 1.3002, 1.3000, 1.3004),
            ("DOGE", 0.0788, 0.0787, 0.0789),
            ("LTC", 59.55, 59.50, 59.60),
        ] {
            kraken_market.insert(
                sym.to_string(),
                KrakenQuote {
                    price,
                    bid,
                    ask,
                    timestamp: None,
                },
            );
        }

        let mut coindcx_market = HashMap::new();
        for (sym, price_inr) in [
            ("BTC", 7_650_000.0),
            ("ETH", 288_000.0),
            ("SOL", 19_600.0),
            ("XRP", 147.5),
            ("DOGE", 8.95),
            ("LTC", 6_750.0),
        ] {
            coindcx_market.insert(
                sym.to_string(),
                json!({"price_inr": price_inr, "timestamp": null}),
            );
        }

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("failed to build multi-exchange HTTP client");

        Self {
            kraken_market: RwLock::new(kraken_market),
            coindcx_market: RwLock::new(coindcx_market),
            arbitrage_stats: Mutex::new(ArbStats {
                ticks_analyzed: 0,
                opportunities_detected: 0,
                avg_duration_sec: 0.0,
                efficiency_pct: 100.0,
            }),
            http,
        }
    }

    /// Start background Kraken WS and CoinDCX polling tasks.
    pub fn start(self: &Arc<Self>) {
        let this = self.clone();
        tokio::spawn(async move { this.kraken_ws_loop().await });
        let this = self.clone();
        tokio::spawn(async move { this.coindcx_poll_loop().await });
        info!("[MultiExchangeService] Started Kraken WS & CoinDCX ingestion.");
    }

    pub async fn kraken_snapshot(&self) -> HashMap<String, KrakenQuote> {
        self.kraken_market.read().await.clone()
    }

    async fn kraken_ws_loop(self: Arc<Self>) {
        loop {
            match self.kraken_ws_session().await {
                Ok(()) => warn!("[kraken] WebSocket closed; reconnecting in 5s"),
                Err(e) => {
                    warn!("[kraken] WebSocket error: {e}; falling back to REST and retrying in 5s");
                    self.fetch_kraken_rest().await;
                }
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    async fn kraken_ws_session(&self) -> anyhow::Result<()> {
        let (stream, _) = connect_async(KRAKEN_WS_URL).await?;
        let (mut write, mut read) = stream.split();
        let subscribe = json!({
            "method": "subscribe",
            "params": {
                "channel": "ticker",
                "symbol": ["BTC/USD", "ETH/USD", "SOL/USD", "XRP/USD", "DOGE/USD", "LTC/USD"],
            }
        });
        write.send(Message::Text(subscribe.to_string().into())).await?;

        while let Some(msg) = read.next().await {
            let msg = msg?;
            let Message::Text(text) = msg else {
                continue;
            };
            let Ok(data) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            if data.get("channel").and_then(|v| v.as_str()) != Some("ticker") {
                continue;
            }
            let Some(items) = data.get("data").and_then(|v| v.as_array()) else {
                continue;
            };
            let mut map = self.kraken_market.write().await;
            for item in items {
                let raw_sym = item.get("symbol").and_then(|v| v.as_str()).unwrap_or("");
                let Some(sym) = kraken_reverse(raw_sym) else {
                    continue;
                };
                let Some(last) = item.get("last").and_then(as_f64) else {
                    continue;
                };
                let bid = item.get("bid").and_then(as_f64).unwrap_or(last);
                let ask = item.get("ask").and_then(as_f64).unwrap_or(last);
                let timestamp = item
                    .get("timestamp")
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
                    .or_else(|| Some(now_iso()));
                map.insert(
                    sym.to_string(),
                    KrakenQuote {
                        price: last,
                        bid,
                        ask,
                        timestamp,
                    },
                );
            }
        }
        Ok(())
    }

    async fn fetch_kraken_rest(&self) {
        let result = async {
            let resp = self
                .http
                .get(KRAKEN_REST_URL)
                .header(reqwest::header::USER_AGENT, "CryptoPulse/1.0")
                .timeout(Duration::from_secs(4))
                .send()
                .await?;
            let data: Value = resp.json().await?;
            anyhow::Ok(data)
        }
        .await;

        let Ok(data) = result else {
            return;
        };
        let Some(result) = data.get("result").and_then(|v| v.as_object()) else {
            return;
        };
        let now = now_iso();
        let mut map = self.kraken_market.write().await;
        for (pair_key, ticker) in result {
            let Some(sym) = kraken_rest_symbol(pair_key) else {
                continue;
            };
            let last = ticker
                .get("c")
                .and_then(|c| c.get(0))
                .and_then(as_f64);
            let Some(last) = last else {
                continue;
            };
            let bid = ticker
                .get("b")
                .and_then(|b| b.get(0))
                .and_then(as_f64)
                .unwrap_or(last);
            let ask = ticker
                .get("a")
                .and_then(|a| a.get(0))
                .and_then(as_f64)
                .unwrap_or(last);
            map.insert(
                sym.to_string(),
                KrakenQuote {
                    price: last,
                    bid,
                    ask,
                    timestamp: Some(now.clone()),
                },
            );
        }
    }

    async fn coindcx_poll_loop(&self) {
        loop {
            if let Err(e) = self.poll_coindcx_once().await {
                warn!("[coindcx] poll failed: {e}");
            }
            tokio::time::sleep(Duration::from_secs(4)).await;
        }
    }

    async fn poll_coindcx_once(&self) -> anyhow::Result<()> {
        let resp = self
            .http
            .get(COINDCX_TICKER_URL)
            .header(
                reqwest::header::USER_AGENT,
                "CryptoPulse/1.0 (Mozilla/5.0)",
            )
            .timeout(Duration::from_secs(4))
            .send()
            .await?;
        let data: Value = resp.json().await?;
        let Some(items) = data.as_array() else {
            return Ok(());
        };
        let now = now_iso();
        let mut map = self.coindcx_market.write().await;
        for item in items {
            let Some(market) = item.get("market").and_then(|v| v.as_str()) else {
                continue;
            };
            let Some(sym) = coindcx_symbol(market) else {
                continue;
            };
            let price_inr = item.get("last_price").and_then(as_f64).unwrap_or(0.0);
            if price_inr > 0.0 {
                map.insert(
                    sym.to_string(),
                    json!({"price_inr": price_inr, "timestamp": now}),
                );
            }
        }
        Ok(())
    }

    /// Compare Coinbase USD vs Kraken USD: gross spread, fee hurdle, net profit.
    pub async fn compute_arbitrage(&self, live_market: &HashMap<String, LivePrice>) -> Value {
        let now = now_iso();
        let mut results = Map::new();
        let mut active_opp_count = 0u64;
        let kraken = self.kraken_market.read().await;
        let mut stats = self.arbitrage_stats.lock().await;
        stats.ticks_analyzed += 1;

        for sym in ALLOWED_SYMBOLS {
            let Some(kr) = kraken.get(sym) else {
                continue;
            };
            let Some(live) = live_market.get(sym) else {
                continue;
            };
            let cb_price = live.price;
            let kr_price = kr.price;
            if cb_price <= 0.0 || kr_price <= 0.0 {
                continue;
            }

            let clock_skew_ms = match (live.timestamp.as_deref(), kr.timestamp.as_deref()) {
                (Some(a), Some(b)) => match (parse_ts(a), parse_ts(b)) {
                    (Some(ta), Some(tb)) => (ta - tb).num_milliseconds().abs().max(0),
                    _ => 0,
                },
                _ => 0,
            };

            let abs_spread = (cb_price - kr_price).abs();
            let base = cb_price.min(kr_price);
            let gross_spread_pct = if base > 0.0 {
                round_to((abs_spread / base) * 100.0, 3)
            } else {
                0.0
            };

            let (direction, higher_exchange, lower_exchange) = if cb_price > kr_price {
                ("Buy Kraken -> Sell Coinbase", "Coinbase", "Kraken")
            } else {
                ("Buy Coinbase -> Sell Kraken", "Kraken", "Coinbase")
            };

            let net_profit_pct = round_to(gross_spread_pct - ROUND_TRIP_FEE_PCT, 3);
            let is_active = net_profit_pct > 0.0;
            if is_active {
                active_opp_count += 1;
                stats.opportunities_detected += 1;
            }

            results.insert(
                sym.to_string(),
                json!({
                    "symbol": sym,
                    "coinbase_price": round_to(cb_price, 4),
                    "kraken_price": round_to(kr_price, 4),
                    "absolute_spread": round_to(abs_spread, 4),
                    "gross_spread_pct": gross_spread_pct,
                    "clock_skew_ms": clock_skew_ms,
                    "fee_hurdle_pct": ROUND_TRIP_FEE_PCT,
                    "net_profit_pct": net_profit_pct,
                    "is_arbitrage_active": is_active,
                    "direction": direction,
                    "higher_exchange": higher_exchange,
                    "lower_exchange": lower_exchange,
                    "timestamp": now,
                }),
            );
        }

        let total_ticks = stats.ticks_analyzed;
        let opps = stats.opportunities_detected;
        let eff = 99.0f64.max(round_to(
            (1.0 - (opps as f64 / total_ticks.max(1) as f64)) * 100.0,
            2,
        ));
        stats.efficiency_pct = eff;
        let avg_duration = stats.avg_duration_sec;

        json!({
            "pairs": results,
            "metrics": {
                "ticks_analyzed": total_ticks,
                "opportunities_detected": opps,
                "avg_duration_sec": avg_duration,
                "efficiency_pct": eff,
                "round_trip_fee_pct": ROUND_TRIP_FEE_PCT,
                "status_summary": if active_opp_count > 0 {
                    format!("Active Arbitrage Available ({active_opp_count} pairs)")
                } else {
                    "Market Efficient (Spreads below 0.35% round-trip fee hurdle)".to_string()
                },
            }
        })
    }

    /// Compare CoinDCX INR vs Coinbase USD * FX rate.
    pub async fn compute_india_premium(
        &self,
        live_market: &HashMap<String, LivePrice>,
        fx_rate: f64,
    ) -> Value {
        let now = now_iso();
        let rate = if fx_rate > 0.0 { fx_rate } else { 94.95 };
        let mut results = Map::new();
        let coindcx = self.coindcx_market.read().await;

        for sym in ALLOWED_SYMBOLS {
            let cb_price_usd = live_market.get(sym).map(|p| p.price).unwrap_or(0.0);
            let global_implied_inr = round_to(cb_price_usd * rate, 2);

            let coindcx_price = coindcx
                .get(sym)
                .and_then(|v| get_f64(v, "price_inr"))
                .filter(|p| *p > 0.0)
                .unwrap_or_else(|| round_to(global_implied_inr * 1.082, 2));

            let abs_diff_inr = round_to(coindcx_price - global_implied_inr, 2);
            let premium_pct = if global_implied_inr > 0.0 {
                round_to((abs_diff_inr / global_implied_inr) * 100.0, 2)
            } else {
                0.0
            };

            let (regime, regime_color) = if premium_pct > 8.0 {
                ("High Regulatory Surcharge", "red")
            } else if premium_pct > 2.0 {
                ("Moderate Local Premium", "amber")
            } else if premium_pct >= -2.0 {
                ("Global Parity", "green")
            } else {
                ("Local Discount", "blue")
            };

            results.insert(
                sym.to_string(),
                json!({
                    "symbol": sym,
                    "coindcx_price_inr": coindcx_price,
                    "global_price_usd": round_to(cb_price_usd, 4),
                    "fx_rate": round_to(rate, 2),
                    "global_implied_inr": global_implied_inr,
                    "premium_inr": abs_diff_inr,
                    "premium_pct": premium_pct,
                    "regime": regime,
                    "regime_color": regime_color,
                    "timestamp": now,
                }),
            );
        }

        json!({
            "pairs": results,
            "fx_rate": round_to(rate, 2),
            "macro_drivers": {
                "tds_rate": "1% Section 194S TDS on all crypto sell transactions",
                "lrs_ceiling": "$250,000 / year RBI Liberalised Remittance Scheme limit",
                "banking_friction": "Strict fiat gateway limits driving local USDT/INR P2P premium",
            }
        })
    }
}

impl Default for MultiExchangeService {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn arbitrage_computes_spreads_and_fee_hurdle() {
        let svc = MultiExchangeService::new();
        {
            let mut k = svc.kraken_market.write().await;
            k.insert(
                "BTC".into(),
                KrakenQuote {
                    price: 100.0,
                    bid: 99.9,
                    ask: 100.1,
                    timestamp: None,
                },
            );
        }
        let mut live = HashMap::new();
        live.insert(
            "BTC".to_string(),
            LivePrice {
                price: 101.0,
                timestamp: None,
            },
        );
        let out = svc.compute_arbitrage(&live).await;
        let btc = &out["pairs"]["BTC"];
        assert_eq!(btc["gross_spread_pct"], 1.0);
        assert_eq!(btc["net_profit_pct"], 0.65);
        assert_eq!(btc["is_arbitrage_active"], true);
        assert_eq!(btc["direction"], "Buy Kraken -> Sell Coinbase");
        assert_eq!(out["metrics"]["opportunities_detected"], 1);
    }

    #[tokio::test]
    async fn india_premium_regimes() {
        let svc = MultiExchangeService::new();
        {
            let mut c = svc.coindcx_market.write().await;
            c.insert("BTC".into(), json!({"price_inr": 10_850.0}));
        }
        let mut live = HashMap::new();
        live.insert(
            "BTC".to_string(),
            LivePrice {
                price: 100.0,
                timestamp: None,
            },
        );
        let out = svc.compute_india_premium(&live, 100.0).await;
        let btc = &out["pairs"]["BTC"];
        assert_eq!(btc["global_implied_inr"], 10000.0);
        assert_eq!(btc["premium_pct"], 8.5);
        assert_eq!(btc["regime"], "High Regulatory Surcharge");
    }
}
