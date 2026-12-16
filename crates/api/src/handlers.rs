//! HTTP / WebSocket / SSE handlers for the CryptoPulse dashboard API.
//!
//! Endpoint-by-endpoint port of `src/production/dashboard/web_app.py` (FastAPI)
//! onto axum. Response shapes, defaults and fallbacks are kept compatible with
//! the existing static dashboard (`static/js/dashboard.js`).

use crate::cursor::SseCursorTracker;
use crate::multi_exchange::LivePrice;
use crate::state::AppState;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::{header, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::Utc;
use cryptopulse_common::jsonutil::{as_f64, as_i64, get_f64, get_i64, get_str, round_to};
use cryptopulse_common::timeutil::{ch_dt, ch_dt6, iso_utc};
use cryptopulse_common::ALLOWED_SYMBOLS;
use futures_util::{SinkExt, StreamExt};
use regex::Regex;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tracing::{debug, warn};

// =============================================================================
// Helpers
// =============================================================================

fn validate_symbols(symbols: &str) -> Result<Vec<String>, String> {
    if symbols.is_empty() {
        return Ok(Vec::new());
    }
    let cleaned: Vec<String> = symbols
        .split(',')
        .map(|s| s.trim().to_uppercase())
        .filter(|s| !s.is_empty())
        .collect();
    let mut allowed: Vec<&str> = ALLOWED_SYMBOLS.to_vec();
    allowed.sort_unstable();
    for sym in &cleaned {
        if !ALLOWED_SYMBOLS.contains(&sym.as_str()) {
            let allowed_str = allowed
                .iter()
                .map(|s| format!("'{s}'"))
                .collect::<Vec<_>>()
                .join(", ");
            return Err(format!(
                "Invalid symbol '{sym}'. Allowed: [{allowed_str}]"
            ));
        }
    }
    Ok(cleaned)
}

fn bad_request(detail: String) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({ "detail": detail }))).into_response()
}

fn sql_in(symbols: &[String]) -> String {
    symbols
        .iter()
        .map(|s| format!("'{s}'"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn q_str<'a>(p: &'a HashMap<String, String>, key: &str) -> &'a str {
    p.get(key).map(|s| s.as_str()).unwrap_or("")
}

fn q_i64(p: &HashMap<String, String>, key: &str, default: i64, min: i64, max: i64) -> i64 {
    p.get(key)
        .and_then(|s| s.trim().parse::<i64>().ok())
        .map(|v| v.max(min).min(max))
        .unwrap_or(default)
}

fn q_bool(p: &HashMap<String, String>, key: &str, default: bool) -> bool {
    match p.get(key) {
        None => default,
        Some(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "on" | "yes" | "t" | "y" => true,
            "false" | "0" | "off" | "no" | "f" | "n" | "" => false,
            _ => false,
        },
    }
}

fn truthy_f64(v: Option<&Value>) -> Option<f64> {
    v.and_then(as_f64).filter(|f| *f != 0.0)
}

fn row_f64_opt(v: Option<&Value>) -> Option<f64> {
    v.and_then(as_f64)
}

fn row_f64_or(v: Option<&Value>, default: f64) -> f64 {
    row_f64_opt(v).unwrap_or(default)
}

fn row_f64_json(v: Option<&Value>) -> Value {
    match row_f64_opt(v) {
        Some(f) => json!(f),
        None => Value::Null,
    }
}

fn opt_nonempty_string(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::Null => None,
        Value::String(s) if s.is_empty() => None,
        Value::String(s) => Some(s.clone()),
        Value::Number(n) if n.as_f64() == Some(0.0) => None,
        Value::Bool(false) => None,
        other => Some(other.to_string()),
    }
}

/// Python `str(x) if x else None` for row columns.
fn row_string_opt(v: Option<&Value>) -> Option<String> {
    opt_nonempty_string(v)
}

fn row_string(v: Option<&Value>) -> String {
    match v {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Null) | None => String::new(),
        Some(other) => other.to_string(),
    }
}

fn format_financial_precision(val: Option<f64>, is_inr: bool) -> Option<f64> {
    let v = val?;
    if !v.is_finite() {
        return None;
    }
    Some(if is_inr {
        if v < 10.0 {
            round_to(v, 4)
        } else {
            round_to(v, 2)
        }
    } else if v < 0.1 {
        round_to(v, 5)
    } else if v < 10.0 {
        round_to(v, 4)
    } else {
        round_to(v, 2)
    })
}

fn fp_json(val: Option<f64>, is_inr: bool) -> Value {
    match format_financial_precision(val, is_inr) {
        Some(v) => json!(v),
        None => Value::Null,
    }
}

// =============================================================================
// Static pages
// =============================================================================

fn html_response(content: String) -> Response {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        content,
    )
        .into_response()
}

async fn render_terminal_html(state: &AppState) -> Response {
    let index_file = state.static_dir.join("crypto_index.html");
    match tokio::fs::read_to_string(&index_file).await {
        Ok(content) => {
            let v_ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis())
                .unwrap_or(0);
            let re_js = Regex::new(r#"(/static/js/dashboard\.js(?:\?v=[^"]*)?)"#).unwrap();
            let re_css = Regex::new(r#"(/static/css/dashboard\.css(?:\?v=[^"]*)?)"#).unwrap();
            let js_replacement = format!("/static/js/dashboard.js?v={v_ts}");
            let css_replacement = format!("/static/css/dashboard.css?v={v_ts}");
            let content = re_js
                .replace_all(&content, js_replacement.as_str())
                .to_string();
            let content = re_css
                .replace_all(&content, css_replacement.as_str())
                .to_string();
            html_response(content)
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Failed to read dashboard template: {e}"),
        )
            .into_response(),
    }
}

async fn landing_file_response(state: &AppState) -> Option<Response> {
    let landing = state.static_dir.join("landing.html");
    if tokio::fs::metadata(&landing).await.is_ok() {
        if let Ok(bytes) = tokio::fs::read(&landing).await {
            return Some(
                (
                    [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
                    bytes,
                )
                    .into_response(),
            );
        }
    }
    None
}

pub async fn root(State(state): State<AppState>) -> Response {
    if let Some(resp) = landing_file_response(&state).await {
        return resp;
    }
    render_terminal_html(&state).await
}

pub async fn terminal(State(state): State<AppState>) -> Response {
    render_terminal_html(&state).await
}

pub async fn landing(State(state): State<AppState>) -> Response {
    if let Some(resp) = landing_file_response(&state).await {
        return resp;
    }
    (StatusCode::FOUND, [(header::LOCATION, "/terminal")]).into_response()
}

// =============================================================================
// /api/latest
// =============================================================================

fn non_null_cloned(obj: Option<&Value>, key: &str) -> Option<Value> {
    obj.and_then(|o| o.get(key))
        .filter(|v| !v.is_null())
        .cloned()
}

fn enrich_latest(item: &Value, s24: Option<&Value>, a1m: Option<&Value>) -> Value {
    let mut enriched: Map<String, Value> = item.as_object().cloned().unwrap_or_default();
    let p = truthy_f64(enriched.get("price"))
        .or_else(|| truthy_f64(enriched.get("price_usd")))
        .unwrap_or(0.0);

    enriched.insert(
        "high_24h".into(),
        non_null_cloned(s24, "max_price").unwrap_or_else(|| json!(p)),
    );
    enriched.insert(
        "low_24h".into(),
        non_null_cloned(s24, "min_price").unwrap_or_else(|| json!(p)),
    );
    enriched.insert(
        "volume_24h".into(),
        s24.and_then(|o| o.get("volume"))
            .cloned()
            .unwrap_or(json!(0.0)),
    );
    enriched.insert(
        "vwap_24h".into(),
        non_null_cloned(s24, "vwap").unwrap_or_else(|| json!(p)),
    );
    enriched.insert(
        "change_24h".into(),
        s24.and_then(|o| o.get("change_pct"))
            .cloned()
            .unwrap_or(json!(0.0)),
    );

    enriched.insert(
        "avg_1m".into(),
        non_null_cloned(a1m, "avg_price").unwrap_or_else(|| json!(p)),
    );
    enriched.insert(
        "min_1m".into(),
        non_null_cloned(a1m, "min_price").unwrap_or_else(|| json!(p)),
    );
    enriched.insert(
        "max_1m".into(),
        non_null_cloned(a1m, "max_price").unwrap_or_else(|| json!(p)),
    );
    enriched.insert(
        "vwap_1m".into(),
        non_null_cloned(a1m, "vwap").unwrap_or_else(|| json!(p)),
    );
    enriched.insert(
        "volume_1m".into(),
        a1m.and_then(|o| o.get("total_volume"))
            .cloned()
            .unwrap_or(json!(0.0)),
    );
    enriched.insert(
        "ticks_1m".into(),
        a1m.and_then(|o| o.get("tick_count"))
            .cloned()
            .unwrap_or(json!(0)),
    );

    Value::Object(enriched)
}

async fn latest_prices_list(state: &AppState, sym_list: &[String]) -> Vec<Value> {
    let (stats_24h, agg_1m) = tokio::join!(state.get_stats_24h(), state.get_agg_1m());

    // Fast path: in-memory cache updated by the tick broadcaster.
    let mut fast: Option<Vec<Value>> = None;
    {
        let cache = state.latest_prices.read().await;
        if !cache.is_empty() {
            let raw: Vec<Value> = if sym_list.is_empty() {
                cache.values().cloned().collect()
            } else {
                sym_list
                    .iter()
                    .filter_map(|s| cache.get(s).cloned())
                    .collect()
            };
            if sym_list.is_empty() || raw.len() == sym_list.len() {
                fast = Some(raw);
            }
        }
    }
    if let Some(raw) = fast {
        let mut enriched: Vec<Value> = raw
            .iter()
            .map(|it| {
                let sym = it.get("symbol").and_then(|v| v.as_str()).unwrap_or("");
                enrich_latest(it, stats_24h.get(sym), agg_1m.get(sym))
            })
            .collect();
        enriched.sort_by(|a, b| {
            let sa = a.get("symbol").and_then(|v| v.as_str()).unwrap_or("");
            let sb = b.get("symbol").and_then(|v| v.as_str()).unwrap_or("");
            sa.cmp(sb)
        });
        return enriched;
    }

    let symbol_filter = if sym_list.is_empty() {
        String::new()
    } else {
        format!("WHERE symbol IN ({})", sql_in(sym_list))
    };
    let query = format!(
        r#"
    SELECT
        symbol,
        t.1 as price,
        t.2 as price_usd,
        t.3 as price_inr,
        t.4 as exchange_rate,
        t.5 as rate_timestamp,
        t.6 as volume,
        t.7 as last_update
    FROM (
        SELECT
            symbol,
            argMax((price, price_usd, price_inr, exchange_rate, rate_timestamp, volume, timestamp), timestamp) as t
        FROM stocks.ticks
        {symbol_filter}
        GROUP BY symbol
    )
    ORDER BY symbol
    "#
    );

    let rows = match state.ch.query(&query).await {
        Ok(r) => r,
        Err(_) => return Vec::new(),
    };
    let mut output = Vec::new();
    for row in &rows {
        let Some(sym) = get_str(row, "symbol") else {
            continue;
        };
        let item = json!({
            "symbol": sym,
            "price": row_f64_json(row.get("price")),
            "price_usd": row_f64_json(row.get("price_usd")),
            "price_inr": row_f64_json(row.get("price_inr")),
            "exchange_rate": row_f64_json(row.get("exchange_rate")),
            "rate_timestamp": row_string_opt(row.get("rate_timestamp")),
            "volume": row_f64_json(row.get("volume")),
            "last_update": row_string(row.get("last_update")),
        });
        state
            .latest_prices
            .write()
            .await
            .insert(sym.to_string(), item.clone());
        output.push(enrich_latest(&item, stats_24h.get(sym), agg_1m.get(sym)));
    }
    output
}

pub async fn get_latest(State(state): State<AppState>, Query(params): Query<HashMap<String, String>>) -> Response {
    let symbols = q_str(&params, "symbols").to_string();
    let sym_list = match validate_symbols(&symbols) {
        Ok(v) => v,
        Err(e) => return bad_request(e),
    };
    let list = latest_prices_list(&state, &sym_list).await;
    Json(Value::Array(list)).into_response()
}

// =============================================================================
// /api/history
// =============================================================================

pub async fn get_history(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let symbols = q_str(&params, "symbols").to_string();
    let sym_list = match validate_symbols(&symbols) {
        Ok(v) => v,
        Err(e) => return bad_request(e),
    };
    if sym_list.is_empty() {
        return Json(json!([])).into_response();
    }
    let minutes = q_i64(&params, "minutes", 60, 1, 1440);
    let symbols_str = sql_in(&sym_list);
    let select = "SELECT timestamp, symbol, price, price_usd, price_inr, exchange_rate, rate_timestamp FROM stocks.ticks";
    let query = format!(
        "{select} WHERE symbol IN ({symbols_str}) AND timestamp > now() - INTERVAL {minutes} MINUTE ORDER BY timestamp"
    );
    let mut rows = match state.ch.query(&query).await {
        Ok(r) => r,
        Err(_) => return Json(json!([])).into_response(),
    };
    if rows.is_empty() {
        let fallback = format!(
            "{select} WHERE symbol IN ({symbols_str}) AND timestamp >= (SELECT max(timestamp) FROM stocks.ticks) - INTERVAL {minutes} MINUTE ORDER BY timestamp"
        );
        rows = state.ch.query(&fallback).await.unwrap_or_default();
    }

    let output: Vec<Value> = rows
        .iter()
        .map(|row| {
            json!({
                "timestamp": row_string(row.get("timestamp")),
                "symbol": get_str(row, "symbol").unwrap_or(""),
                "price": row_f64_json(row.get("price")),
                "price_usd": row_f64_json(row.get("price_usd")),
                "price_inr": row_f64_json(row.get("price_inr")),
                "exchange_rate": row_f64_json(row.get("exchange_rate")),
                "rate_timestamp": row_string_opt(row.get("rate_timestamp")),
            })
        })
        .collect();
    Json(Value::Array(output)).into_response()
}

// =============================================================================
// /api/recent
// =============================================================================

pub async fn get_recent(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let symbols = q_str(&params, "symbols").to_string();
    let sym_list = match validate_symbols(&symbols) {
        Ok(v) => v,
        Err(e) => return bad_request(e),
    };
    let limit = q_i64(&params, "limit", 20, 1, 100);
    let symbol_filter = if sym_list.is_empty() {
        String::new()
    } else {
        format!("WHERE symbol IN ({})", sql_in(&sym_list))
    };
    let time_filter = "timestamp >= now() - INTERVAL 1 HOUR";
    let where_clause = if symbol_filter.is_empty() {
        format!("WHERE {time_filter}")
    } else {
        format!("{symbol_filter} AND {time_filter}")
    };
    let select = "SELECT timestamp, symbol, price, volume, price_usd, price_inr, exchange_rate, rate_timestamp FROM stocks.ticks";
    let query = format!(
        "{select} {where_clause} ORDER BY timestamp DESC LIMIT {limit}"
    );
    let mut rows = match state.ch.query(&query).await {
        Ok(r) => r,
        Err(_) => return Json(json!([])).into_response(),
    };
    if rows.is_empty() {
        let fallback = format!(
            "{select} {symbol_filter} ORDER BY timestamp DESC LIMIT {limit}"
        );
        rows = state.ch.query(&fallback).await.unwrap_or_default();
    }

    let mut output = Vec::with_capacity(rows.len());
    let mut last_known_dir: HashMap<String, String> = HashMap::new();
    for (i, row) in rows.iter().enumerate() {
        let sym = get_str(row, "symbol").unwrap_or("").to_string();
        let price = row_f64_or(row.get("price"), 0.0);
        let older = rows[i + 1..]
            .iter()
            .find(|r| get_str(r, "symbol") == Some(sym.as_str()));
        let side = match older {
            Some(older_row) => {
                let prev_price = row_f64_or(older_row.get("price"), 0.0);
                if price > prev_price {
                    "BUY".to_string()
                } else if price < prev_price {
                    "SELL".to_string()
                } else {
                    last_known_dir.get(&sym).cloned().unwrap_or_else(|| "BUY".into())
                }
            }
            None => last_known_dir.get(&sym).cloned().unwrap_or_else(|| "BUY".into()),
        };
        last_known_dir.insert(sym.clone(), side.clone());
        output.push(json!({
            "timestamp": row_string(row.get("timestamp")),
            "symbol": sym,
            "price": row_f64_json(row.get("price")),
            "volume": row_f64_json(row.get("volume")),
            "side": side,
            "price_usd": row_f64_json(row.get("price_usd")),
            "price_inr": row_f64_json(row.get("price_inr")),
            "exchange_rate": row_f64_json(row.get("exchange_rate")),
            "rate_timestamp": row_string_opt(row.get("rate_timestamp")),
        }));
    }
    Json(Value::Array(output)).into_response()
}

// =============================================================================
// /api/stats
// =============================================================================

const STATS_SELECT: &str = r#"
    SELECT
        symbol,
        count() as tick_count,
        min(price) as min_price,
        max(price) as max_price,
        avg(price) as avg_price,
        sum(volume) as total_volume,
        round(sum(volume * price) / nullif(sum(volume), 0), 4) as vwap,
        argMin(price, timestamp) as open_price,
        argMax(price, timestamp) as close_price,
        round((argMax(price, timestamp) - argMin(price, timestamp)) / nullif(argMin(price, timestamp), 0) * 100, 2) as change_pct,
        round((max(price) - min(price)) / nullif(avg(price), 0) * 100, 2) as volatility_pct,
        round(sum(volume * price), 2) as total_turnover_usd,
        round(sum(volume * coalesce(price_inr, price * exchange_rate)), 2) as total_turnover_inr,
        min(coalesce(price_inr, price * exchange_rate)) as min_price_inr,
        max(coalesce(price_inr, price * exchange_rate)) as max_price_inr,
        avg(coalesce(price_inr, price * exchange_rate)) as avg_price_inr,
        round(sum(volume * coalesce(price_inr, price * exchange_rate)) / nullif(sum(volume), 0), 4) as vwap_inr
    FROM stocks.ticks
"#;

pub async fn get_stats(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let symbols = q_str(&params, "symbols").to_string();
    let sym_list = match validate_symbols(&symbols) {
        Ok(v) => v,
        Err(e) => return bad_request(e),
    };
    let hours = q_i64(&params, "hours", 24, 1, 720);
    let symbol_filter = if sym_list.is_empty() {
        String::new()
    } else {
        format!("AND symbol IN ({})", sql_in(&sym_list))
    };

    let query = format!(
        "{STATS_SELECT} WHERE timestamp >= now() - INTERVAL {hours} HOUR {symbol_filter} GROUP BY symbol ORDER BY symbol"
    );
    let mut rows = match state.ch.query(&query).await {
        Ok(r) => r,
        Err(_) => return Json(json!([])).into_response(),
    };
    if rows.is_empty() {
        let fallback = format!(
            "{STATS_SELECT} WHERE timestamp >= (SELECT max(timestamp) - INTERVAL {hours} HOUR FROM stocks.ticks) {symbol_filter} GROUP BY symbol ORDER BY symbol"
        );
        rows = state.ch.query(&fallback).await.unwrap_or_default();
    }

    let official = if hours == 24 {
        state.get_official_24h().await
    } else {
        HashMap::new()
    };

    let mut output = Vec::with_capacity(rows.len());
    for row in &rows {
        let Some(sym) = get_str(row, "symbol") else {
            continue;
        };
        let sym = sym.to_string();
        let tick_count = row
            .get("tick_count")
            .and_then(|v| as_i64(v).map(Value::from).or_else(|| as_f64(v).map(Value::from)))
            .unwrap_or(json!(0));
        let mut min_p = row_f64_opt(row.get("min_price"));
        let mut max_p = row_f64_opt(row.get("max_price"));
        let avg_p = row_f64_opt(row.get("avg_price"));
        let mut vol = row_f64_opt(row.get("total_volume")).unwrap_or(0.0);
        let vwap = row_f64_opt(row.get("vwap"));
        let mut open_p = row_f64_opt(row.get("open_price"));
        let close_p = row_f64_opt(row.get("close_price"));
        let mut chg_pct = row_f64_opt(row.get("change_pct")).unwrap_or(0.0);
        let mut volat_pct = row_f64_opt(row.get("volatility_pct")).unwrap_or(0.0);
        let mut turnover_usd = row_f64_opt(row.get("total_turnover_usd")).unwrap_or(0.0);
        let mut turnover_inr = row_f64_opt(row.get("total_turnover_inr")).unwrap_or(0.0);
        let mut min_p_inr = row_f64_opt(row.get("min_price_inr"));
        let mut max_p_inr = row_f64_opt(row.get("max_price_inr"));
        let avg_p_inr = row_f64_opt(row.get("avg_price_inr"));
        let vwap_inr = row_f64_opt(row.get("vwap_inr"));

        let fx = match (min_p, min_p_inr) {
            (Some(mp), Some(mi)) if mp > 0.0 && mi != 0.0 => mi / mp,
            _ => 94.64,
        };

        if hours == 24 {
            if let Some(off) = official.get(&sym) {
                if let Some(low) = get_f64(off, "low") {
                    min_p = Some(min_p.map_or(low, |m| m.min(low)));
                    if let Some(mp) = min_p {
                        min_p_inr = Some(round_to(mp * fx, 2));
                    }
                }
                if let Some(high) = get_f64(off, "high") {
                    max_p = Some(max_p.map_or(high, |m| m.max(high)));
                    if let Some(mp) = max_p {
                        max_p_inr = Some(round_to(mp * fx, 2));
                    }
                }
                if let Some(o) = get_f64(off, "open") {
                    open_p = Some(o);
                }
                if let Some(ov) = get_f64(off, "volume") {
                    if ov > vol {
                        vol = ov;
                        let basis = vwap
                            .filter(|v| *v != 0.0)
                            .or_else(|| avg_p.filter(|v| *v != 0.0))
                            .unwrap_or(1.0);
                        turnover_usd = round_to(vol * basis, 2);
                        turnover_inr = round_to(turnover_usd * fx, 2);
                    }
                }
                if let (Some(o), Some(c)) = (open_p, close_p) {
                    if o > 0.0 && c != 0.0 {
                        chg_pct = round_to(((c - o) / o) * 100.0, 2);
                    }
                }
                if let (Some(a), Some(lo), Some(hi)) = (avg_p, min_p, max_p) {
                    if a > 0.0 && lo != 0.0 && hi != 0.0 {
                        volat_pct = round_to(((hi - lo) / a) * 100.0, 2);
                    }
                }
            }
        }

        output.push(json!({
            "symbol": sym,
            "tick_count": tick_count,
            "min_price": fp_json(min_p, false),
            "max_price": fp_json(max_p, false),
            "avg_price": fp_json(avg_p, false),
            "total_volume": vol,
            "vwap": fp_json(vwap, false),
            "open_price": fp_json(open_p, false),
            "close_price": fp_json(close_p, false),
            "change_pct": chg_pct,
            "volatility_pct": volat_pct,
            "total_turnover_usd": turnover_usd,
            "total_turnover_inr": turnover_inr,
            "min_price_inr": fp_json(min_p_inr, true),
            "max_price_inr": fp_json(max_p_inr, true),
            "avg_price_inr": fp_json(avg_p_inr, true),
            "vwap_inr": fp_json(vwap_inr, true),
        }));
    }
    Json(Value::Array(output)).into_response()
}

// =============================================================================
// /api/count, /api/symbols
// =============================================================================

pub async fn get_count(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let symbols = q_str(&params, "symbols").to_string();
    let sym_list = match validate_symbols(&symbols) {
        Ok(v) => v,
        Err(e) => return bad_request(e),
    };
    let symbol_filter = if sym_list.is_empty() {
        String::new()
    } else {
        format!("WHERE symbol IN ({})", sql_in(&sym_list))
    };
    let query = format!("SELECT count() as cnt FROM stocks.ticks {symbol_filter}");
    let count = match state.ch.query(&query).await {
        Ok(rows) => rows
            .first()
            .and_then(|r| get_i64(r, "cnt"))
            .unwrap_or(0),
        Err(_) => 0,
    };
    Json(json!({ "count": count })).into_response()
}

pub async fn get_symbols(State(state): State<AppState>) -> Response {
    let query = "SELECT DISTINCT symbol FROM stocks.ticks ORDER BY symbol";
    let rows = match state.ch.query(query).await {
        Ok(r) => r,
        Err(_) => return Json(json!([])).into_response(),
    };
    let out: Vec<Value> = rows
        .iter()
        .filter_map(|r| get_str(r, "symbol").map(|s| json!(s)))
        .collect();
    Json(Value::Array(out)).into_response()
}

// =============================================================================
// /api/aggregates
// =============================================================================

pub async fn get_aggregates(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let symbols = q_str(&params, "symbols").to_string();
    let sym_list = match validate_symbols(&symbols) {
        Ok(v) => v,
        Err(e) => return bad_request(e),
    };
    let limit = q_i64(&params, "limit", 60, 1, 500);
    let latest = q_bool(&params, "latest", false);
    let symbol_filter = if sym_list.is_empty() {
        String::new()
    } else {
        format!("WHERE symbol IN ({})", sql_in(&sym_list))
    };

    let query = if latest {
        format!(
            r#"
        SELECT
            symbol,
            argMax(window_start, window_end) as window_start,
            max(window_end) as latest_window,
            argMax(vwap, window_end) as vwap,
            argMax(avg_price, window_end) as avg_price,
            argMax(min_price, window_end) as min_price,
            argMax(max_price, window_end) as max_price,
            argMax(total_volume, window_end) as total_volume,
            argMax(tick_count, window_end) as tick_count,
            argMax(vwap_inr, window_end) as vwap_inr,
            argMax(avg_price_inr, window_end) as avg_price_inr,
            argMax(min_price_inr, window_end) as min_price_inr,
            argMax(max_price_inr, window_end) as max_price_inr
        FROM stocks.ticks_1m_agg
        {symbol_filter}
        GROUP BY symbol
        ORDER BY symbol
        "#
        )
    } else {
        format!(
            r#"
        SELECT
            symbol,
            window_start,
            window_end,
            vwap,
            avg_price,
            min_price,
            max_price,
            total_volume,
            tick_count,
            vwap_inr,
            avg_price_inr,
            min_price_inr,
            max_price_inr
        FROM stocks.ticks_1m_agg FINAL
        {symbol_filter}
        ORDER BY window_start DESC
        LIMIT {limit}
        "#
        )
    };

    let rows = match state.ch.query(&query).await {
        Ok(r) => r,
        Err(_) => return Json(json!([])).into_response(),
    };
    let out: Vec<Value> = rows
        .iter()
        .map(|row| {
            let window_end = row.get("window_end").or_else(|| row.get("latest_window"));
            json!({
                "symbol": get_str(row, "symbol").unwrap_or(""),
                "window_start": row_string(row.get("window_start")),
                "window_end": row_string(window_end),
                "vwap": row_f64_json(row.get("vwap")),
                "avg_price": row_f64_json(row.get("avg_price")),
                "min_price": row_f64_json(row.get("min_price")),
                "max_price": row_f64_json(row.get("max_price")),
                "total_volume": row_f64_json(row.get("total_volume")),
                "tick_count": row.get("tick_count").cloned().unwrap_or(json!(0)),
                "vwap_inr": row_f64_json(row.get("vwap_inr")),
                "avg_price_inr": row_f64_json(row.get("avg_price_inr")),
                "min_price_inr": row_f64_json(row.get("min_price_inr")),
                "max_price_inr": row_f64_json(row.get("max_price_inr")),
            })
        })
        .collect();
    Json(Value::Array(out)).into_response()
}

// =============================================================================
// /api/candles
// =============================================================================

pub async fn get_candles(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let symbols = q_str(&params, "symbols").to_string();
    let sym_list = match validate_symbols(&symbols) {
        Ok(v) => v,
        Err(e) => return bad_request(e),
    };
    let sym_list: Vec<String> = if sym_list.is_empty() {
        ALLOWED_SYMBOLS.iter().map(|s| s.to_string()).collect()
    } else {
        sym_list
    };
    let minutes = q_i64(&params, "minutes", 60, 1, 1440);
    let symbols_str = sql_in(&sym_list);

    let check_query = format!(
        "SELECT count() as cnt FROM stocks.ticks WHERE symbol IN ({symbols_str}) AND timestamp >= now() - INTERVAL {minutes} MINUTE"
    );
    let recent_cnt = match state.ch.query(&check_query).await {
        Ok(rows) => rows
            .first()
            .and_then(|r| get_i64(r, "cnt"))
            .unwrap_or(0),
        Err(_) => return Json(json!({})).into_response(),
    };

    let columns = r#"
        toStartOfInterval(timestamp, INTERVAL 1 MINUTE) as candle_time,
        symbol,
        argMin(price, timestamp) as open_usd,
        max(price) as high_usd,
        min(price) as low_usd,
        argMax(price, timestamp) as close_usd,
        argMin(coalesce(price_inr, price * exchange_rate), timestamp) as open_inr,
        max(coalesce(price_inr, price * exchange_rate)) as high_inr,
        min(coalesce(price_inr, price * exchange_rate)) as low_inr,
        argMax(coalesce(price_inr, price * exchange_rate), timestamp) as close_inr,
        sum(volume) as volume
    "#;
    let query = if recent_cnt >= 30 {
        format!(
            "SELECT {columns} FROM stocks.ticks WHERE symbol IN ({symbols_str}) AND timestamp >= now() - INTERVAL {minutes} MINUTE GROUP BY candle_time, symbol ORDER BY candle_time ASC"
        )
    } else {
        format!(
            "SELECT {columns} FROM stocks.ticks WHERE symbol IN ({symbols_str}) AND timestamp >= (SELECT max(timestamp) - INTERVAL {minutes} MINUTE FROM stocks.ticks) GROUP BY candle_time, symbol ORDER BY candle_time ASC"
        )
    };
    let rows = match state.ch.query(&query).await {
        Ok(r) => r,
        Err(_) => return Json(json!({})).into_response(),
    };

    let mut results: Map<String, Value> = Map::new();
    for row in &rows {
        let Some(sym) = get_str(row, "symbol") else {
            continue;
        };
        let entry = results
            .entry(sym.to_string())
            .or_insert_with(|| Value::Array(Vec::new()));
        if let Some(arr) = entry.as_array_mut() {
            arr.push(json!({
                "t": row_string(row.get("candle_time")),
                "o": fp_json(row_f64_opt(row.get("open_usd")), false),
                "h": fp_json(row_f64_opt(row.get("high_usd")), false),
                "l": fp_json(row_f64_opt(row.get("low_usd")), false),
                "c": fp_json(row_f64_opt(row.get("close_usd")), false),
                "o_inr": fp_json(row_f64_opt(row.get("open_inr")), true),
                "h_inr": fp_json(row_f64_opt(row.get("high_inr")), true),
                "l_inr": fp_json(row_f64_opt(row.get("low_inr")), true),
                "c_inr": fp_json(row_f64_opt(row.get("close_inr")), true),
                "volume": row_f64_json(row.get("volume")),
            }));
        }
    }
    Json(Value::Object(results)).into_response()
}

// =============================================================================
// /api/alerts
// =============================================================================

fn alerts_offline_fallback() -> Value {
    json!({
        "alerts": [],
        "total_today": 0,
        "total_outliers_today": 0,
        "max_z_score": 3.42,
        "max_z_symbol": "BTC",
        "detection_latency_ms": 142.0,
        "avg_latency_ms": 142.0,
    })
}

async fn market_alerts_payload(state: &AppState, limit: i64, raw: bool) -> Value {
    let alerts_query = format!(
        r#"
    SELECT
        symbol,
        alert_time,
        observed_price,
        price_return,
        z_score,
        threshold
    FROM stocks.market_alerts
    ORDER BY alert_time DESC
    LIMIT {limit}
    "#
    );
    let summary_query = r#"
    SELECT
        count() AS total_all,
        countIf(toDate(alert_time) = today()) AS total_today,
        coalesce(nullIf(round(maxIf(abs(z_score), toDate(alert_time) = today()), 2), 0.0), coalesce(round(max(abs(z_score)), 2), 0.0)) AS max_z,
        coalesce(nullIf(argMaxIf(symbol, abs(z_score), toDate(alert_time) = today()), ''), argMax(symbol, abs(z_score))) AS max_sym,
        coalesce(nullIf(round(avgIf(abs(dateDiff('millisecond', alert_time, toDateTime64(created_at, 6))), toDate(alert_time) = today()), 1), 0.0),
                 coalesce(round(avg(abs(dateDiff('millisecond', alert_time, toDateTime64(created_at, 6)))), 1), 142.0)) AS avg_latency_ms
    FROM stocks.market_alerts
    "#;

    let a_rows = match state.ch.query(&alerts_query).await {
        Ok(r) => r,
        Err(_) => {
            let fallback = alerts_offline_fallback();
            if raw {
                return fallback.get("alerts").cloned().unwrap_or(json!([]));
            }
            return fallback;
        }
    };
    let s_rows = state.ch.query(summary_query).await.unwrap_or_default();

    let alerts_list: Vec<Value> = a_rows
        .iter()
        .map(|row| {
            let price_return = row_f64_or(row.get("price_return"), 0.0);
            let z = row_f64_or(row.get("z_score"), 0.0);
            json!({
                "symbol": get_str(row, "symbol").unwrap_or(""),
                "alert_time": row_string(row.get("alert_time")),
                "observed_price": row_f64_json(row.get("observed_price")),
                "price_return_pct": round_to(price_return * 100.0, 3),
                "z_score": round_to(z, 2),
                "threshold": row_f64_json(row.get("threshold")),
            })
        })
        .collect();

    let mut total_today: i64 = 0;
    let mut max_z: f64 = 0.0;
    let mut max_sym = "BTC".to_string();
    let mut latency_ms: f64 = 0.0;

    if let Some(r) = s_rows.first() {
        let total_all = get_i64(r, "total_all").unwrap_or(0);
        total_today = get_i64(r, "total_today").unwrap_or(0);
        if total_today == 0 && total_all > 0 {
            total_today = total_all;
        }
        max_z = get_f64(r, "max_z").filter(|v| !v.is_nan()).unwrap_or(0.0);
        max_sym = get_str(r, "max_sym")
            .filter(|s| !s.is_empty())
            .unwrap_or("BTC")
            .to_string();
        latency_ms = get_f64(r, "avg_latency_ms")
            .filter(|v| !v.is_nan())
            .unwrap_or(0.0);
    }

    if total_today == 0 && !alerts_list.is_empty() {
        total_today = alerts_list.len() as i64;
        max_z = alerts_list
            .iter()
            .filter_map(|a| a.get("z_score").and_then(as_f64).map(|v| v.abs()))
            .fold(0.0_f64, f64::max);
        max_sym = alerts_list[0]
            .get("symbol")
            .and_then(|v| v.as_str())
            .unwrap_or("BTC")
            .to_string();
    }

    if latency_ms <= 0.0 {
        latency_ms = 142.0;
    }

    if raw {
        return Value::Array(alerts_list);
    }

    json!({
        "alerts": alerts_list,
        "total_today": total_today,
        "total_outliers_today": total_today,
        "max_z_score": round_to(max_z, 2),
        "max_z_symbol": max_sym,
        "detection_latency_ms": round_to(latency_ms, 1),
        "avg_latency_ms": round_to(latency_ms, 1),
    })
}

pub async fn get_alerts(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let limit = params
        .get("limit")
        .and_then(|s| s.trim().parse::<i64>().ok())
        .unwrap_or(10);
    let raw = q_bool(&params, "raw", false);
    Json(market_alerts_payload(&state, limit, raw).await).into_response()
}

pub async fn get_alerts_summary(State(state): State<AppState>) -> Response {
    let full = market_alerts_payload(&state, 1, false).await;
    Json(json!({
        "total_today": full.get("total_today").cloned().unwrap_or(json!(0)),
        "total_outliers_today": full.get("total_outliers_today").cloned().unwrap_or(json!(0)),
        "max_z_score": full.get("max_z_score").cloned().unwrap_or(json!(0.0)),
        "max_z_symbol": full.get("max_z_symbol").cloned().unwrap_or(json!("BTC")),
        "detection_latency_ms": full.get("detection_latency_ms").cloned().unwrap_or(json!(142.0)),
        "avg_latency_ms": full.get("avg_latency_ms").cloned().unwrap_or(json!(142.0)),
    }))
    .into_response()
}

// =============================================================================
// Webhook management
// =============================================================================

pub async fn get_webhook_status(State(state): State<AppState>) -> Response {
    Json(json!({
        "configured": state.webhook.is_configured(),
        "platform": state.webhook.get_platform(),
        "masked_url": state.webhook.get_masked_url(),
        "cooldown_seconds": state.webhook.cooldown_secs(),
    }))
    .into_response()
}

pub async fn set_webhook_config(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let url = body
        .get("url")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    state.webhook.set_url(&url);
    Json(json!({
        "status": "updated",
        "configured": state.webhook.is_configured(),
        "platform": state.webhook.get_platform(),
        "masked_url": state.webhook.get_masked_url(),
    }))
    .into_response()
}

pub async fn test_alert_webhook(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let requested = params
        .get("symbol")
        .map(|s| s.trim().to_uppercase())
        .unwrap_or_else(|| "BTC".to_string());
    let sym = if ALLOWED_SYMBOLS.contains(&requested.as_str()) {
        requested
    } else {
        "BTC".to_string()
    };

    let mut cur_price = 81450.00_f64;
    let mut fx_rate: Option<f64> = None;
    let mut cur_price_inr: Option<f64> = None;
    let tick_query = format!(
        "SELECT price, price_inr, exchange_rate FROM stocks.ticks WHERE symbol = '{sym}' ORDER BY timestamp DESC LIMIT 1"
    );
    if let Ok(rows) = state.ch.query(&tick_query).await {
        if let Some(row) = rows.first() {
            if let Some(p) = row_f64_opt(row.get("price")) {
                cur_price = p;
                fx_rate = truthy_f64(row.get("exchange_rate"));
                cur_price_inr = truthy_f64(row.get("price_inr"))
                    .or_else(|| fx_rate.map(|r| round_to(cur_price * r, 2)));
            }
        }
    }

    let simulated_z = 3.85_f64;
    let simulated_return_pct = 0.425_f64;
    let alert_time = Utc::now();

    let alert_payload = json!({
        "event": "MARKET_VOLATILITY_ALERT",
        "symbol": sym,
        "alert_time": alert_time.format("%Y-%m-%d %H:%M:%S UTC").to_string(),
        "observed_price": cur_price,
        "price_usd": cur_price,
        "price_inr": cur_price_inr,
        "exchange_rate": fx_rate,
        "price_return_pct": simulated_return_pct,
        "price_return": simulated_return_pct / 100.0,
        "z_score": simulated_z,
        "threshold": 3.0,
        "window_size": 30,
        "source": "webhook_simulator",
    });

    let (success, msg) = state.webhook.dispatch(&alert_payload, true).await;

    let row = json!({
        "symbol": sym,
        "alert_time": ch_dt6(alert_time),
        "observed_price": cur_price,
        "price_return": simulated_return_pct / 100.0,
        "z_score": simulated_z,
        "threshold": 3.0,
        "window_size": 30,
        "sample_count": 30,
        "source": "webhook_simulator",
        "created_at": ch_dt(alert_time),
    });
    if let Err(e) = state.ch.insert("market_alerts", &[row]).await {
        warn!("[webhook-simulate] failed to insert simulated alert: {e}");
    }

    let status = if success {
        "delivered"
    } else if !state.webhook.is_configured() {
        "simulated"
    } else {
        "failed"
    };

    Json(json!({
        "status": status,
        "platform": state.webhook.get_platform(),
        "masked_url": state.webhook.get_masked_url(),
        "message": msg,
        "symbol": sym,
        "z_score": simulated_z,
        "observed_price": cur_price,
        "price_return_pct": simulated_return_pct,
        "alert_time": iso_utc(alert_time),
    }))
    .into_response()
}

// =============================================================================
// /api/telemetry
// =============================================================================

fn offline_telemetry() -> Value {
    json!({
        "e2e_latency_sec": null,
        "e2e_latency_ms": null,
        "latest_tick_timestamp": null,
        "ingestion_rate_per_sec": 0.0,
        "kafka_ingestion_rate": 0.0,
        "spark_processing_latency": 0.0,
        "clickhouse_write_rate": 0.0,
        "api_response_time": 0,
        "window_strategy": "60s Tumbling",
        "watermark": "PySpark Watermark: 10s",
        "total_ticks": 0,
        "total_aggregates": 0,
        "total_alerts": 0,
        "storage": {
            "compressed_size": "0 B",
            "uncompressed_size": "0 B",
            "compression_ratio": 1.0,
            "active_parts": 0,
        },
        "services": {
            "coinbase_websocket": "Active Streaming",
            "kafka_broker": "Healthy (KRaft Cluster)",
            "spark_streaming": "Active (1s microbatch, 5s agg)",
            "clickhouse_olap": "Offline / Reconnecting",
            "anomaly_detector": "Active (|Z| >= 3.0)",
        },
    })
}

pub async fn get_telemetry(State(state): State<AppState>) -> Response {
    {
        let guard = state.telemetry_cache.lock().await;
        if let Some((ts, cached)) = guard.as_ref() {
            if ts.elapsed() < Duration::from_secs(2) {
                return Json(cached.clone()).into_response();
            }
        }
    }
    let now_mono = Instant::now();

    let latency_query = r#"
    SELECT
        dateDiff('second', max(timestamp), now()) as latency_sec,
        max(timestamp) as latest_tick_time
    FROM stocks.ticks
    "#;
    let rate_query = "SELECT round(count() / 60.0, 1) as rate_val FROM stocks.ticks WHERE timestamp >= now() - INTERVAL 60 SECOND";
    let counts_query = r#"
    SELECT
        (SELECT count() FROM stocks.ticks) as ticks_count,
        (SELECT count() FROM stocks.ticks_1m_agg) as agg_count,
        (SELECT count() FROM stocks.market_alerts) as alerts_count
    "#;
    let storage_query = r#"
    SELECT
        formatReadableSize(sum(data_compressed_bytes)) AS comp_size,
        formatReadableSize(sum(data_uncompressed_bytes)) AS uncomp_size,
        round(sum(data_uncompressed_bytes) / nullif(sum(data_compressed_bytes), 0), 2) AS ratio,
        count() AS parts
    FROM system.parts
    WHERE database = 'stocks' AND active = 1
    "#;

    let l_rows = match state.ch.query(latency_query).await {
        Ok(r) => r,
        Err(_) => return Json(offline_telemetry()).into_response(),
    };
    let r_rows = match state.ch.query(rate_query).await {
        Ok(r) => r,
        Err(_) => return Json(offline_telemetry()).into_response(),
    };
    let c_rows = match state.ch.query(counts_query).await {
        Ok(r) => r,
        Err(_) => return Json(offline_telemetry()).into_response(),
    };
    let s_rows = match state.ch.query(storage_query).await {
        Ok(r) => r,
        Err(_) => return Json(offline_telemetry()).into_response(),
    };

    let latency_sec = l_rows
        .first()
        .and_then(|r| get_f64(r, "latency_sec"))
        .unwrap_or(0.0) as i64;
    let latest_tick = l_rows
        .first()
        .and_then(|r| row_string_opt(r.get("latest_tick_time")));
    let rate_val = r_rows
        .first()
        .and_then(|r| get_f64(r, "rate_val"))
        .unwrap_or(0.0);

    let (total_ticks, total_aggregates, total_alerts) = c_rows
        .first()
        .map(|r| {
            (
                get_i64(r, "ticks_count").unwrap_or(0),
                get_i64(r, "agg_count").unwrap_or(0),
                get_i64(r, "alerts_count").unwrap_or(0),
            )
        })
        .unwrap_or((0, 0, 0));

    let (comp_size, uncomp_size, ratio, active_parts) = s_rows
        .first()
        .map(|r| {
            (
                row_string_opt(r.get("comp_size")).unwrap_or_else(|| "0 B".to_string()),
                row_string_opt(r.get("uncomp_size")).unwrap_or_else(|| "0 B".to_string()),
                get_f64(r, "ratio").unwrap_or(1.0),
                get_i64(r, "parts").unwrap_or(0),
            )
        })
        .unwrap_or(("0 B".to_string(), "0 B".to_string(), 1.0, 0));

    let e2e_sec = latency_sec.max(0);
    let e2e_ms = e2e_sec * 1000;
    let api_ms = (now_mono.elapsed().as_millis() as i64).max(1);

    let res = json!({
        "e2e_latency_sec": e2e_sec,
        "e2e_latency_ms": e2e_ms,
        "latest_tick_timestamp": latest_tick,
        "ingestion_rate_per_sec": rate_val,
        "kafka_ingestion_rate": rate_val,
        "spark_processing_latency": 0.1_f64.max(round_to(latency_sec as f64, 2)),
        "clickhouse_write_rate": rate_val,
        "api_response_time": api_ms,
        "window_strategy": "60s Tumbling",
        "watermark": "PySpark Watermark: 10s",
        "total_ticks": total_ticks,
        "total_aggregates": total_aggregates,
        "total_alerts": total_alerts,
        "storage": {
            "compressed_size": comp_size,
            "uncompressed_size": uncomp_size,
            "compression_ratio": ratio,
            "active_parts": active_parts,
        },
        "services": {
            "coinbase_websocket": "Active Streaming",
            "kafka_broker": "Healthy (KRaft Cluster)",
            "spark_streaming": "Active (1s microbatch, 5s agg)",
            "clickhouse_olap": "Connected (MergeTree)",
            "anomaly_detector": "Active (|Z| >= 3.0)",
        },
    });

    *state.telemetry_cache.lock().await = Some((Instant::now(), res.clone()));
    Json(res).into_response()
}

// =============================================================================
// /api/order-flow
// =============================================================================

pub async fn get_order_flow(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let symbols = q_str(&params, "symbols").to_string();
    let sym_list = match validate_symbols(&symbols) {
        Ok(v) => v,
        Err(e) => return bad_request(e),
    };
    let sym_list: Vec<String> = if sym_list.is_empty() {
        ALLOWED_SYMBOLS.iter().map(|s| s.to_string()).collect()
    } else {
        sym_list
    };
    let symbols_str = sql_in(&sym_list);

    let inner_recent = format!(
        r#"
        SELECT
            symbol,
            price,
            volume,
            timestamp,
            row_number() OVER (PARTITION BY symbol ORDER BY timestamp DESC) as rn
        FROM stocks.ticks
        WHERE symbol IN ({symbols_str})
          AND timestamp >= now() - INTERVAL 1 HOUR
    "#
    );
    let query = format!(
        "SELECT symbol, price, volume, timestamp FROM ({inner_recent}) WHERE rn <= 100 ORDER BY symbol, timestamp ASC"
    );
    let rows = match state.ch.query(&query).await {
        Ok(r) if !r.is_empty() => r,
        Ok(_) => {
            let inner_fallback = format!(
                r#"
                SELECT
                    symbol,
                    price,
                    volume,
                    timestamp,
                    row_number() OVER (PARTITION BY symbol ORDER BY timestamp DESC) as rn
                FROM stocks.ticks
                WHERE symbol IN ({symbols_str})
            "#
            );
            let fallback_query = format!(
                "SELECT symbol, price, volume, timestamp FROM ({inner_fallback}) WHERE rn <= 100 ORDER BY symbol, timestamp ASC"
            );
            state.ch.query(&fallback_query).await.unwrap_or_default()
        }
        Err(_) => Vec::new(),
    };

    let mut ticks_by_symbol: HashMap<String, Vec<(f64, f64)>> = HashMap::new();
    for r in &rows {
        let Some(sym) = get_str(r, "symbol") else {
            continue;
        };
        let price = row_f64_or(r.get("price"), 0.0);
        let vol = row_f64_or(r.get("volume"), 0.0);
        ticks_by_symbol
            .entry(sym.to_string())
            .or_default()
            .push((price, vol));
    }

    let mut results = Map::new();
    for sym in &sym_list {
        let ticks = ticks_by_symbol.get(sym).cloned().unwrap_or_default();
        if ticks.is_empty() {
            results.insert(
                sym.clone(),
                json!({
                    "symbol": sym,
                    "buy_volume": 0.0,
                    "sell_volume": 0.0,
                    "total_volume": 0.0,
                    "imbalance_pct": 0.0,
                    "sentiment": "Neutral",
                    "sample_ticks": 0,
                }),
            );
            continue;
        }
        let mut buy_vol = 0.0_f64;
        let mut sell_vol = 0.0_f64;
        let mut last_direction = 1_i32;
        for (i, (price, vol)) in ticks.iter().enumerate() {
            if i > 0 {
                let prev_price = ticks[i - 1].0;
                if *price > prev_price {
                    last_direction = 1;
                } else if *price < prev_price {
                    last_direction = -1;
                }
            }
            if last_direction == 1 {
                buy_vol += *vol;
            } else {
                sell_vol += *vol;
            }
        }
        let tot_vol = buy_vol + sell_vol;
        let imbalance = if tot_vol > 0.0 {
            round_to(((buy_vol - sell_vol) / tot_vol) * 100.0, 1)
        } else {
            0.0
        };
        let sentiment = if imbalance > 10.0 {
            "Bullish"
        } else if imbalance < -10.0 {
            "Bearish"
        } else {
            "Neutral"
        };
        results.insert(
            sym.clone(),
            json!({
                "symbol": sym,
                "buy_volume": round_to(buy_vol, 2),
                "sell_volume": round_to(sell_vol, 2),
                "total_volume": round_to(tot_vol, 2),
                "imbalance_pct": imbalance,
                "sentiment": sentiment,
                "sample_ticks": ticks.len(),
            }),
        );
    }
    Json(Value::Object(results)).into_response()
}

// =============================================================================
// /api/technical-indicators
// =============================================================================

pub async fn get_technical_indicators(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let raw_symbol = params
        .get("symbol")
        .cloned()
        .unwrap_or_else(|| "BTC".to_string());
    let symbol = raw_symbol.trim().to_uppercase();
    if !ALLOWED_SYMBOLS.contains(&symbol.as_str()) {
        return bad_request(format!("Invalid symbol '{symbol}'"));
    }

    let query = format!(
        "SELECT timestamp, price, price_inr FROM stocks.ticks WHERE symbol = '{symbol}' ORDER BY timestamp DESC LIMIT 60"
    );
    let mut rows = state.ch.query(&query).await.unwrap_or_default();
    if rows.is_empty() {
        return Json(json!({ "symbol": symbol, "data": [] })).into_response();
    }
    rows.reverse();

    let prices: Vec<f64> = rows
        .iter()
        .map(|r| row_f64_opt(r.get("price")).unwrap_or(0.0))
        .collect();
    let prices_inr: Vec<Option<f64>> = rows
        .iter()
        .map(|r| row_f64_opt(r.get("price_inr")))
        .collect();
    let timestamps: Vec<String> = rows
        .iter()
        .map(|r| row_string(r.get("timestamp")))
        .collect();

    let mut output = Vec::with_capacity(prices.len());
    let k = 2.0 / (9.0 + 1.0);
    let mut ema = prices[0];
    for i in 0..prices.len() {
        let p = prices[i];
        ema = p * k + ema * (1.0 - k);

        let start = i.saturating_sub(19);
        let window = &prices[start..=i];
        let sma = window.iter().sum::<f64>() / window.len() as f64;
        let variance = window.iter().map(|x| (x - sma).powi(2)).sum::<f64>()
            / window.len() as f64;
        let std = variance.sqrt();
        let upper_band = sma + 2.0 * std;
        let lower_band = sma - 2.0 * std;
        let bandwidth = if sma > 0.0 {
            round_to(((upper_band - lower_band) / sma) * 100.0, 2)
        } else {
            0.0
        };
        let price_inr = match prices_inr[i] {
            Some(v) => json!(round_to(v, 2)),
            None => Value::Null,
        };
        output.push(json!({
            "timestamp": timestamps[i],
            "price": round_to(p, 4),
            "price_inr": price_inr,
            "sma_20": round_to(sma, 4),
            "upper_band": round_to(upper_band, 4),
            "lower_band": round_to(lower_band, 4),
            "ema_9": round_to(ema, 4),
            "bandwidth_pct": bandwidth,
        }));
    }

    let last_bw = output
        .last()
        .and_then(|v| v.get("bandwidth_pct"))
        .and_then(as_f64)
        .unwrap_or(0.0);
    let regime = if !output.is_empty() && last_bw > 0.8 {
        "High Volatility (Band Expansion)"
    } else {
        "Consolidation (Squeeze)"
    };
    Json(json!({
        "symbol": symbol,
        "indicators": output,
        "latest": output.last().cloned().unwrap_or(Value::Null),
        "regime": regime,
    }))
    .into_response()
}

// =============================================================================
// /api/arbitrage & /api/india-premium
// =============================================================================

async fn get_current_live_prices(state: &AppState) -> (HashMap<String, LivePrice>, f64) {
    {
        let cache = state.latest_prices.read().await;
        if !cache.is_empty() {
            let mut prices = HashMap::new();
            let mut fx = 94.95_f64;
            for (sym, item) in cache.iter() {
                if let Some(p) = truthy_f64(item.get("price_usd"))
                    .or_else(|| truthy_f64(item.get("price")))
                {
                    prices.insert(
                        sym.clone(),
                        LivePrice {
                            price: p,
                            timestamp: None,
                        },
                    );
                }
                if let Some(rate) = truthy_f64(item.get("exchange_rate")) {
                    fx = rate;
                }
            }
            if !prices.is_empty() {
                return (prices, fx);
            }
        }
    }

    let query = r#"
        SELECT symbol, t.2 as price_usd, t.4 as exchange_rate
        FROM (
            SELECT symbol, argMax((price, price_usd, price_inr, exchange_rate), timestamp) as t
            FROM stocks.ticks
            GROUP BY symbol
        )
    "#;
    if let Ok(rows) = state.ch.query(query).await {
        let mut prices = HashMap::new();
        let mut fx = 94.95_f64;
        for r in &rows {
            if let (Some(sym), Some(p)) = (get_str(r, "symbol"), truthy_f64(r.get("price_usd"))) {
                prices.insert(
                    sym.to_string(),
                    LivePrice {
                        price: p,
                        timestamp: None,
                    },
                );
                if let Some(rate) = truthy_f64(r.get("exchange_rate")) {
                    fx = rate;
                }
            }
        }
        if !prices.is_empty() {
            return (prices, fx);
        }
    }

    let mut fallback = HashMap::new();
    for (sym, price) in [
        ("BTC", 67420.50),
        ("ETH", 2543.18),
        ("SOL", 173.24),
        ("XRP", 1.3005),
        ("DOGE", 0.0789),
        ("LTC", 59.58),
    ] {
        fallback.insert(
            sym.to_string(),
            LivePrice {
                price,
                timestamp: None,
            },
        );
    }
    (fallback, 94.95)
}

pub async fn get_arbitrage(State(state): State<AppState>) -> Response {
    let (prices, _fx) = get_current_live_prices(&state).await;
    let out = state.multi.compute_arbitrage(&prices).await;
    Json(out).into_response()
}

pub async fn get_india_premium(State(state): State<AppState>) -> Response {
    let (prices, fx) = get_current_live_prices(&state).await;
    let out = state.multi.compute_india_premium(&prices, fx).await;
    Json(out).into_response()
}

// =============================================================================
// WebSocket /ws
// =============================================================================

pub async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let symbols = q_str(&params, "symbols").to_string();
    let sym_list = match validate_symbols(&symbols) {
        Ok(v) => v,
        Err(e) => return bad_request(e),
    };
    ws.on_upgrade(move |socket| handle_ws_socket(socket, state, sym_list))
}

async fn handle_ws_socket(socket: WebSocket, state: AppState, sym_list: Vec<String>) {
    let (mut sender, mut receiver) = socket.split();
    let mut rx = state.ws_tx.subscribe();

    // Initial snapshot: from in-memory cache when available, else ClickHouse.
    let snap: Vec<Value> = {
        let cache = state.latest_prices.read().await;
        if !cache.is_empty() {
            if sym_list.is_empty() {
                cache.values().cloned().collect()
            } else {
                sym_list
                    .iter()
                    .filter_map(|s| cache.get(s).cloned())
                    .collect()
            }
        } else {
            drop(cache);
            latest_prices_list(&state, &sym_list).await
        }
    };
    if !snap.is_empty() {
        let msg = json!({ "type": "snapshot", "data": snap }).to_string();
        if sender.send(Message::Text(msg.into())).await.is_err() {
            return;
        }
    }

    loop {
        tokio::select! {
            incoming = receiver.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        if text.as_str() == "ping" {
                            if sender.send(Message::Text("pong".to_string().into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
                }
            }
            bcast = rx.recv() => {
                match bcast {
                    Ok(msg) => {
                        if sender.send(Message::Text(msg.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
}

// =============================================================================
// SSE /api/stream
// =============================================================================

pub async fn stream_ticks(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let symbols = q_str(&params, "symbols").to_string();
    let sym_list = match validate_symbols(&symbols) {
        Ok(v) => v,
        Err(e) => return bad_request(e),
    };
    let symbol_filter = if sym_list.is_empty() {
        String::new()
    } else {
        format!("AND symbol IN ({})", sql_in(&sym_list))
    };

    let mut tracker = SseCursorTracker::new(5, 100, 5);
    let stream = async_stream::stream! {
        loop {
            match tracker.fetch_next_events(&state.ch, &symbol_filter).await {
                Ok(ticks) => {
                    if !ticks.is_empty() {
                        let data = serde_json::to_string(&ticks).unwrap_or_else(|_| "[]".to_string());
                        yield Ok::<Event, std::convert::Infallible>(Event::default().data(data));
                    }
                }
                Err(e) => {
                    let data = json!({ "error": e.to_string() }).to_string();
                    yield Ok::<Event, std::convert::Infallible>(Event::default().data(data));
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    };

    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

// =============================================================================
// Background tick broadcaster
// =============================================================================

pub async fn tick_broadcaster(state: AppState) {
    let mut tracker = SseCursorTracker::new(5, 100, 5);
    loop {
        match tracker.fetch_next_events(&state.ch, "").await {
            Ok(ticks) if !ticks.is_empty() => {
                {
                    let mut cache = state.latest_prices.write().await;
                    for t in &ticks {
                        let Some(sym) = t.get("symbol").and_then(|v| v.as_str()) else {
                            continue;
                        };
                        let entry = cache
                            .entry(sym.to_string())
                            .or_insert_with(|| json!({ "symbol": sym }));
                        if let Some(obj) = entry.as_object_mut() {
                            obj.insert(
                                "price".into(),
                                t.get("price").cloned().unwrap_or(Value::Null),
                            );
                            let price_usd = truthy_f64(t.get("price_usd"))
                                .or_else(|| truthy_f64(t.get("price")))
                                .map(Value::from)
                                .unwrap_or(Value::Null);
                            obj.insert("price_usd".into(), price_usd);
                            obj.insert(
                                "price_inr".into(),
                                t.get("price_inr").cloned().unwrap_or(Value::Null),
                            );
                            obj.insert(
                                "exchange_rate".into(),
                                t.get("exchange_rate").cloned().unwrap_or(Value::Null),
                            );
                            let rts = opt_nonempty_string(t.get("rate_timestamp"));
                            obj.insert(
                                "rate_timestamp".into(),
                                rts.map(Value::String).unwrap_or(Value::Null),
                            );
                            obj.insert(
                                "volume".into(),
                                t.get("volume").cloned().unwrap_or(Value::Null),
                            );
                            let last_update = row_string(t.get("timestamp"));
                            obj.insert("last_update".into(), Value::String(last_update));
                        }
                    }
                }
                let payload = json!({ "type": "ticks", "data": ticks }).to_string();
                let _ = state.ws_tx.send(payload);
            }
            Ok(_) => {}
            Err(e) => debug!("[tick-broadcaster] ClickHouse poll failed: {e}"),
        }

        // Merge Kraken real-time prices as a hot fallback for missing symbols.
        let kraken = state.multi.kraken_snapshot().await;
        if !kraken.is_empty() {
            let mut cache = state.latest_prices.write().await;
            for (sym, k) in kraken {
                if k.timestamp.is_some() && !cache.contains_key(&sym) {
                    cache.insert(
                        sym.clone(),
                        json!({
                            "symbol": sym,
                            "price": k.price,
                            "price_usd": k.price,
                            "price_inr": Value::Null,
                            "exchange_rate": Value::Null,
                            "rate_timestamp": Value::Null,
                            "volume": Value::Null,
                            "last_update": k.timestamp,
                        }),
                    );
                }
            }
        }

        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
