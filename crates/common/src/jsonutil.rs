//! Small helpers for dealing with ClickHouse's JSON output.
//!
//! ClickHouse quotes 64-bit integers as strings in JSON (default
//! `output_format_json_quote_64bit_integers=1`), so the accessors accept both
//! numeric and string representations.

use serde_json::Value;

pub fn as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok().filter(|f| f.is_finite()),
        _ => None,
    }
}

pub fn as_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Value::String(s) => s.trim().parse::<i64>().ok().or_else(|| {
            s.trim()
                .parse::<f64>()
                .ok()
                .filter(|f| f.is_finite())
                .map(|f| f as i64)
        }),
        _ => None,
    }
}

pub fn as_str(v: &Value) -> Option<&str> {
    v.as_str()
}

pub fn get_f64(v: &Value, key: &str) -> Option<f64> {
    v.get(key).and_then(as_f64)
}

pub fn get_i64(v: &Value, key: &str) -> Option<i64> {
    v.get(key).and_then(as_i64)
}

pub fn get_str<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(|x| x.as_str())
}

/// `round()` with a fixed number of decimals (Python's `round(value, n)` semantics
/// for display purposes).
pub fn round_to(value: f64, decimals: u32) -> f64 {
    if !value.is_finite() {
        return value;
    }
    let factor = 10f64.powi(decimals as i32);
    (value * factor).round() / factor
}

/// Python truthiness for a JSON value (`None`, `0`, `""`, `[]`, `{}` are falsy).
pub fn is_truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().map(|f| f != 0.0).unwrap_or(true),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_quoted_int64() {
        assert_eq!(as_i64(&Value::String("42".into())), Some(42));
        assert_eq!(as_i64(&serde_json::json!(7)), Some(7));
    }

    #[test]
    fn rounds_like_python() {
        assert_eq!(round_to(1.23456, 2), 1.23);
        assert_eq!(round_to(2.5, 0), 3.0);
    }
}
