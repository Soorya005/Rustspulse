//! Timestamp parsing/formatting compatible with both the Python producer and ClickHouse.

use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat, TimeZone, Utc};

/// Parse the timestamp formats found across the pipeline:
/// - RFC3339 / ISO-8601 with offset (`2026-10-17T08:29:15.445677+00:00`)
/// - ClickHouse-style naive timestamps (`2026-10-17 08:29:15`, with optional fraction)
/// - Date-only provider timestamps (`2026-10-17`)
pub fn parse_ts(input: &str) -> Option<DateTime<Utc>> {
    let s = input.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Some(dt.with_timezone(&Utc));
    }
    for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S"] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
            return Some(Utc.from_utc_datetime(&ndt));
        }
    }
    if let Ok(nd) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return Some(Utc.from_utc_datetime(&nd.and_hms_opt(0, 0, 0)?));
    }
    None
}

/// `YYYY-MM-DD HH:MM:SS` (ClickHouse `DateTime`).
pub fn ch_dt(dt: DateTime<Utc>) -> String {
    dt.format("%Y-%m-%d %H:%M:%S").to_string()
}

/// `YYYY-MM-DD HH:MM:SS.mmm` (ClickHouse `DateTime64(3)`).
pub fn ch_dt3(dt: DateTime<Utc>) -> String {
    dt.format("%Y-%m-%d %H:%M:%S%.3f").to_string()
}

/// `YYYY-MM-DD HH:MM:SS.ffffff` (ClickHouse `DateTime64(6)`).
pub fn ch_dt6(dt: DateTime<Utc>) -> String {
    dt.format("%Y-%m-%d %H:%M:%S%.6f").to_string()
}

/// Current UTC time formatted for `DateTime64(6)` columns.
pub fn now_ch() -> String {
    ch_dt6(Utc::now())
}

/// ISO-8601 with a `+00:00` suffix, matching Python's `datetime.isoformat()`.
pub fn iso_utc(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::Micros, false)
}

/// Python `datetime.now(timezone.utc).isoformat()` equivalent.
pub fn now_iso() -> String {
    iso_utc(Utc::now())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_rfc3339() {
        let dt = parse_ts("2026-10-17T08:29:15.445677+00:00").unwrap();
        assert_eq!(dt.format("%Y-%m-%d %H:%M:%S").to_string(), "2026-10-17 08:29:15");
    }

    #[test]
    fn parses_clickhouse_style() {
        assert!(parse_ts("2026-10-17 08:29:15.123").is_some());
        assert!(parse_ts("2026-10-17").is_some());
        assert!(parse_ts("not-a-date").is_none());
    }

    #[test]
    fn formats_for_clickhouse() {
        let dt = parse_ts("2026-10-17T08:29:15.445677Z").unwrap();
        assert_eq!(ch_dt6(dt), "2026-10-17 08:29:15.445677");
        assert_eq!(ch_dt3(dt), "2026-10-17 08:29:15.445");
        assert_eq!(ch_dt(dt), "2026-10-17 08:29:15");
    }
}
