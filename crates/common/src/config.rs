//! Environment configuration helpers mirroring the Python `os.environ.get` usage.

use std::str::FromStr;

/// Return the environment variable `key`, or `default` when unset/empty.
pub fn env_or(key: &str, default: &str) -> String {
    match std::env::var(key) {
        Ok(v) if !v.is_empty() => v,
        _ => default.to_string(),
    }
}

/// Parse an environment variable, falling back to `default` when unset or invalid.
pub fn env_parse<T: FromStr>(key: &str, default: T) -> T {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<T>().ok())
        .unwrap_or(default)
}
