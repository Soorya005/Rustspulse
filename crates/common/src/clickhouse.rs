//! Minimal asynchronous ClickHouse client over the HTTP interface (port 8123).
//!
//! Replaces `clickhouse_connect` from the Python stack without pulling in a
//! native dependency. Queries use `FORMAT JSON` and inserts use `JSONEachRow`.

use anyhow::{anyhow, Context, Result};
use reqwest::Client;
use serde_json::Value;
use std::time::Duration;

use crate::config::{env_or, env_parse};

#[derive(Clone, Debug)]
pub struct ChClient {
    http: Client,
    base_url: String,
    database: String,
    user: Option<String>,
    password: Option<String>,
}

impl ChClient {
    /// Build a client from `CLICKHOUSE_HOST`, `CLICKHOUSE_PORT`, `CLICKHOUSE_USER`
    /// and `CLICKHOUSE_PASSWORD` environment variables.
    pub fn from_env(database: &str) -> Self {
        let host = env_or("CLICKHOUSE_HOST", "localhost");
        let port: u16 = env_parse("CLICKHOUSE_PORT", 8123);
        Self::new(format!("http://{host}:{port}"), database)
    }

    pub fn new(base_url: impl Into<String>, database: &str) -> Self {
        let base_url = base_url.into();
        let user = std::env::var("CLICKHOUSE_USER")
            .ok()
            .filter(|s| !s.is_empty());
        let password = std::env::var("CLICKHOUSE_PASSWORD")
            .ok()
            .filter(|s| !s.is_empty());
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15))
            .build()
            .expect("failed to build HTTP client");
        Self {
            http,
            base_url: base_url.trim_end_matches('/').to_string(),
            database: database.to_string(),
            user,
            password,
        }
    }

    fn base_params(&self) -> Vec<(String, String)> {
        let mut params = vec![("database".to_string(), self.database.clone())];
        if let Some(u) = &self.user {
            params.push(("user".to_string(), u.clone()));
        }
        if let Some(p) = &self.password {
            params.push(("password".to_string(), p.clone()));
        }
        params
    }

    pub async fn ping(&self) -> bool {
        let url = format!("{}/ping", self.base_url);
        match self.http.get(url).send().await {
            Ok(resp) => resp.status().is_success(),
            Err(_) => false,
        }
    }

    /// Execute a statement and return the raw text response.
    pub async fn command(&self, sql: &str) -> Result<String> {
        let resp = self
            .http
            .post(&self.base_url)
            .query(&self.base_params())
            .body(sql.to_string())
            .send()
            .await
            .context("ClickHouse request failed")?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!(
                "ClickHouse command failed ({status}): {}",
                text.trim()
            ));
        }
        Ok(text.trim().to_string())
    }

    /// Run a `SELECT` query and return the rows as JSON objects.
    pub async fn query(&self, sql: &str) -> Result<Vec<Value>> {
        let trimmed = sql.trim().trim_end_matches(';');
        let upper = trimmed.to_ascii_uppercase();
        let full = if upper.contains(" FORMAT ") {
            trimmed.to_string()
        } else {
            format!("{trimmed} FORMAT JSON")
        };
        let resp = self
            .http
            .post(&self.base_url)
            .query(&self.base_params())
            .body(full)
            .send()
            .await
            .context("ClickHouse query request failed")?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!(
                "ClickHouse query failed ({status}): {}",
                text.trim()
            ));
        }
        let parsed: Value = serde_json::from_str(&text).with_context(|| {
            format!(
                "invalid ClickHouse JSON response: {}",
                text.chars().take(200).collect::<String>()
            )
        })?;
        Ok(parsed
            .get("data")
            .and_then(|d| d.as_array())
            .cloned()
            .unwrap_or_default())
    }

    /// Insert rows (JSON objects) into `database.table` using `JSONEachRow`.
    pub async fn insert(&self, table: &str, rows: &[Value]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut body = String::with_capacity(rows.len() * 128);
        for row in rows {
            body.push_str(&serde_json::to_string(row)?);
            body.push('\n');
        }
        let sql = format!("INSERT INTO {}.{} FORMAT JSONEachRow", self.database, table);
        let mut params = self.base_params();
        params.push(("query".to_string(), sql));
        // Tolerate optional columns (e.g. `event_id`) and fractional seconds when
        // writing to the simplest `stocks.ticks` schema created by `run.sh`.
        params.push(("input_format_skip_unknown_fields".to_string(), "1".to_string()));
        params.push(("date_time_input_format".to_string(), "best_effort".to_string()));
        let resp = self
            .http
            .post(&self.base_url)
            .query(&params)
            .header(reqwest::header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(body)
            .send()
            .await
            .context("ClickHouse insert request failed")?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "ClickHouse insert into {table} failed ({status}): {}",
                text.trim()
            ));
        }
        Ok(())
    }
}
