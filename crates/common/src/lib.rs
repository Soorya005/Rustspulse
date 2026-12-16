//! Shared building blocks for the CryptoPulse Rust pipeline.
//!
//! This crate replaces the cross-cutting Python helpers:
//! - `ExchangeRateManager` (producer)
//! - `AlertWebhookDispatcher` (anomaly detector + dashboard)
//! - ClickHouse HTTP access (`clickhouse_connect` in Python)
//! - Tick / alert models and timestamp helpers.

pub mod clickhouse;
pub mod config;
pub mod exchange_rate;
pub mod jsonutil;
pub mod models;
pub mod timeutil;
pub mod webhook;

pub use clickhouse::ChClient;
pub use config::{env_or, env_parse};
pub use exchange_rate::ExchangeRateManager;
pub use models::{Tick, ALLOWED_SYMBOLS};
pub use webhook::AlertWebhookDispatcher;
