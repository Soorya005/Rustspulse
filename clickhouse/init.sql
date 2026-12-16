-- =============================================================================
-- CryptoPulse (Rust) — ClickHouse schema
-- Mirrors the tables created by the Python `run.sh` deployment script.
-- Idempotent: safe to apply against a fresh container or an existing database.
-- =============================================================================

CREATE DATABASE IF NOT EXISTS stocks;

-- Raw sub-second ticks -------------------------------------------------------
CREATE TABLE IF NOT EXISTS stocks.ticks (
    event_id UUID DEFAULT generateUUIDv4(),
    symbol String,
    price Float64,
    volume Float64,
    timestamp DateTime,
    price_usd Nullable(Float64) DEFAULT price,
    price_inr Nullable(Float64) DEFAULT NULL,
    exchange_rate Nullable(Float64) DEFAULT NULL,
    rate_timestamp Nullable(DateTime) DEFAULT NULL
) ENGINE = MergeTree()
ORDER BY (symbol, timestamp);

-- Dual-currency / event_id columns migration (non-destructive)
ALTER TABLE stocks.ticks ADD COLUMN IF NOT EXISTS event_id UUID DEFAULT generateUUIDv4();
ALTER TABLE stocks.ticks ADD COLUMN IF NOT EXISTS price_usd Nullable(Float64) DEFAULT price;
ALTER TABLE stocks.ticks ADD COLUMN IF NOT EXISTS price_inr Nullable(Float64) DEFAULT NULL;
ALTER TABLE stocks.ticks ADD COLUMN IF NOT EXISTS exchange_rate Nullable(Float64) DEFAULT NULL;
ALTER TABLE stocks.ticks ADD COLUMN IF NOT EXISTS rate_timestamp Nullable(DateTime) DEFAULT NULL;

-- 1-minute windowed aggregates ----------------------------------------------
CREATE TABLE IF NOT EXISTS stocks.ticks_1m_agg (
    symbol String,
    window_start DateTime64(6),
    window_end DateTime64(6),
    vwap Float64,
    avg_price Float64,
    min_price Float64,
    max_price Float64,
    total_volume Float64,
    tick_count UInt32,
    vwap_inr Nullable(Float64) DEFAULT NULL,
    avg_price_inr Nullable(Float64) DEFAULT NULL,
    min_price_inr Nullable(Float64) DEFAULT NULL,
    max_price_inr Nullable(Float64) DEFAULT NULL
) ENGINE = ReplacingMergeTree()
ORDER BY (symbol, window_start);

-- 1m aggregate dual-currency migration (non-destructive)
ALTER TABLE stocks.ticks_1m_agg ADD COLUMN IF NOT EXISTS vwap_inr Nullable(Float64) DEFAULT NULL;
ALTER TABLE stocks.ticks_1m_agg ADD COLUMN IF NOT EXISTS avg_price_inr Nullable(Float64) DEFAULT NULL;
ALTER TABLE stocks.ticks_1m_agg ADD COLUMN IF NOT EXISTS min_price_inr Nullable(Float64) DEFAULT NULL;
ALTER TABLE stocks.ticks_1m_agg ADD COLUMN IF NOT EXISTS max_price_inr Nullable(Float64) DEFAULT NULL;

-- Anomaly alerts -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS stocks.market_alerts (
    symbol         String,
    alert_time     DateTime64(6),
    observed_price Float64,
    price_return   Float64,
    z_score        Float64,
    threshold      Float64,
    window_size    UInt32,
    sample_count   UInt32,
    source         String,
    created_at     DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (symbol, alert_time);
