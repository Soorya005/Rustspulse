-- Deterministic benchmark dataset for API comparisons.
TRUNCATE TABLE IF EXISTS stocks.ticks;
TRUNCATE TABLE IF EXISTS stocks.ticks_1m_agg;
TRUNCATE TABLE IF EXISTS stocks.market_alerts;

-- 300k ticks across 6 symbols spread over the last 3 hours.
INSERT INTO stocks.ticks
    (event_id, symbol, price, volume, timestamp, price_usd, price_inr, exchange_rate, rate_timestamp)
SELECT
    generateUUIDv4(),
    symbol,
    round(base * (1 + 0.002 * sin(number / 70.0) + 0.0006 * ((number % 23) - 11)), 4) AS price,
    round(0.0005 + (cityHash64(number) % 30000) / 10000.0, 4) AS volume,
    now() - INTERVAL (number % 10800) SECOND AS ts,
    price,
    round(price * 94.95, 2) AS price_inr,
    94.95 AS exchange_rate,
    ts
FROM (
    SELECT
        number,
        multiIf(number % 6 = 0, 'BTC', number % 6 = 1, 'ETH', number % 6 = 2, 'SOL',
                number % 6 = 3, 'XRP', number % 6 = 4, 'DOGE', 'LTC') AS symbol,
        multiIf(number % 6 = 0, 67000., number % 6 = 1, 2500., number % 6 = 2, 170.,
                number % 6 = 3, 1.3, number % 6 = 4, 0.08, 60.) AS base
    FROM numbers(300000)
);

-- 240 recent 1-minute windows per symbol (last 4 hours).
INSERT INTO stocks.ticks_1m_agg
    (symbol, window_start, window_end, vwap, avg_price, min_price, max_price,
     total_volume, tick_count, vwap_inr, avg_price_inr, min_price_inr, max_price_inr)
SELECT
    symbol,
    toDateTime64(now() - INTERVAL (w * 60) SECOND, 6) AS window_start,
    window_start + INTERVAL 60 SECOND AS window_end,
    base * 1.001 AS vwap,
    base AS avg_price,
    base * 0.999 AS min_price,
    base * 1.002 AS max_price,
    10.0 AS total_volume,
    50 AS tick_count,
    base * 94.95 * 1.001 AS vwap_inr,
    base * 94.95 AS avg_price_inr,
    base * 94.95 * 0.999 AS min_price_inr,
    base * 94.95 * 1.002 AS max_price_inr
FROM (
    SELECT
        number AS w,
        multiIf(number % 6 = 0, 'BTC', number % 6 = 1, 'ETH', number % 6 = 2, 'SOL',
                number % 6 = 3, 'XRP', number % 6 = 4, 'DOGE', 'LTC') AS symbol,
        multiIf(number % 6 = 0, 67000., number % 6 = 1, 2500., number % 6 = 2, 170.,
                number % 6 = 3, 1.3, number % 6 = 4, 0.08, 60.) AS base
    FROM numbers(240)
);

-- 300 alerts across the last ~25 hours.
INSERT INTO stocks.market_alerts
    (symbol, alert_time, observed_price, price_return, z_score, threshold,
     window_size, sample_count, source, created_at)
SELECT
    multiIf(number % 6 = 0, 'BTC', number % 6 = 1, 'ETH', number % 6 = 2, 'SOL',
            number % 6 = 3, 'XRP', number % 6 = 4, 'DOGE', 'LTC') AS symbol,
    now64(6) - INTERVAL (number * 300) SECOND AS alert_time,
    67000.0 * (1 + (number % 100) / 10000.0) AS observed_price,
    0.0042 AS price_return,
    3.0 + (number % 50) / 10.0 AS z_score,
    3.0 AS threshold,
    30 AS window_size,
    30 AS sample_count,
    'benchmark' AS source,
    now() - INTERVAL (number * 300) SECOND AS created_at
FROM numbers(300);
