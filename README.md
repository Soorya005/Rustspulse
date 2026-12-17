# CryptoPulse — Rust

A self-contained Rust implementation of the CryptoPulse real-time crypto
streaming pipeline (`local_streaming_pipeline`). The dashboard SPA is bundled
under `static/`, so this workspace runs on its own; when placed inside the
original Python project as `rust/`, the Python sources remain untouched and
runnable alongside it.

```
Coinbase WS ──► producer ──► Kafka: stock-ticks ──┬──► consumer ─────────► ClickHouse: ticks, ticks_1m_agg
  (+ FX rate)                                     └──► anomaly-detector ──► ClickHouse: market_alerts
                                                       (rolling Z-score)  └─► Webhook (Discord/Telegram/Slack/generic)
ClickHouse + Kraken WS + CoinDCX REST ──► api (axum) ──► REST / WS / SSE + existing static SPA (:8502)
```

## Workspace layout

| Crate | Binary | Replaces |
| --- | --- | --- |
| `crates/common` | (library) | shared models, ClickHouse HTTP client, FX manager, webhook dispatcher, timestamp helpers |
| `crates/producer` | `cryptopulse-producer` | `src/production/producer/crypto_producer.py` |
| `crates/consumer` | `cryptopulse-consumer` | `spark_streaming_clickhouse_consumer.py` (Spark Structured Streaming) |
| `crates/anomaly-detector` | `cryptopulse-anomaly-detector` | `src/production/consumer/anomaly_detector.py` |
| `crates/api` | `cryptopulse-api` | `src/production/dashboard/web_app.py`, `cursor_tracker.py`, `multi_exchange_service.py`, `webhook_dispatcher.py` |

## Functional parity

- **Producer**: subscribes to Coinbase public WebSocket (`ticker` channel) for
  BTC/ETH/SOL/XRP/DOGE/LTC, enriches each trade with a cached USD→INR rate
  (Frankfurter primary, open.er-api.com secondary, stale cache failover), and
  publishes JSON ticks to Kafka topic `stock-ticks` keyed by symbol.
- **Consumer**: reads `stock-ticks` and writes raw ticks to `stocks.ticks`
  (1s batches) and 1-minute tumbling-window aggregates to `stocks.ticks_1m_agg`
  (5s batches) with VWAP, avg/min/max USD & INR, volume and tick count. Uses a
  30-second event-time watermark and drops late events, matching the Spark job.
- **Anomaly detector**: maintains a per-symbol rolling window of price returns,
  scores each new return against prior observations (sample stdev, ddof=1),
  alerts when `|Z| >= threshold` with `min_samples` warm-up, inserts into
  `stocks.market_alerts`, and dispatches platform-specific webhook payloads
  with per-symbol cooldown.
- **API/dashboard**: axum server on `:8502` exposing every endpoint used by the
  static SPA (`/api/latest`, `/history`, `/recent`, `/stats`, `/count`,
  `/symbols`, `/aggregates`, `/candles`, `/alerts`, `/alerts/summary|stats`,
  `/alerts/webhook/status|config|simulate|test`, `/telemetry`, `/order-flow`,
  `/technical-indicators`, `/arbitrage`, `/india-premium`, `/ws`, `/api/stream`),
  serving `crypto_index.html` with cache-busting query params, `/landing`, and
  `/static` from the bundled dashboard assets (`static/`). Also runs the
  background tick broadcaster (ClickHouse → cache + WebSocket), Kraken WS v2
  ingestion, and CoinDCX INR polling.

## Benchmarks

Measured against the original Python/Spark stack on the same host and workload
(see [`benchmarks/README.md`](benchmarks/README.md) for methodology and raw
results):

| Area | Python | Rust | Gain |
| --- | ---: | ---: | ---: |
| Consumer steady probe latency (median) | 1.57 s | 0.41 s | ~3.8× lower |
| Consumer RAM | 1,050 MiB | 6.6 MiB | ~160× less |
| API throughput (14 endpoints) | 6–1,864 RPS | 81–6,279 RPS | 3.4–13× higher |
| API median latency | 7.9–2,475 ms | 1.4–186 ms | 3.5–13× lower |
| Anomaly detector CPU | 16.2% | 0.9% | ~18× less |

The full study, harness scripts, and raw JSON outputs live in
[`benchmarks/`](benchmarks/).

## Quick start — Docker (recommended)

Requirements: Docker with Compose v2. Run from this workspace root (the repo
root of `Rustspulse`, or `rust/` when embedded in the parent project):

```bash
cp .env.example .env          # optional: set ALERT_WEBHOOK_URL
./run_rust.sh
```

`run_rust.sh` starts Kafka (KRaft) and ClickHouse, creates the `stock-ticks`
topic, applies `clickhouse/init.sql`, then builds and starts the producer,
consumer, anomaly detector, and API.

- Dashboard: <http://localhost:8502>
- Health/count check: `curl http://localhost:8502/api/count`

Stop with `Ctrl+C` (the script runs `docker compose down`).

## Quick start — local cargo

Install Rust (stable) and start only Kafka + ClickHouse:

```bash
docker compose -f docker-compose.rust.yml up -d kafka clickhouse
docker exec rust-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic stock-ticks --partitions 1 --replication-factor 1 --if-not-exists
docker exec -i rust-clickhouse clickhouse-client -n < clickhouse/init.sql
```

Then run each binary from the workspace root:

```bash
cargo run --release -p cryptopulse-producer
cargo run --release -p cryptopulse-consumer
cargo run --release -p cryptopulse-anomaly-detector
cargo run --release -p cryptopulse-api
```

The API resolves the dashboard static directory automatically (`STATIC_DIR`
env var first, then `static`, `rust/static`, `../static`, and the parent
monorepo fallbacks `../src/production/dashboard/static`, …). The bundled
`static/` directory works out of the box.

Run checks/tests:

```bash
cargo check --workspace
cargo test --workspace
```

## Configuration

| Variable | Default | Used by | Notes |
| --- | --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | producer, consumer, anomaly | comma-separated hosts (`kafka:29092` in compose) |
| `KAFKA_TOPIC` | `stock-ticks` | producer, consumer, anomaly | |
| `KAFKA_GROUP_ID` | `rust-stream-consumer-v1` / `anomaly-detector-v1` | consumer / anomaly | |
| `COINBASE_WS_URL` | `wss://ws-feed.exchange.coinbase.com` | producer | |
| `FX_CACHE_TTL_SECONDS` | `600` | producer | FX rate cache TTL |
| `CLICKHOUSE_HOST` | `localhost` | consumer, anomaly, API | |
| `CLICKHOUSE_PORT` | `8123` | consumer, anomaly, API | HTTP interface |
| `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` | unset | all ClickHouse clients | optional |
| `WATERMARK_SECONDS` | `30` | consumer | event-time lateness bound |
| `WINDOW_SECONDS` | `60` | consumer | tumbling window size |
| `RAW_BATCH_SECONDS` | `1` | consumer | raw tick micro-batch trigger |
| `AGG_BATCH_SECONDS` | `5` | consumer | aggregate flush trigger |
| `ANOMALY_THRESHOLD` | `3.0` | anomaly | `|Z| >= threshold` |
| `ANOMALY_MIN_SAMPLES` | `10` | anomaly | prior observations required before scoring |
| `ANOMALY_WINDOW_SIZE` | `30` | anomaly | rolling return window per symbol |
| `WEBHOOK_COOLDOWN_SECONDS` | `15` (anomaly) / `5` (API) | anomaly, API | per-symbol webhook throttle |
| `ALERT_WEBHOOK_URL` | empty | anomaly, API | Discord / Telegram / Slack / generic |
| `PORT` | `8502` | API | listen port (`0.0.0.0`) |
| `STATIC_DIR` | auto-detected | API | directory containing `crypto_index.html` & `landing.html` |
| `RUST_LOG` | `info` | all | `tracing` env filter |

Webhook URL formats:

- Discord: `https://discord.com/api/webhooks/...`
- Telegram: `https://api.telegram.org/bot<TOKEN>/sendMessage?chat_id=<ID>` (chat id may also be in the URL fragment)
- Slack: `https://hooks.slack.com/services/...`
- Anything else receives the generic JSON payload.

## ClickHouse schema

`clickhouse/init.sql` is idempotent and matches the schema created by the
top-level `run.sh` (`stocks.ticks`, `stocks.ticks_1m_agg`, `stocks.market_alerts`),
with an additive `event_id UUID DEFAULT generateUUIDv4()` column on `ticks`.
Inserts set `input_format_skip_unknown_fields=1` and
`date_time_input_format=best_effort`, so the Rust services also work against an
existing Python-created database without the `event_id` column.

## Migration notes

- **Python untouched**: when embedded in the original project this workspace
  does not modify the Python scripts, Docker files, or dashboard sources. The
  dashboard SPA is bundled unchanged under `static/` and mounted read-only into
  the API container (`./static:/app/static:ro`); the API still falls back to the
  parent repo's `src/production/dashboard/static` when present.
- **No JVM**: the Spark consumer is replaced by a single async Rust binary using
  the same Kafka consumer group / offset semantics (`latest` fallback) and the
  same windowed aggregation formulas.
- **Cursor tracking**: `crates/api/src/cursor.rs` computes an event signature
  from `(symbol, price, volume, timestamp)` in Rust instead of relying on a
  ClickHouse-side `event_id` column / `cityHash64` keyset, allowing the API to
  stream ticks from minimally provisioned schemas.
- **Dependencies**: `kafka` crate is built with `default-features = false`, and
  HTTP/TLS uses `rustls`, so no OpenSSL system library is required.
