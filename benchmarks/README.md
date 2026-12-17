# Python vs Rust benchmark study

This directory records the benchmark comparison between the original
Python/Spark CryptoPulse pipeline (`local_streaming_pipeline`) and the Rust
migration in this repository.

All measurements were taken on **2026-12-16** on the same host, sequentially
(Python first, then Rust), against the same Kafka broker, ClickHouse database,
synthetic tick schema, and API dataset.

## Headline results

- **Streaming consumer:** Rust kept end-to-end visibility latency around
  **0.41 s** vs **1.57 s** for Spark on a paced stream (~3.8× lower), drained
  bursts ~1.8–1.9× faster, and used **~6.6 MiB** of RAM vs **~1.05 GiB** for
  Spark (~160× less).
- **API:** Rust served **3.4–13× more requests/sec** than the FastAPI
  dashboard on every endpoint tested, with **3.5–13× lower median latency**.
- **Producer and anomaly detector:** both kept functional parity; Rust used
  roughly **6× less CPU / 11× less RAM** for the producer and **18× less CPU /
  15× less RAM** for the anomaly detector on the same workload.

## Test environment

| Item | Value |
| --- | --- |
| Host CPU | Intel Core Ultra 5 225H, 8 vCPUs visible in WSL2 |
| Host RAM | 10 GiB |
| OS / kernel | WSL2, `6.6.114.1-microsoft-standard-WSL2` |
| Docker | 29.1.3 |
| Kafka | `apache/kafka:3.7.0` |
| ClickHouse | `clickhouse/clickhouse-server:24.1` (24.1.8.22) |
| Python side | original prebuilt images: Spark 3.5.0, FastAPI/uvicorn dashboard, Python producer and anomaly detector |
| Rust side | release build (`cargo build --release --workspace`) in a minimal `python:3.10-slim` image |

Resource limits used during the runs:

| Service | Limit |
| --- | --- |
| Spark consumer | 2 GB container, `--driver-memory 1g` |
| Rust consumer | 256 MB |
| Rust anomaly detector | 256 MB |
| Python/Rust API | 512 MB |
| Producers | 256 MB |

## Workload

Kafka topic `stock-ticks`, one partition, one replica. Ticks use the same JSON
shape as both producers:

```json
{
  "event_id": "uuid",
  "symbol": "BTC",
  "price": 67000.0,
  "price_usd": 67000.0,
  "price_inr": 6361500.0,
  "exchange_rate": 94.95,
  "rate_timestamp": "2026-12-16 18:00:00",
  "volume": 1.23,
  "timestamp": "2026-12-16T18:00:00.000000+00:00"
}
```

The API benchmark used an identical deterministic dataset seeded into
ClickHouse:

- 300,000 ticks across BTC, ETH, SOL, XRP, DOGE, LTC, spread over 3 hours
- 240 one-minute aggregate rows
- 300 market alerts

## Results

### Streaming consumer

Spark Structured Streaming vs the Rust consumer. The steady test produced 2,000
ticks paced at 500 ticks/s plus 5 unique marker ticks. Probe latency is the time
from marker publish until the marker is visible through a ClickHouse HTTP query
(the probe includes polling/query overhead, so compare relative values).

| Metric | Python / Spark | Rust | Difference |
| --- | ---: | ---: | ---: |
| Steady probe latency, median | **1.57 s** (1.34–1.62 s) | **0.41 s** (0.40–0.89 s) | ~3.8× lower |
| 30k burst — all rows visible | 3.61 s → 8,312 ticks/s | 2.97 s → 10,111 ticks/s | 1.22× faster |
| 30k burst — drain after producer flush | 1.32 s | 0.71 s | ~1.9× faster |
| 150k burst — all rows visible | 13.27 s → 11,301 ticks/s | 12.20 s → 12,296 ticks/s | ~1.09× faster |
| 150k burst — drain after producer flush | 1.09 s | 0.60 s | ~1.8× faster |
| RAM (steady+burst window) | 1,050 MiB avg / 1,070 MiB max | 6.6 MiB avg / 9.4 MiB max | ~160× less |
| CPU (steady+burst window) | 36.1% avg / 151.6% peak | 1.0% avg / 7.1% peak | ~36× less avg |

Spark needed roughly 8–10 seconds to initialize its streaming query; the Rust
consumer was consuming within a few seconds of container start.

Notes:

- The 12–13k msgs/s producer rate is the synthetic load generator's own
  ceiling, so the 150k test shows both consumers keeping up rather than the
  Rust consumer's maximum theoretical throughput.
- `time_to_all_visible_sec` is measured from producer start. The producer run
  itself varied slightly between the two 150k runs (12.19 s vs 11.60 s), so
  `drain_after_flush_sec` is the cleanest consumer comparison.
- The Spark checkpoint directory was reset before each run; the Rust consumer
  used a fresh Kafka group.

Raw data: `results/spark_consumer_*.json`, `results/rust_consumer_*.json`.

### API

Both APIs served the same seeded ClickHouse data. Each endpoint received 200
requests over 16 concurrent keep-alive connections after 3 warm-up requests.
Python is a single uvicorn process; Rust is an axum/tokio multi-threaded
server.

| Endpoint | Python RPS | Rust RPS | Throughput gain | Python p50 | Rust p50 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `/` | 555.8 | 2,685.7 | 4.8× | 26.64 ms | 2.81 ms |
| `/api/latest` | 1,283.8* | 5,577.5 | 4.3× | 11.08 ms | 1.63 ms |
| `/api/history` (BTC, 60m) | 6.2 | 80.9 | 13.0× | 2,475 ms | 186 ms |
| `/api/recent` | 98.4 | 959.6 | 9.8× | 110.7 ms | 14.28 ms |
| `/api/stats` | 70.1 | 260.9 | 3.7× | 219.5 ms | 56.75 ms |
| `/api/aggregates` | 162.1 | 1,572.2 | 9.7× | 98.4 ms | 7.98 ms |
| `/api/candles` | 50.0 | 456.6 | 9.1× | 293.3 ms | 30.37 ms |
| `/api/order-flow` | 48.6 | 404.7 | 8.3× | 265.9 ms | 34.73 ms |
| `/api/technical-indicators` | 155.5 | 1,783.7 | 11.5× | 99.4 ms | 7.29 ms |
| `/api/telemetry` | 1,864.0 | 6,278.8 | 3.4× | 7.9 ms | 1.43 ms |
| `/api/alerts` | 103.5 | 820.9 | 7.9× | 137.9 ms | 16.90 ms |
| `/api/alerts/summary` | 101.0 | 814.4 | 8.1× | 132.7 ms | 17.17 ms |
| `/api/count` | 265.0 | 1,805.4 | 6.8× | 55.2 ms | 7.40 ms |
| `/api/symbols` | 181.5 | 1,384.9 | 7.6× | 83.2 ms | 8.08 ms |

\* The unmodified Python dashboard raises `NameError: name 'ch' is not defined`
at `web_app.py:646` for `/api/latest`. To get a comparable number, the Python
run mounted a temporary copy with that one line changed to
`get_client().query(query)`. The repository source was not modified. The Rust
endpoint works as-is.

Rust p95 stayed below ~93 ms on every endpoint except `/api/history` (277 ms);
Python p95 ranged from 47 ms (`/`) to 3,079 ms (`/api/history`).

Resource usage during the API runs (`docker stats`, sampled):

| Metric | Python API | Rust API |
| --- | ---: | ---: |
| CPU average | 69.0% | 166.6% |
| CPU peak | 99.0% | 594.8% |
| RAM average | 108.8 MiB | 216.0 MiB |
| RAM peak | 125.2 MiB | 339.0 MiB |

The Python process is effectively capped at one core, while Rust uses multiple
cores in parallel. Rust idled at ~4 MiB RSS; after 200 `/api/history` requests
at concurrency 16 its RSS rose to ~232 MiB and stayed allocated (glibc arena
retention), so memory under heavy history load is the one API metric where Rust
was not smaller. The sampler ran for different wall-clock durations
because the Rust benchmark completed much faster.

Raw data: `results/python_api.json`, `results/rust_api.json`,
`results/*_api_resources.json`.

### Producer

Live Coinbase WebSocket feed, 20-second window. Rates are limited by the feed
(~26 trades/s), so both producers kept up; the difference is efficiency.

| Metric | Python | Rust |
| --- | ---: | ---: |
| Messages published | 536 (~26.8/s) | 517 (~25.9/s) |
| CPU avg / peak | 3.9% / 6.2% | 0.6% / 1.0% |
| RAM avg / peak | 22.3 / 22.7 MiB | 1.9 / 2.1 MiB |

Message counts are Kafka offset deltas over the 20 s window, including the
final flush.

Raw data: `results/producer_summary.json`,
`results/python_producer_resources.json`,
`results/rust_producer_resources.json`.

### Anomaly detector

Both detectors consumed the same 6,059-tick stream (300 ticks/s for 20 s) with
a +5% price spike injected every 100 ticks followed by a reversion.

| Metric | Python | Rust |
| --- | ---: | ---: |
| Alerts written | 119 | 119 |
| CPU avg / peak | 16.2% / 24.7% | 0.9% / 1.4% |
| RAM avg / peak | 24.9 / 25.1 MiB | 1.6 / 1.9 MiB |

Raw data: `results/anomaly_summary.json`, `results/anomaly_workload.json`,
`results/python_anomaly_resources.json`,
`results/rust_anomaly_resources.json`.

## Caveats

- These are single-host, single-run measurements. They are useful for relative
  comparison, not as production capacity planning numbers.
- The synthetic producer caps at roughly 12–13k msgs/s on this host. Consumer
  throughput at higher rates was not measured.
- Probe latency includes ClickHouse polling and query overhead (~50 ms polling
  interval plus query execution), so absolute values are conservative and
  should be compared relatively.
- Python `/api/latest` required a one-line temporary patch to benchmark; the
  bug exists in the original Python source and is noted above.
- Spark's 1.05 GiB footprint is largely JVM/Spark baseline. Rust's consumer
  number does not include Kafka or ClickHouse, same as Spark's.
- Rust API memory under concurrent `/api/history` load was higher than Python's
  due to allocator retention; idle memory was far lower.
- Python images were prebuilt from the original project (Spark 3.5.0). The Rust
  binaries were compiled with the release profile on the same host.

## Reproduce

Start infrastructure from this repository:

```bash
docker compose -f docker-compose.rust.yml up -d kafka clickhouse
docker exec -i rust-clickhouse clickhouse-client -n < clickhouse/init.sql
docker exec rust-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --topic stock-ticks --partitions 1 --replication-factor 1 --if-not-exists
```

Build the Rust benchmark image:

```bash
cargo build --release --workspace
./benchmarks/scripts/build_image.sh
```

Run a consumer (Rust example):

```bash
docker run -d --name bench-rust-consumer \
  --network cryptopulse-rust_default --memory 256m \
  -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
  -e CLICKHOUSE_HOST=clickhouse -e CLICKHOUSE_PORT=8123 \
  -e KAFKA_GROUP_ID=bench-consumer-$(date +%s) \
  cryptopulse-rust-bench /usr/local/bin/cryptopulse-consumer
```

Run the synthetic stream inside the Compose network:

```bash
docker run --rm --network cryptopulse-rust_default \
  -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
  -e CLICKHOUSE_URL=http://clickhouse:8123 \
  -v "$PWD/benchmarks/scripts/loadgen.py:/app/loadgen.py:ro" \
  local_streaming_pipeline-anomaly-detector:latest \
  python /app/loadgen.py --count 2000 --rate 500 --markers 5 --marker-interval 1.5
```

Run a burst and wait for visibility:

```bash
python3 benchmarks/scripts/burst_bench.py \
  --count 150000 --timeout 150 \
  --out benchmarks/results/rust_consumer_burst_150k.json
```

Seed the API dataset, start a server, and benchmark it:

```bash
docker exec -i rust-clickhouse clickhouse-client -n < benchmarks/scripts/seed.sql
docker run -d --name bench-rust-api \
  --network cryptopulse-rust_default --memory 512m -p 8502:8502 \
  -e CLICKHOUSE_HOST=clickhouse -e CLICKHOUSE_PORT=8123 \
  -e PORT=8502 -e STATIC_DIR=/app/static \
  cryptopulse-rust-bench /usr/local/bin/cryptopulse-api
python3 benchmarks/scripts/apibench.py \
  --base http://localhost:8502 --requests 200 --concurrency 16 \
  --out benchmarks/results/rust_api.json
```

The Python Spark/dashboard/producer/anomaly images are built from the original
`local_streaming_pipeline` project; the commands above show the Rust side. The
raw results in `results/` were produced with the scripts in `scripts/` and
those prebuilt Python images using the same workflow.

## Files

| Path | Purpose |
| --- | --- |
| `scripts/loadgen.py` | Synthetic tick producer: paced/steady mode, marker latency probes, anomaly spikes |
| `scripts/burst_bench.py` | Burst driver: starts loadgen, polls ClickHouse, reports time-to-visible and post-flush drain |
| `scripts/apibench.py` | Keep-alive HTTP benchmark: RPS, mean, p50/p95/p99, max |
| `scripts/drain.py` | Standalone ClickHouse drain/visibility watcher |
| `scripts/sampler.py` | Samples `docker stats` for CPU/RSS summaries |
| `scripts/seed.sql` | Deterministic 300k-tick API dataset |
| `scripts/Dockerfile.rust` | Minimal image containing the four release binaries and `static/` |
| `scripts/build_image.sh` | Stages release binaries and builds `cryptopulse-rust-bench` |
| `results/` | Raw JSON outputs used for the tables above |

## Cleanup

```bash
docker compose -f docker-compose.rust.yml down -v
docker rmi cryptopulse-rust-bench
```
