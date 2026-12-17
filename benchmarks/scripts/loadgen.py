#!/usr/bin/env python3
"""Synthetic Kafka tick load generator with ClickHouse marker-latency probing.

Runs inside a container on the benchmark network (kafka-python-ng available in
the existing pipeline images). Emits the same JSON shape as both producers.
"""
import argparse
import json
import os
import random
import threading
import time
import uuid
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from kafka import KafkaProducer

BASES = {
    "BTC": 67000.0,
    "ETH": 2500.0,
    "SOL": 170.0,
    "XRP": 1.30,
    "DOGE": 0.080,
    "LTC": 60.0,
}


def utc_iso(ts):
    return ts.isoformat(timespec="microseconds")


def ch_count_or_prices(base_url, sql):
    url = f"{base_url}/?database=stocks&query={urllib.parse.quote(sql)}"
    with urllib.request.urlopen(url, timeout=5) as resp:
        payload = json.loads(resp.read().decode())
    return payload.get("data", [])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=20000)
    ap.add_argument("--rate", type=float, default=0.0, help="msgs/sec; 0 = unlimited")
    ap.add_argument("--markers", type=int, default=0)
    ap.add_argument("--spike-every", type=int, default=0, help="inject a +spike_pct move every N ticks along with its reversal")
    ap.add_argument("--spike-pct", type=float, default=0.05)
    ap.add_argument("--marker-interval", type=float, default=2.0)
    ap.add_argument("--symbols", default="BTC,ETH,SOL,XRP,DOGE,LTC")
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    ap.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "stock-ticks"))
    ap.add_argument("--clickhouse", default=os.environ.get("CLICKHOUSE_URL", "http://localhost:8123"))
    args = ap.parse_args()

    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    rng = random.Random(42)
    prices = {s: BASES.get(s, 100.0) for s in symbols}
    fx = 94.95
    marker_base = 800000.0 + (int(time.time()) % 100000) * 10.0
    marker_sent = {}
    marker_seen = {}
    lock = threading.Lock()
    errors = []
    produced = 0
    started_epoch = None
    ended_epoch = None

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap.split(","),
        acks=1,
        linger_ms=5,
        batch_size=16384,
        retries=3,
        api_version_auto_timeout_ms=10000,
    )

    def make_tick(symbol, ts, price=None):
        nonlocal prices
        if price is None:
            p = prices[symbol]
            p *= 1.0 + rng.uniform(-0.0004, 0.0004)
            prices[symbol] = p
            price = p
        rate_ts = ts.strftime("%Y-%m-%d %H:%M:%S")
        return {
            "event_id": str(uuid.uuid4()),
            "symbol": symbol,
            "price": round(price, 8),
            "price_usd": round(price, 8),
            "price_inr": round(price * fx, 2),
            "exchange_rate": fx,
            "rate_timestamp": rate_ts,
            "volume": round(0.0001 + rng.random() * 3.0, 8),
            "timestamp": utc_iso(ts),
        }

    def send(tick):
        nonlocal produced
        producer.send(args.topic, key=tick["symbol"].encode(), value=json.dumps(tick).encode())
        produced += 1

    def poller():
        deadline = time.time() + 90
        while time.time() < deadline:
            with lock:
                pending = [p for p, sent in marker_sent.items() if p not in marker_seen]
            if not pending:
                if marker_sent and len(marker_seen) >= len(marker_sent):
                    # all currently-sent markers resolved; keep waiting for late ones
                    time.sleep(0.2)
                    continue
                time.sleep(0.05)
                continue
            try:
                sql = (
                    "SELECT price FROM stocks.ticks WHERE symbol = 'BTC' "
                    f"AND price >= {marker_base} AND price < {marker_base + 1000} FORMAT JSON"
                )
                rows = ch_count_or_prices(args.clickhouse, sql)
                found = {float(r["price"]) for r in rows}
                now = time.time()
                with lock:
                    for p in pending:
                        if p in found and p not in marker_seen:
                            marker_seen[p] = now
            except Exception as exc:  # noqa: BLE001
                errors.append(f"poller: {exc}")
            time.sleep(0.05)

    poll_thread = threading.Thread(target=poller, daemon=True)
    poll_thread.start()

    start = time.time()
    started_epoch = time.time()
    for i in range(args.count):
        if args.rate > 0:
            target = start + (i / args.rate)
            delay = target - time.time()
            if delay > 0:
                time.sleep(delay)
        sym = symbols[i % len(symbols)]
        if args.spike_every and i > 0 and i % args.spike_every == 0:
            base_px = prices[sym]
            send(make_tick(sym, datetime.now(timezone.utc), price=base_px * (1.0 + args.spike_pct)))
            send(make_tick(sym, datetime.now(timezone.utc)))
        else:
            send(make_tick(sym, datetime.now(timezone.utc)))
    # markers are sent on a wall-clock schedule after the main burst so they are
    # not starved by an unlimited-rate producer; they still exercise the live path.
    for m in range(args.markers):
        time.sleep(args.marker_interval)
        marker_price = marker_base + m + 0.5
        ts = datetime.now(timezone.utc)
        with lock:
            marker_sent[marker_price] = time.time()
        send(make_tick("BTC", ts, price=marker_price))

    producer.flush()
    ended_epoch = time.time()
    produce_sec = ended_epoch - started_epoch

    # Wait for markers (up to 20s after the last one).
    if args.markers:
        wait_until = time.time() + 20
        while time.time() < wait_until:
            with lock:
                if len(marker_seen) >= len(marker_sent):
                    break
            time.sleep(0.1)

    with lock:
        latencies = [
            round(marker_seen[p] - marker_sent[p], 4)
            for p in marker_sent
            if p in marker_seen
        ]
        sent_n = len(marker_sent)
        seen_n = len(marker_seen)

    print(json.dumps({
        "produced": produced,
        "started_epoch": round(started_epoch, 6),
        "ended_epoch": round(ended_epoch, 6),
        "produce_sec": round(produce_sec, 3),
        "produce_rate": round(produced / produce_sec, 1) if produce_sec else None,
        "markers_sent": sent_n,
        "markers_seen": seen_n,
        "marker_latency_sec": latencies,
        "errors": errors[:5],
    }))


if __name__ == "__main__":
    main()
