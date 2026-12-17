#!/usr/bin/env python3
"""Burst benchmark: produce N ticks to Kafka and measure time until all rows are in ClickHouse."""
import argparse
import json
import os
import subprocess
import threading
import time
import urllib.parse
import urllib.request

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))


def ch_count(ch_url):
    sql = "SELECT count() FROM stocks.ticks FORMAT JSON"
    url = f"{ch_url}/?database=stocks&query={urllib.parse.quote(sql)}"
    with urllib.request.urlopen(url, timeout=10) as r:
        return int(json.loads(r.read().decode())["data"][0]["count()"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=30000)
    ap.add_argument("--network", default="cryptopulse-rust_default")
    ap.add_argument("--timeout", type=float, default=120.0)
    ap.add_argument("--out", default="")
    ap.add_argument("--clickhouse", default="http://localhost:8123")
    ap.add_argument("--kafka-bootstrap", default="kafka:29092")
    ap.add_argument("--clickhouse-container-url", default="http://clickhouse:8123")
    ap.add_argument("--image", default="local_streaming_pipeline-anomaly-detector:latest")
    ap.add_argument("--loadgen", default=os.path.join(SCRIPT_DIR, "loadgen.py"))
    args = ap.parse_args()

    cmd = [
        "docker", "run", "--rm", "--network", args.network,
        "-e", f"KAFKA_BOOTSTRAP_SERVERS={args.kafka_bootstrap}",
        "-e", f"CLICKHOUSE_URL={args.clickhouse_container_url}",
        "-v", f"{os.path.abspath(args.loadgen)}:/app/loadgen.py:ro",
        args.image,
        "python", "/app/loadgen.py", "--count", str(args.count), "--rate", "0",
    ]
    baseline = ch_count(args.clickhouse)
    target = baseline + args.count
    holder = {}

    def run_producer():
        out = subprocess.check_output(cmd, text=True, timeout=args.timeout + 60)
        holder["loadgen"] = json.loads(out.strip().splitlines()[-1])

    th = threading.Thread(target=run_producer)
    t0 = time.time()
    th.start()
    reached_at = None
    last_count = baseline
    last_change = time.time()
    timeline = []
    while time.time() - t0 < args.timeout:
        try:
            c = ch_count(args.clickhouse)
        except Exception:  # noqa: BLE001
            time.sleep(0.2)
            continue
        if c != last_count:
            timeline.append((round(time.time() - t0, 2), c))
            last_count = c
            last_change = time.time()
        if reached_at is None and c >= target:
            reached_at = time.time()
        if reached_at is not None and time.time() - last_change >= 2.0:
            break
        if "loadgen" in holder and time.time() - last_change > 10.0 and c > baseline:
            # loadgen finished and rows stopped changing
            break
        time.sleep(0.15)
    th.join(timeout=10)
    end_count = last_count
    lg = holder.get("loadgen", {})
    total_visible = None
    drain_after_flush = None
    if reached_at is not None:
        total_visible = reached_at - lg.get("started_epoch", t0)
        drain_after_flush = max(0.0, reached_at - lg.get("ended_epoch", t0))
    result = {
        "baseline": baseline,
        "end_count": end_count,
        "processed": end_count - baseline,
        "target": args.count,
        "reached_target": reached_at is not None,
        "loadgen": lg,
        "time_to_all_visible_sec": round(total_visible, 3) if total_visible is not None else None,
        "sustained_rate_per_sec": round(args.count / total_visible, 1) if total_visible else None,
        "drain_after_flush_sec": round(drain_after_flush, 3) if drain_after_flush is not None else None,
        "timeline": timeline[:20],
    }
    print(json.dumps(result, indent=2))
    if args.out:
        with open(args.out, "w") as fh:
            json.dump(result, fh, indent=2)


if __name__ == "__main__":
    main()
