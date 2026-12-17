#!/usr/bin/env python3
"""Wait until ClickHouse stocks.ticks reaches start+expected rows (or stabilizes)."""
import argparse
import json
import time
import urllib.parse
import urllib.request


def count(ch_url):
    sql = "SELECT count() FROM stocks.ticks FORMAT JSON"
    url = f"{ch_url}/?database=stocks&query={urllib.parse.quote(sql)}"
    with urllib.request.urlopen(url, timeout=10) as r:
        return int(json.loads(r.read().decode())["data"][0]["count()"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("expected_delta", type=int)
    ap.add_argument("timeout", nargs="?", type=float, default=120.0)
    ap.add_argument("--clickhouse", default="http://localhost:8123")
    args = ap.parse_args()
    expected_delta = args.expected_delta
    timeout = args.timeout
    start = time.time()
    start_count = count(args.clickhouse)
    target = start_count + expected_delta
    last = start_count
    last_change = start
    reached_at = None
    while True:
        now = time.time()
        c = count(args.clickhouse)
        if c != last:
            last = c
            last_change = now
        if c >= target and reached_at is None:
            reached_at = now
        # Stop once reached and count stable for 3s, or if it has not moved for 15s
        if reached_at is not None and now - last_change >= 3.0:
            break
        if now - start > timeout:
            break
        time.sleep(0.2)
    end = time.time()
    end_count = count(args.clickhouse)
    processed = end_count - start_count
    elapsed = (reached_at - start) if reached_at else (end - start)
    print(json.dumps({
        "start_count": start_count,
        "end_count": end_count,
        "processed": processed,
        "target_delta": expected_delta,
        "reached_target": end_count >= target,
        "drain_seconds": round(elapsed, 3),
        "effective_rate": round(processed / elapsed, 1) if elapsed > 0 else None,
    }, indent=2))


if __name__ == "__main__":
    main()
