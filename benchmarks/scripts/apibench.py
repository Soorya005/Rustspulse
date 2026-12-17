#!/usr/bin/env python3
"""Tiny keep-alive HTTP load generator (stdlib only) for API comparisons."""
import argparse
import http.client
import json
import math
import threading
import time

DEFAULT_ENDPOINTS = [
    ("/", "/"),
    ("/api/latest", "/api/latest"),
    ("/api/history", "/api/history?symbols=BTC&minutes=60"),
    ("/api/recent", "/api/recent?symbols=BTC,ETH&limit=50"),
    ("/api/stats", "/api/stats?symbols=BTC,ETH,SOL,XRP,DOGE,LTC"),
    ("/api/aggregates", "/api/aggregates?symbols=BTC&limit=60"),
    ("/api/candles", "/api/candles?symbols=BTC&minutes=60"),
    ("/api/order-flow", "/api/order-flow?symbols=BTC,ETH,SOL,XRP,DOGE,LTC"),
    ("/api/technical-indicators", "/api/technical-indicators?symbol=BTC"),
    ("/api/telemetry", "/api/telemetry"),
    ("/api/alerts", "/api/alerts?limit=20"),
    ("/api/alerts/summary", "/api/alerts/summary"),
    ("/api/count", "/api/count"),
    ("/api/symbols", "/api/symbols"),
]


def pct(values, q):
    if not values:
        return None
    idx = min(len(values) - 1, max(0, int(math.ceil(q * len(values))) - 1))
    return values[idx]


def run_endpoint(host, port, path, n, concurrency, timeout):
    results = []
    errors = []
    barrier = threading.Barrier(concurrency + 1)
    lock = threading.Lock()

    def worker(k):
        conn = None
        local = []
        local_errors = []
        barrier.wait()
        for i in range(k, n, concurrency):
            if conn is None:
                conn = http.client.HTTPConnection(host, port, timeout=timeout)
            t0 = time.perf_counter()
            try:
                conn.request("GET", path, headers={"Connection": "keep-alive"})
                resp = conn.getresponse()
                body = resp.read()
                dt = time.perf_counter() - t0
                if resp.status >= 400:
                    local_errors.append(f"HTTP {resp.status}: {body[:80]!r}")
                else:
                    local.append(dt)
            except Exception as exc:  # noqa: BLE001
                local_errors.append(str(exc))
                try:
                    conn.close()
                except Exception:  # noqa: BLE001
                    pass
                conn = None
        if conn is not None:
            conn.close()
        with lock:
            results.extend(local)
            errors.extend(local_errors)

    threads = [threading.Thread(target=worker, args=(k,)) for k in range(concurrency)]
    for t in threads:
        t.start()
    barrier.wait()
    t0 = time.perf_counter()
    for t in threads:
        t.join()
    wall = time.perf_counter() - t0
    results.sort()
    return {
        "path": path,
        "n": len(results),
        "errors": len(errors),
        "wall_sec": round(wall, 3),
        "rps": round(len(results) / wall, 1) if wall > 0 else None,
        "mean_ms": round(1000 * sum(results) / len(results), 2) if results else None,
        "p50_ms": round(1000 * pct(results, 0.50), 2) if results else None,
        "p95_ms": round(1000 * pct(results, 0.95), 2) if results else None,
        "p99_ms": round(1000 * pct(results, 0.99), 2) if results else None,
        "max_ms": round(1000 * results[-1], 2) if results else None,
        "error_sample": errors[:3],
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8502")
    ap.add_argument("--requests", type=int, default=300)
    ap.add_argument("--concurrency", type=int, default=16)
    ap.add_argument("--timeout", type=float, default=30.0)
    ap.add_argument("--only", default="", help="comma-separated endpoint names")
    ap.add_argument("--out", default="")
    args = ap.parse_args()

    base = args.base.rstrip("/")
    hostport = base.split("://", 1)[1]
    host, port_s = hostport.split("/", 1)[0].split(":")
    port = int(port_s)
    only = {s.strip() for s in args.only.split(",") if s.strip()}

    endpoints = [
        (name, path) for name, path in DEFAULT_ENDPOINTS
        if not only or name in only or path in only
    ]
    results = []
    for name, path in endpoints:
        # warmup
        try:
            conn = http.client.HTTPConnection(host, port, timeout=args.timeout)
            for _ in range(3):
                conn.request("GET", path)
                conn.getresponse().read()
            conn.close()
        except Exception as exc:  # noqa: BLE001
            results.append({"path": path, "error": f"warmup: {exc}"})
            continue
        res = run_endpoint(host, port, path, args.requests, args.concurrency, args.timeout)
        res["name"] = name
        results.append(res)
        print(json.dumps(res, sort_keys=True), flush=True)

    if args.out:
        with open(args.out, "w") as fh:
            json.dump(results, fh, indent=2)


if __name__ == "__main__":
    main()
