#!/usr/bin/env python3
"""Sample docker stats for a container while a benchmark runs."""
import json
import re
import signal
import subprocess
import sys
import time

STOP = False

def _stop(*_):
    global STOP
    STOP = True

signal.signal(signal.SIGTERM, _stop)
signal.signal(signal.SIGINT, _stop)


def main():
    name = sys.argv[1]
    seconds = float(sys.argv[2])
    out = sys.argv[3] if len(sys.argv) > 3 else ""
    samples = []
    deadline = time.time() + seconds
    while time.time() < deadline and not STOP:
        try:
            raw = subprocess.check_output(
                ["docker", "stats", "--no-stream", "--format", "{{json .}}", name],
                text=True, timeout=10,
            ).strip().splitlines()
            if raw:
                samples.append(json.loads(raw[-1]))
        except Exception:  # noqa: BLE001
            pass
    cpus = []
    mems = []
    for s in samples:
        try:
            cpus.append(float(s.get("CPUPerc", "0%").rstrip("%")))
        except ValueError:
            pass
        try:
            usage = s.get("MemUsage", "0B / 0B").split("/")[0].strip()
            m = re.match(r"([0-9.]+)\s*([KMGTP]?i?B)", usage)
            if m:
                num = float(m.group(1))
                unit = m.group(2)
                factor = {
                    "B": 1 / (1024 * 1024),
                    "KiB": 1 / 1024,
                    "MiB": 1.0,
                    "GiB": 1024.0,
                    "KB": 1 / 1048.576,
                    "MB": 0.953674,
                    "GB": 953.674,
                }.get(unit, 1.0)
                mems.append(num * factor)
        except Exception:  # noqa: BLE001
            pass
    summary = {
        "container": name,
        "samples": len(samples),
        "cpu_avg_pct": round(sum(cpus) / len(cpus), 1) if cpus else None,
        "cpu_max_pct": round(max(cpus), 1) if cpus else None,
        "mem_avg_mib": round(sum(mems) / len(mems), 1) if mems else None,
        "mem_max_mib": round(max(mems), 1) if mems else None,
    }
    print(json.dumps(summary))
    if out:
        with open(out, "w") as fh:
            json.dump({"summary": summary, "samples": samples}, fh, indent=2)


if __name__ == "__main__":
    main()
