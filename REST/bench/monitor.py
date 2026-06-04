#!/usr/bin/env python3
"""
Lightweight resource monitor for benchmark runs.

Samples system CPU/memory and optional process (PID) CPU/memory periodically
and writes a CSV for later analysis. Designed to run alongside `run_experiment.sh`.

Usage examples:
  python3 monitor.py --output monitor.csv --interval 1
  python3 monitor.py --pids 12345 23456 --output monitor_with_pids.csv

Note: For cluster-wide executor metrics (YARN executors) this captures only the
local node (driver) and system metrics. Use YARN ResourceManager APIs or NodeManager
monitoring for per-container metrics on remote nodes.
"""
import argparse
import csv
import signal
import sys
import time
from datetime import datetime

try:
    import psutil
except Exception:
    print("psutil is required. Install with: pip3 install psutil", file=sys.stderr)
    raise


STOP = False


def handle_sigint(signum, frame):
    global STOP
    STOP = True


def parse_args():
    p = argparse.ArgumentParser(description="Monitor system and process resource usage")
    p.add_argument("--pids", nargs="*", type=int, default=[], help="Process IDs to monitor")
    p.add_argument("--interval", type=float, default=1.0, help="Sampling interval in seconds")
    p.add_argument("--output", required=True, help="CSV output file path")
    return p.parse_args()


def sample(pids):
    ts = datetime.utcnow().isoformat() + "Z"
    vm = psutil.virtual_memory()
    sys_cpu = psutil.cpu_percent(interval=None)
    row = {
        "timestamp": ts,
        "utc_ts": time.time(),
        "system_cpu_percent": sys_cpu,
        "system_mem_used_mb": round((vm.total - vm.available) / (1024 * 1024), 2),
        "system_mem_total_mb": round(vm.total / (1024 * 1024), 2),
    }

    for pid in pids:
        try:
            p = psutil.Process(pid)
            with p.oneshot():
                cpu = p.cpu_percent(interval=None)
                mem = p.memory_info().rss / (1024 * 1024)
            row[f"pid_{pid}_cpu_percent"] = round(cpu, 2)
            row[f"pid_{pid}_mem_mb"] = round(mem, 2)
        except psutil.NoSuchProcess:
            row[f"pid_{pid}_cpu_percent"] = "NA"
            row[f"pid_{pid}_mem_mb"] = "NA"
    return row


def main():
    args = parse_args()
    signal.signal(signal.SIGINT, handle_sigint)
    signal.signal(signal.SIGTERM, handle_sigint)

    pids = args.pids

    fieldnames = ["timestamp", "utc_ts", "system_cpu_percent", "system_mem_used_mb", "system_mem_total_mb"]
    for pid in pids:
        fieldnames += [f"pid_{pid}_cpu_percent", f"pid_{pid}_mem_mb"]

    with open(args.output, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()

        # First call to cpu_percent to init internal psutil counters
        psutil.cpu_percent(interval=None)
        for pid in pids:
            try:
                psutil.Process(pid).cpu_percent(interval=None)
            except Exception:
                pass

        while not STOP:
            row = sample(pids)
            writer.writerow(row)
            f.flush()
            time.sleep(args.interval)


if __name__ == "__main__":
    main()
