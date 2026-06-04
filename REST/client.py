#!/usr/bin/env python3
"""
Interstellar Project — Analytics Client

Interactive terminal interface for the Hadoop/Spark REST analytics service.

  [1]  Custom Hadoop MapReduce job
  [2]  Custom PySpark job
  [3]  Golden Benchmark Suite  (automated A/B/C + dashboard PNG)

Usage:
  python3 client.py
  REST_SERVER_URL=http://10.1.1.5:8000 python3 client.py
"""
from __future__ import annotations

import datetime
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, Optional

try:
    import requests
except ImportError:
    print("requests is not installed.  Run: pip install requests", file=sys.stderr)
    sys.exit(1)


# ── Cluster / service configuration ──────────────────────────────────────────

SERVER_URL  = os.getenv("REST_SERVER_URL", "http://10.1.1.5:8000")
# Hadoop MapReduce cannot read Parquet — always send the original TSV.
# Spark reads Parquet for 10× faster columnar I/O (two-column projection).
HADOOP_DEFAULT_DS = (
    "/user/hadoop/amazon_reviews/"
    "amazon_reviews_us_Automotive_v1_00.tsv"
)
SPARK_DEFAULT_DS  = (
    "/user/hadoop/amazon_reviews/"
    "amazon_reviews_us_Automotive_v1_00.parquet"
)

# Fixed knobs — validated through Phase 1 + Phase 2 benchmarks.
_REDUCERS = 10

# Phase 2 YARN defaults: 2 DataNodes × 5120 MB, 2 vCores each.
_SPARK_D: Dict[str, Any] = {
    "num_executors"  : 5,
    "executor_memory": "1536m",
    "executor_cores" : 1,
    "driver_memory"  : "1g",
    "driver_cores"   : 1,
}

_POLL_S      = 10     # seconds between status polls
_TIMEOUT_S   = 1800   # per-job hard timeout


# ── Terminal UI ───────────────────────────────────────────────────────────────

_IW = 62   # inner box width  (border total = 2 indent + 1 ╔ + 62 ═ + 1 ╗ = 66)


def _box(*lines: str) -> None:
    """Print a double-border box.  Content max width = _IW - 4 = 58 chars."""
    print(f"  ╔{'═' * _IW}╗")
    for line in lines:
        print(f"  ║  {line:<{_IW - 4}}  ║")
    print(f"  ╚{'═' * _IW}╝")


def _rule(double: bool = False) -> None:
    c = "═" if double else "─"
    print(f"  {c * _IW}")


def _ts() -> str:
    return datetime.datetime.now().strftime("%H:%M:%S")


def _fmt(s: Optional[float]) -> str:
    if s is None:
        return "—"
    m, r = divmod(s, 60)
    return f"{int(m)}m {r:.1f}s" if m else f"{r:.1f}s"


def _ask(label: str, default: Any = None) -> str:
    hint = f"  (default: {default})" if default is not None else ""
    raw  = input(f"    {label}{hint}: ").strip()
    return raw if raw else (str(default) if default is not None else "")


def _ask_int(label: str, default: int, lo: int = 1, hi: int = 9999) -> int:
    while True:
        raw = _ask(label, default)
        try:
            v = int(raw)
            if lo <= v <= hi:
                return v
        except ValueError:
            pass
        print(f"    Please enter a whole number between {lo} and {hi}.")


# ── REST helpers ──────────────────────────────────────────────────────────────

def _health() -> bool:
    try:
        return requests.get(f"{SERVER_URL}/api/health", timeout=3).ok
    except Exception:
        return False


def _post(payload: Dict[str, Any]) -> Dict[str, Any]:
    r = requests.post(f"{SERVER_URL}/api/jobs", json=payload, timeout=30)
    r.raise_for_status()
    return r.json()


def _get_job(job_id: str) -> Dict[str, Any]:
    r = requests.get(f"{SERVER_URL}/api/jobs/{job_id}", timeout=15)
    r.raise_for_status()
    return r.json()


def _get_results(job_id: str) -> Dict[str, Any]:
    r = requests.get(f"{SERVER_URL}/api/jobs/{job_id}/results", timeout=60)
    r.raise_for_status()
    return r.json()


# ── Job polling & result display ──────────────────────────────────────────────

def _poll(job_id: str) -> Dict[str, Any]:
    print()
    _rule()
    print(f"  Tracking  {job_id}")
    print(f"  Polling every {_POLL_S}s   —   Ctrl+C to stop watching")
    _rule()

    last   : Dict[str, Any] = {}
    errs   = 0
    start  = time.monotonic()
    cutoff = start + _TIMEOUT_S

    try:
        while time.monotonic() < cutoff:
            time.sleep(_POLL_S)
            try:
                last = _get_job(job_id)
                errs = 0
            except requests.RequestException as exc:
                errs += 1
                print(f"  [{_ts()}]  poll warning ({errs}/5): {exc}")
                if errs >= 5:
                    print("  Too many consecutive failures — stopping poll.")
                    break
                continue

            elapsed = time.monotonic() - start
            status  = last.get("status", "?")
            server  = last.get("duration_seconds")
            print(
                f"  [{_ts()}]  {status:<14} "
                f" elapsed={elapsed:6.1f}s   server={_fmt(server)}"
            )

            if status in {"completed", "failed"}:
                break
        else:
            print(f"  Timeout: job exceeded {_TIMEOUT_S}s.")

    except KeyboardInterrupt:
        print("\n  Watching stopped.  Job is still running on the server.")

    return last


def _show_results(job_id: str, status: Dict[str, Any]) -> None:
    dur    = status.get("duration_seconds")
    result = status.get("status", "?")
    print()
    _rule(double=True)
    print(f"  Status: {result}   Duration: {_fmt(dur)}")
    _rule(double=True)

    if result != "completed":
        print(f"  Job did not complete (status={result}).")
        return

    try:
        data = _get_results(job_id)
    except requests.RequestException as exc:
        print(f"  Could not retrieve results: {exc}")
        return

    rows = data.get("results", [])
    if not rows:
        print("  Server returned no result rows.")
        preview = data.get("preview", "")
        if preview:
            print()
            print("  Raw output from HDFS (first 10 lines) — for diagnosis:")
            for ln in preview.splitlines()[:10]:
                print(f"    {ln!r}")
        return

    print()
    print(f"  {'Rating':<10}  {'Word':<26}  {'Count':>9}")
    print(f"  {'──────':<10}  {'──────────────────────────':<26}  {'──────':>9}")

    prev: Optional[int] = None
    for row in rows[:60]:
        r = row.get("star_rating", 0)
        if r != prev:
            if prev is not None:
                print()
            prev = r
        stars = ("★" * r) if r > 0 else "—"
        print(f"  {stars:<10}  {row['word']:<26}  {row['count']:>9,}")
    print()


# ── Option 1 — Hadoop MapReduce ───────────────────────────────────────────────

def _run_hadoop() -> None:
    print()
    _rule(double=True)
    print("  Custom Hadoop MapReduce Job")
    _rule(double=True)
    print()

    dataset = _ask("HDFS input path", HADOOP_DEFAULT_DS)
    top_n   = _ask_int("Top N words per rating", 10, 1, 100)

    payload: Dict[str, Any] = {
        "job_type"     : "hadoop",
        "dataset"      : dataset,
        "reducers"     : _REDUCERS,
        "top_n"        : top_n,
        "output_format": "csv",
        "single_file"  : False,
    }

    print()
    if not _health():
        print(f"  ERROR: Server at {SERVER_URL} is unreachable.")
        return

    print(f"  Submitting to {SERVER_URL} …")
    try:
        resp = _post(payload)
    except requests.RequestException as exc:
        print(f"  Submit failed: {exc}")
        return

    print(f"  Accepted  →  {resp['job_id']}")
    print(f"  Output    →  {resp['output_path']}")

    last = _poll(resp["job_id"])
    _show_results(resp["job_id"], last)


# ── Option 2 — PySpark ────────────────────────────────────────────────────────

def _run_spark() -> None:
    print()
    _rule(double=True)
    print("  Custom PySpark Job")
    _rule(double=True)
    print()

    dataset  = _ask("HDFS input path", SPARK_DEFAULT_DS)
    top_n    = _ask_int("Top N words per rating", 10, 1, 100)
    raw_rtgs = _ask("Star ratings to analyse  (e.g. 1,5  or  all)", "all")
    ratings  = (
        None
        if raw_rtgs.strip().lower() in {"", "all"}
        else raw_rtgs.strip()
    )

    print()
    _rule()
    print("  YARN Resource Allocation  ── Phase 2 cluster-tuned defaults ──")
    _rule()
    num_exec = _ask_int("  num_executors",   _SPARK_D["num_executors"],   1, 20)
    exec_mem = _ask    ("  executor_memory", _SPARK_D["executor_memory"])
    exec_cor = _ask_int("  executor_cores",  _SPARK_D["executor_cores"],  1, 8)
    drv_mem  = _ask    ("  driver_memory",   _SPARK_D["driver_memory"])
    drv_cor  = _ask_int("  driver_cores",    _SPARK_D["driver_cores"],    1, 8)

    payload: Dict[str, Any] = {
        "job_type"           : "spark",
        "dataset"            : dataset,
        "reducers"           : _REDUCERS,
        "top_n"              : top_n,
        "output_format"      : "csv",
        "single_file"        : False,
        "use_explicit_schema": True,
        "num_executors"      : num_exec,
        "executor_memory"    : exec_mem,
        "executor_cores"     : exec_cor,
        "driver_memory"      : drv_mem,
        "driver_cores"       : drv_cor,
    }
    if ratings:
        payload["filter_ratings"] = ratings

    print()
    if not _health():
        print(f"  ERROR: Server at {SERVER_URL} is unreachable.")
        return

    print(f"  Submitting to {SERVER_URL} …")
    try:
        resp = _post(payload)
    except requests.RequestException as exc:
        print(f"  Submit failed: {exc}")
        return

    print(f"  Accepted  →  {resp['job_id']}")
    print(f"  Output    →  {resp['output_path']}")

    last = _poll(resp["job_id"])
    _show_results(resp["job_id"], last)


# ── Option 3 — Golden Benchmark Suite ────────────────────────────────────────

_BENCH_POLL_S = 30   # poll interval for the long-running benchmark


def _run_golden_suite() -> None:
    print()
    _box(
        "",
        '  "Golden Benchmark Suite"  —  A / B / C',
        "",
        "  A   Hadoop MapReduce  (1★ + 5★ reviews)",
        "  B   PySpark           (1★ + 5★ reviews — vs. A)",
        "  C   PySpark           (all ★ reviews   — full dataset)",
        "",
        "  Runs on the server VM.  Est. time: 10 – 20 minutes.",
        "  Dashboard PNG downloads to this machine when done.",
        "",
    )
    print()
    print("  Press Enter to launch  (Ctrl+C to cancel) …")
    try:
        input("  → ")
    except KeyboardInterrupt:
        print("\n  Cancelled.")
        return

    print()
    print(f"  Checking server at {SERVER_URL} …")
    if not _health():
        print("  ERROR: Server unreachable. Start the FastAPI service and retry.")
        return
    print("  Server OK.")
    print()

    # ── Trigger the benchmark on the server ─────────────────────────────────
    payload: Dict[str, Any] = {
        "num_executors":   _SPARK_D["num_executors"],
        "executor_memory": _SPARK_D["executor_memory"],
        "executor_cores":  _SPARK_D["executor_cores"],
        "driver_memory":   _SPARK_D["driver_memory"],
        "driver_cores":    _SPARK_D["driver_cores"],
    }

    try:
        r = requests.post(f"{SERVER_URL}/api/benchmark/golden", json=payload, timeout=30)
        r.raise_for_status()
        data = r.json()
    except requests.RequestException as exc:
        print(f"  ERROR launching benchmark: {exc}")
        return

    bench_id = data["benchmark_id"]
    print(f"  Benchmark started  →  {bench_id}")
    print()
    _rule()
    print(f"  Polling every {_BENCH_POLL_S}s   —   Ctrl+C to stop watching")
    print("  (The benchmark keeps running on the server even if you stop watching)")
    _rule()
    print()

    # ── Poll until terminal status ───────────────────────────────────────────
    deadline = time.monotonic() + _TIMEOUT_S * 4   # 2-hour hard cap
    status   = "running"
    errs     = 0

    try:
        while time.monotonic() < deadline:
            time.sleep(_BENCH_POLL_S)
            try:
                r = requests.get(f"{SERVER_URL}/api/benchmark/{bench_id}", timeout=15)
                r.raise_for_status()
                state  = r.json()
                status = state["status"]
                has_summary = state.get("has_summary", False)
                errs = 0
            except requests.RequestException as exc:
                errs += 1
                print(f"  [{_ts()}]  poll warning ({errs}/5): {exc}")
                if errs >= 5:
                    print("  Too many failures — stopping poll.")
                    break
                continue

            print(
                f"  [{_ts()}]  {status:<18}"
                f"  summary={'✓' if has_summary else '…'}"
            )
            if status in {"completed", "failed", "plot_failed"}:
                break
        else:
            print("  Timeout: benchmark exceeded 2-hour cap.")

    except KeyboardInterrupt:
        print(f"\n  Watching stopped. Benchmark still running on server.")
        print(f"  Resume: open client → option 3 and wait, or check directly:")
        print(f"  Status   : GET {SERVER_URL}/api/benchmark/{bench_id}")
        print(f"  Dashboard: GET {SERVER_URL}/api/benchmark/{bench_id}/dashboard")
        return

    # ── Download dashboard if complete ───────────────────────────────────────
    print()
    _rule(double=True)

    if status == "completed":
        print("  All three scenarios complete.  Downloading dashboard …")
        print()
        try:
            r = requests.get(
                f"{SERVER_URL}/api/benchmark/{bench_id}/dashboard",
                timeout=120,
                stream=True,
            )
            r.raise_for_status()

            local_png = Path.cwd() / f"dashboard_{bench_id}.png"
            with open(local_png, "wb") as fh:
                for chunk in r.iter_content(chunk_size=8192):
                    fh.write(chunk)

            kb = local_png.stat().st_size // 1024
            print(f"  Dashboard  →  {local_png}  ({kb} KB)")
            print()

            # Open in default viewer
            try:
                if sys.platform == "win32":
                    os.startfile(str(local_png))
                elif sys.platform == "darwin":
                    subprocess.run(["open", str(local_png)], check=False)
                else:
                    subprocess.run(["xdg-open", str(local_png)], check=False)
                print("  Opening in default image viewer …")
            except Exception:
                pass

        except requests.RequestException as exc:
            print(f"  Could not download dashboard: {exc}")
            print(f"  Retrieve manually: GET {SERVER_URL}/api/benchmark/{bench_id}/dashboard")

    else:
        print(f"  Benchmark ended with status: {status}")
        print(f"  Check the server log for details.")
        print(f"  Status: GET {SERVER_URL}/api/benchmark/{bench_id}")

    _rule(double=True)


# ── Main menu ─────────────────────────────────────────────────────────────────

def main() -> None:
    while True:
        print()
        _box(
            "",
            "   INTERSTELLAR PROJECT — Hadoop ↔ Spark Analytics",
            "   Amazon Reviews NLP Benchmarking Suite",
            "",
            f"   Server : {SERVER_URL}",
            "",
        )
        print()
        print("  [1]  Run a custom Hadoop MapReduce Job")
        print("  [2]  Run a custom Spark Job")
        print('  [3]  Run the "Golden Benchmark Suite"  (automated A/B/C comparison)')
        print("  [4]  Exit")
        print()

        try:
            choice = input("  Select an option [1–4]: ").strip()
        except KeyboardInterrupt:
            print("\n\n  Goodbye!")
            sys.exit(0)

        if   choice == "1": _run_hadoop()
        elif choice == "2": _run_spark()
        elif choice == "3": _run_golden_suite()
        elif choice == "4":
            print("\n  Goodbye!")
            sys.exit(0)
        else:
            print("\n  Invalid choice. Please enter 1, 2, 3, or 4.")
            continue

        print()
        try:
            input("  Press Enter to return to the main menu …")
        except KeyboardInterrupt:
            print("\n\n  Goodbye!")
            sys.exit(0)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n  Interrupted. Goodbye!")
        sys.exit(0)
