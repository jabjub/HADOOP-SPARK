#!/usr/bin/env python3
"""
Automated benchmark orchestrator: Hadoop vs Spark NLP Content Analyzer.

Three scenarios run sequentially to avoid resource contention:

  A  Hadoop  — 1★ + 5★  (hardcoded in MapReduce SentimentTokenizerMapper)
  B  Spark   — 1★ + 5★  (via --ratings 1,5, direct apples-to-apples with A)
  C  Spark   — all ★    (no filter, demonstrates full-dataset scaling)

For each scenario this script:
  1. Starts monitor.py as a background subprocess (OS-level CPU/RAM sampling).
  2. Submits the job via POST /api/jobs.
  3. Polls GET /api/jobs/{job_id} until terminal status (completed|failed|timeout).
  4. Terminates monitor.py cleanly via SIGTERM.
  5. Saves all metadata to benchmark_results/benchmark_summary.json.

Usage:
  python3 run_benchmarks.py
  python3 run_benchmarks.py --server http://10.1.1.5:8000 --top-n 10 --reducers 10
  python3 run_benchmarks.py --scenarios B,C   # run a subset

Environment overrides:
  BENCH_SERVER_URL          REST server base URL
  BENCH_DATASET             HDFS dataset path (empty = server default)
  BENCH_TOP_N               Top-N words per rating
  BENCH_REDUCERS            Hadoop reducers / Spark shuffle partitions
  BENCH_POLL_INTERVAL       Seconds between status polls
  BENCH_JOB_TIMEOUT         Per-job timeout in seconds
  BENCH_MONITOR_INTERVAL    monitor.py sampling interval in seconds
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

try:
    import requests
except ImportError:
    print("requests is required: pip install requests", file=sys.stderr)
    sys.exit(1)

# ---------------------------------------------------------------------------
# Defaults (all overridable via environment variables or CLI flags)
# ---------------------------------------------------------------------------
_DEFAULT_SERVER = os.getenv("BENCH_SERVER_URL", "http://10.1.1.5:8000")
_DEFAULT_TOP_N = int(os.getenv("BENCH_TOP_N", "10"))
_DEFAULT_REDUCERS = int(os.getenv("BENCH_REDUCERS", "10"))
_DEFAULT_POLL = float(os.getenv("BENCH_POLL_INTERVAL", "10"))
_DEFAULT_TIMEOUT = float(os.getenv("BENCH_JOB_TIMEOUT", "7200"))
_DEFAULT_MON_INTERVAL = float(os.getenv("BENCH_MONITOR_INTERVAL", "2"))

# Spark YARN resource allocation defaults.
# Without these the server emits no --num-executors/--executor-memory flags,
# causing YARN to give Spark bare-minimum defaults (often 1 executor, 1 vCore,
# 1 GB) while Hadoop auto-requests one container per HDFS block (~11 mappers).
# Set via environment variables or --flags; None means "let YARN decide".
def _opt_int(env_key: str) -> Optional[int]:
    try:
        v = int(os.getenv(env_key, "").strip())
        return v if v > 0 else None
    except ValueError:
        return None

def _opt_str(env_key: str) -> Optional[str]:
    v = os.getenv(env_key, "").strip()
    return v if v else None

_DEFAULT_NUM_EXECUTORS   = _opt_int("BENCH_SPARK_NUM_EXECUTORS")
_DEFAULT_EXECUTOR_MEMORY = _opt_str("BENCH_SPARK_EXECUTOR_MEMORY")
_DEFAULT_EXECUTOR_CORES  = _opt_int("BENCH_SPARK_EXECUTOR_CORES")
_DEFAULT_DRIVER_MEMORY   = _opt_str("BENCH_SPARK_DRIVER_MEMORY")
_DEFAULT_DRIVER_CORES    = _opt_int("BENCH_SPARK_DRIVER_CORES")

# Dataset paths — Hadoop reads TSV; Spark reads Parquet (much faster columnar reads).
# These can be overridden via --hadoop-dataset / --dataset CLI flags.
_TSV_DATASET     = os.getenv("BENCH_HADOOP_DATASET",
    "/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.tsv")
_PARQUET_DATASET = os.getenv("BENCH_SPARK_DATASET",
    "/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.parquet")

SCRIPT_DIR = Path(__file__).parent.resolve()
MONITOR_SCRIPT = SCRIPT_DIR / "monitor.py"

# Terminal statuses from the REST server
_TERMINAL = {"completed", "failed"}


# ---------------------------------------------------------------------------
# Utilities
# ---------------------------------------------------------------------------

def _ts() -> str:
    """HH:MM:SS.mmm timestamp for log lines."""
    return datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]


def _utcnow_iso() -> str:
    return datetime.datetime.utcnow().isoformat() + "Z"


def _fmt_dur(seconds: Optional[float]) -> str:
    if seconds is None:
        return "N/A"
    m, s = divmod(seconds, 60)
    return f"{int(m)}m {s:.1f}s" if m else f"{s:.1f}s"


# ---------------------------------------------------------------------------
# Monitor process lifecycle
# ---------------------------------------------------------------------------

def start_monitor(output_csv: Path, interval: float) -> subprocess.Popen:
    """
    Launch monitor.py as a detached subprocess. Waits slightly longer than
    one sampling interval so psutil's cpu_percent baseline is initialised and
    at least one row is written before the job is submitted.
    """
    if not MONITOR_SCRIPT.exists():
        raise FileNotFoundError(f"monitor.py not found at {MONITOR_SCRIPT}")

    cmd = [
        sys.executable, str(MONITOR_SCRIPT),
        "--output", str(output_csv),
        "--interval", str(interval),
    ]
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    # Wait for first sample to be written (interval + small buffer)
    time.sleep(interval + 0.5)
    return proc


def stop_monitor(proc: subprocess.Popen, grace: float = 6.0) -> bytes:
    """Send SIGTERM, wait gracefully, then SIGKILL if needed."""
    if proc.poll() is not None:
        return proc.stderr.read() if proc.stderr else b""
    proc.terminate()
    try:
        proc.wait(timeout=grace)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
    return proc.stderr.read() if proc.stderr else b""


# ---------------------------------------------------------------------------
# REST helpers
# ---------------------------------------------------------------------------

def _post_job(session: requests.Session, server: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    resp = session.post(f"{server}/api/jobs", json=payload, timeout=30)
    resp.raise_for_status()
    return resp.json()


def _get_status(session: requests.Session, server: str, job_id: str) -> Dict[str, Any]:
    resp = session.get(f"{server}/api/jobs/{job_id}", timeout=15)
    resp.raise_for_status()
    return resp.json()


# ---------------------------------------------------------------------------
# Core: single scenario runner
# ---------------------------------------------------------------------------

def run_scenario(
    key: str,
    label: str,
    payload: Dict[str, Any],
    server: str,
    results_dir: Path,
    poll_interval: float,
    job_timeout: float,
    monitor_interval: float,
) -> Dict[str, Any]:
    """
    Execute one benchmark scenario end-to-end. Returns a metadata dict that
    is written verbatim into benchmark_summary.json["scenarios"][key].
    """
    short_tag = f"scenario_{key}_{payload['job_type']}"
    monitor_csv = results_dir / f"{short_tag}_monitor.csv"

    sep = "=" * 64
    print(f"\n{sep}")
    print(f"  SCENARIO {key}: {label}")
    print(f"  job_type   : {payload['job_type']}")
    print(f"  ratings    : {payload.get('filter_ratings', 'all (Spark default)' if payload['job_type'] == 'spark' else '1,5 (MapReduce hardcoded)')}")
    print(f"  top_n      : {payload.get('top_n')}   reducers: {payload.get('reducers')}")
    print(f"{sep}")

    # Result skeleton — filled in as we go
    result: Dict[str, Any] = {
        "scenario_key": key,
        "label": label,
        "job_id": None,
        "job_type": payload["job_type"],
        "filter_ratings": payload.get(
            "filter_ratings",
            "all" if payload["job_type"] == "spark" else "1,5 (MapReduce hardcoded)",
        ),
        "status": "error",
        "wall_start_utc": None,
        "wall_start_epoch": None,
        "wall_end_utc": None,
        "wall_end_epoch": None,
        "wall_duration_s": None,
        "server_duration_s": None,
        "server_started_at": None,
        "server_completed_at": None,
        "monitor_csv": str(monitor_csv),
        "error": None,
    }

    # ── 1. Start monitor ─────────────────────────────────────────────────
    print(f"[{_ts()}] Starting monitor → {monitor_csv.name}")
    try:
        mon_proc = start_monitor(monitor_csv, monitor_interval)
    except FileNotFoundError as exc:
        print(f"[{_ts()}] ERROR: {exc}", file=sys.stderr)
        result["error"] = str(exc)
        return result

    print(f"[{_ts()}] Monitor PID {mon_proc.pid} — sampling every {monitor_interval}s.")

    wall_start_epoch = time.time()
    wall_start_mono = time.monotonic()
    wall_start_utc = _utcnow_iso()
    result["wall_start_utc"] = wall_start_utc
    result["wall_start_epoch"] = wall_start_epoch

    try:
        with requests.Session() as session:
            # ── 2. Submit job ─────────────────────────────────────────────
            print(f"[{_ts()}] Submitting job to {server}/api/jobs …")
            try:
                job_info = _post_job(session, server, payload)
            except requests.HTTPError as exc:
                body = exc.response.text[:300] if exc.response is not None else ""
                raise RuntimeError(f"HTTP {exc.response.status_code}: {body}") from exc

            job_id: str = job_info["job_id"]
            result["job_id"] = job_id
            print(f"[{_ts()}] Job accepted → {job_id}")
            print(f"[{_ts()}] Server message: {job_info.get('message', '')}")

            # ── 3. Poll until terminal ────────────────────────────────────
            status = "submitted"
            last_data: Dict[str, Any] = {}
            consecutive_errors = 0
            deadline_mono = wall_start_mono + job_timeout

            while time.monotonic() < deadline_mono:
                time.sleep(poll_interval)
                try:
                    last_data = _get_status(session, server, job_id)
                    status = last_data.get("status", "unknown")
                    consecutive_errors = 0
                except requests.RequestException as exc:
                    consecutive_errors += 1
                    print(f"[{_ts()}] WARNING: poll failed ({exc}) [{consecutive_errors}/5]")
                    if consecutive_errors >= 5:
                        raise RuntimeError("5 consecutive poll failures — aborting.") from exc
                    continue

                elapsed_wall = time.monotonic() - wall_start_mono
                srv_dur = last_data.get("duration_seconds")
                print(
                    f"[{_ts()}]  status={status:<12}  "
                    f"wall={elapsed_wall:7.1f}s  "
                    f"server={_fmt_dur(srv_dur)}"
                )

                if status in _TERMINAL:
                    break
            else:
                print(f"[{_ts()}] TIMEOUT — job exceeded {job_timeout}s limit.")
                status = "timeout"

        # ── Record final timing ───────────────────────────────────────────
        wall_end_mono = time.monotonic()
        wall_end_epoch = time.time()
        wall_end_utc = _utcnow_iso()
        wall_duration_s = round(wall_end_mono - wall_start_mono, 3)

        result.update(
            status=status,
            wall_end_utc=wall_end_utc,
            wall_end_epoch=wall_end_epoch,
            wall_duration_s=wall_duration_s,
            server_duration_s=last_data.get("duration_seconds"),
            server_started_at=last_data.get("started_at"),
            server_completed_at=last_data.get("completed_at"),
        )
        print(
            f"[{_ts()}] SCENARIO {key} DONE  "
            f"status={status}  wall={_fmt_dur(wall_duration_s)}  "
            f"server={_fmt_dur(last_data.get('duration_seconds'))}"
        )

    except Exception as exc:
        result["error"] = str(exc)
        result["status"] = "error"
        print(f"[{_ts()}] ERROR in scenario {key}: {exc}", file=sys.stderr)

    finally:
        # ── 4. Stop monitor (always, even on error) ───────────────────────
        print(f"[{_ts()}] Stopping monitor PID {mon_proc.pid} …")
        stderr_bytes = stop_monitor(mon_proc)
        if stderr_bytes:
            first_line = stderr_bytes.decode(errors="replace").strip().splitlines()[0][:120]
            if first_line:
                print(f"[{_ts()}] Monitor stderr: {first_line}")
        print(f"[{_ts()}] Monitor stopped. Output: {monitor_csv.name}")

    return result


# ---------------------------------------------------------------------------
# Scenario definitions
# ---------------------------------------------------------------------------

def build_scenarios(
    top_n: int,
    reducers: int,
    dataset: str,
    hadoop_dataset: str = "",
    num_executors: Optional[int] = None,
    executor_memory: Optional[str] = None,
    executor_cores: Optional[int] = None,
    driver_memory: Optional[str] = None,
    driver_cores: Optional[int] = None,
) -> Dict[str, Dict[str, Any]]:
    """
    Return the three scenario configs.

    Hadoop (Scenario A) always uses the TSV dataset — MapReduce cannot read Parquet.
    Spark (Scenarios B and C) uses the Parquet dataset when available for 10× faster
    columnar reads; falls back to TSV if no Parquet path is supplied.

    Resource params (num_executors, executor_memory, etc.) are applied only to
    Spark scenarios B and C.
    """
    base: Dict[str, Any] = {
        "reducers": reducers,
        "top_n": top_n,
        "output_format": "csv",
        "single_file": True,
    }

    # Hadoop always reads the original TSV; Spark reads Parquet (or TSV as fallback).
    spark_ds  = dataset      or _PARQUET_DATASET
    hadoop_ds = hadoop_dataset or _TSV_DATASET

    # Build the YARN resource override dict for Spark scenarios
    spark_resources: Dict[str, Any] = {
        "use_explicit_schema": True,   # avoid double schema-inference scan
        "dataset": spark_ds,
    }
    if num_executors is not None:
        spark_resources["num_executors"] = num_executors
    if executor_memory:
        spark_resources["executor_memory"] = executor_memory
    if executor_cores is not None:
        spark_resources["executor_cores"] = executor_cores
    if driver_memory:
        spark_resources["driver_memory"] = driver_memory
    if driver_cores is not None:
        spark_resources["driver_cores"] = driver_cores

    return {
        "A": {
            "label": "Hadoop (1★ + 5★)",
            "payload": {**base, "job_type": "hadoop", "dataset": hadoop_ds},
        },
        "B": {
            "label": "Spark  (1★ + 5★)",
            "payload": {**base, "job_type": "spark", "filter_ratings": "1,5", **spark_resources},
        },
        "C": {
            "label": "Spark  (all  ★)",
            "payload": {**base, "job_type": "spark", **spark_resources},
        },
    }


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Run Hadoop vs Spark benchmark scenarios via the FastAPI REST server.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    p.add_argument("--server", default=_DEFAULT_SERVER,
                   help="FastAPI server base URL (default: %(default)s)")
    p.add_argument("--dataset", default=os.getenv("BENCH_SPARK_DATASET", _PARQUET_DATASET),
                   help="HDFS Parquet dataset path for Spark scenarios B and C (default: %(default)s)")
    p.add_argument("--hadoop-dataset", default=os.getenv("BENCH_HADOOP_DATASET", _TSV_DATASET),
                   help="HDFS TSV dataset path for Hadoop scenario A (default: %(default)s)")
    p.add_argument("--top-n", type=int, default=_DEFAULT_TOP_N,
                   help="Top-N words per star rating (default: %(default)s)")
    p.add_argument("--reducers", type=int, default=_DEFAULT_REDUCERS,
                   help="Hadoop reducers / Spark shuffle partitions (default: %(default)s)")
    p.add_argument("--poll-interval", type=float, default=_DEFAULT_POLL,
                   help="Seconds between status polls (default: %(default)s)")
    p.add_argument("--job-timeout", type=float, default=_DEFAULT_TIMEOUT,
                   help="Per-job timeout in seconds (default: %(default)s)")
    p.add_argument("--monitor-interval", type=float, default=_DEFAULT_MON_INTERVAL,
                   help="monitor.py sampling interval in seconds (default: %(default)s)")
    p.add_argument("--output-dir", type=Path,
                   default=SCRIPT_DIR / "benchmark_results",
                   help="Directory for all output files (default: %(default)s)")
    p.add_argument("--scenarios", default="A,B,C",
                   help="Comma-separated scenarios to run (default: %(default)s)")

    g = p.add_argument_group(
        "Spark YARN resource allocation",
        "Applied to Scenarios B and C only. Without these flags the server emits "
        "no --num-executors / --executor-memory flags and YARN starves Spark with "
        "its bare-minimum defaults. Recommended: match or slightly exceed the vCore "
        "count Hadoop uses (one mapper per HDFS block, typically 11 for this dataset).",
    )
    g.add_argument("--num-executors", type=int, default=_DEFAULT_NUM_EXECUTORS,
                   metavar="N",
                   help="YARN executor count, e.g. 6 (env: BENCH_SPARK_NUM_EXECUTORS)")
    g.add_argument("--executor-memory", default=_DEFAULT_EXECUTOR_MEMORY,
                   metavar="MEM",
                   help="Executor JVM heap, e.g. '2g' (env: BENCH_SPARK_EXECUTOR_MEMORY)")
    g.add_argument("--executor-cores", type=int, default=_DEFAULT_EXECUTOR_CORES,
                   metavar="N",
                   help="vCores per executor, e.g. 2 (env: BENCH_SPARK_EXECUTOR_CORES)")
    g.add_argument("--driver-memory", default=_DEFAULT_DRIVER_MEMORY,
                   metavar="MEM",
                   help="Driver JVM heap, e.g. '1g' (env: BENCH_SPARK_DRIVER_MEMORY)")
    g.add_argument("--driver-cores", type=int, default=_DEFAULT_DRIVER_CORES,
                   metavar="N",
                   help="Driver vCore limit (client mode), e.g. 2 (env: BENCH_SPARK_DRIVER_CORES)")
    return p.parse_args()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> int:
    args = parse_args()
    server = args.server.rstrip("/")
    results_dir: Path = args.output_dir
    scenarios_to_run: List[str] = [s.strip().upper() for s in args.scenarios.split(",")]

    banner = "#" * 64
    print(f"\n{banner}")
    print(f"  HADOOP vs SPARK — Automated Benchmark Suite")
    print(f"  Server      : {server}")
    print(f"  Results dir : {results_dir}")
    print(f"  Scenarios   : {', '.join(scenarios_to_run)}")
    print(f"  top_n={args.top_n}  reducers={args.reducers}  "
          f"poll={args.poll_interval}s  timeout={args.job_timeout}s")
    spark_res_parts = [
        f"executors={args.num_executors}" if args.num_executors else "",
        f"exec_mem={args.executor_memory}" if args.executor_memory else "",
        f"exec_cores={args.executor_cores}" if args.executor_cores else "",
        f"driver_mem={args.driver_memory}" if args.driver_memory else "",
        f"driver_cores={args.driver_cores}" if args.driver_cores else "",
    ]
    spark_res_str = "  ".join(p for p in spark_res_parts if p) or \
        "WARNING: no resource flags set — YARN will use bare-minimum defaults"
    print(f"  Spark YARN  : {spark_res_str}")
    print(f"{banner}\n")

    # Verify server reachability before starting anything
    print(f"[{_ts()}] Checking server health at {server}/api/health …")
    try:
        health_resp = requests.get(f"{server}/api/health", timeout=8)
        health_resp.raise_for_status()
        print(f"[{_ts()}] Server OK: {health_resp.json()}")
    except Exception as exc:
        print(f"\nERROR: Cannot reach REST server at {server}:\n  {exc}\n"
              f"Make sure the server is running before launching benchmarks.",
              file=sys.stderr)
        return 1

    results_dir.mkdir(parents=True, exist_ok=True)
    all_scenarios = build_scenarios(
        top_n=args.top_n,
        reducers=args.reducers,
        dataset=args.dataset,
        hadoop_dataset=args.hadoop_dataset,
        num_executors=args.num_executors,
        executor_memory=args.executor_memory,
        executor_cores=args.executor_cores,
        driver_memory=args.driver_memory,
        driver_cores=args.driver_cores,
    )

    run_id = datetime.datetime.utcnow().strftime("bench_%Y%m%d_%H%M%S")
    summary: Dict[str, Any] = {
        "benchmark_run_id": run_id,
        "server_url": server,
        "dataset": args.dataset or "(server default)",
        "top_n": args.top_n,
        "reducers": args.reducers,
        "poll_interval_s": args.poll_interval,
        "monitor_interval_s": args.monitor_interval,
        "run_started_utc": _utcnow_iso(),
        "scenarios": {},
    }
    summary_path = results_dir / "benchmark_summary.json"

    def _save_checkpoint() -> None:
        with open(summary_path, "w") as fh:
            json.dump(summary, fh, indent=2, default=str)

    for key in scenarios_to_run:
        if key not in all_scenarios:
            print(f"WARNING: unknown scenario '{key}', skipping.", file=sys.stderr)
            continue

        scenario_cfg = all_scenarios[key]
        result = run_scenario(
            key=key,
            label=scenario_cfg["label"],
            payload=scenario_cfg["payload"],
            server=server,
            results_dir=results_dir,
            poll_interval=args.poll_interval,
            job_timeout=args.job_timeout,
            monitor_interval=args.monitor_interval,
        )
        summary["scenarios"][key] = result
        _save_checkpoint()
        print(f"[{_ts()}] Checkpoint saved → {summary_path.name}\n")

    summary["run_completed_utc"] = _utcnow_iso()
    _save_checkpoint()

    # ── Final summary table ───────────────────────────────────────────────
    print(f"\n{'─' * 72}")
    print(f"  {'Scn':<6}  {'Label':<26}  {'Status':<12}  {'Wall time':>11}  {'Server time':>11}")
    print(f"{'─' * 72}")
    for k, r in summary["scenarios"].items():
        print(
            f"  {k:<6}  {r['label']:<26}  {r['status']:<12}  "
            f"{_fmt_dur(r.get('wall_duration_s')):>11}  "
            f"{_fmt_dur(r.get('server_duration_s')):>11}"
        )
    print(f"{'─' * 72}")
    print(f"\n  Summary JSON : {summary_path}")
    print(f"  Monitor CSVs : {results_dir}")
    print(f"\n  Next step: python3 plot_dashboard.py {summary_path}")
    print(f"\n{banner}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
