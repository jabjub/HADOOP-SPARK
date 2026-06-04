#!/usr/bin/env python3
"""Run Hadoop and Spark benchmark jobs with resource monitoring and summarize the results.

This script orchestrates the existing bench tooling so you can compare:
- execution time (from `run_experiment.sh`)
- CPU utilization (from `monitor.py`)
- memory usage (from `monitor.py`)

Example:
  python3 compare_benchmarks.py --runs 3 --output-dir out

Outputs:
- out/results.csv
- out/monitor_<engine>_<run>.csv
- out/perf_chart.png
- out/resource_summary.csv
- out/comparison_summary.md
"""

from __future__ import annotations

import argparse
import csv
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pandas as pd


SCRIPT_DIR = Path(__file__).resolve().parent
RUNNER = SCRIPT_DIR / "run_experiment.sh"
MONITOR = SCRIPT_DIR / "monitor.py"
PLOTTER = SCRIPT_DIR / "plot_results.py"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Compare Hadoop vs Spark performance")
    parser.add_argument("--runs", type=int, default=1, help="Number of runs per engine")
    parser.add_argument("--output-dir", default=str(SCRIPT_DIR / "comparison_out"), help="Directory for generated artifacts")
    parser.add_argument("--monitor-interval", type=float, default=1.0, help="Sampling interval for monitor.py")
    parser.add_argument("--engines", nargs="*", default=["spark", "hadoop"], help="Engines to run")
    return parser.parse_args()


def run_command(command: list[str], *, cwd: Path | None = None, env: dict[str, str] | None = None) -> int:
    process = subprocess.run(command, cwd=str(cwd) if cwd else None, env=env, check=False)
    return process.returncode


def start_monitor(output_path: Path, interval: float) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, str(MONITOR), "--output", str(output_path), "--interval", str(interval)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def stop_process(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.send_signal(signal.SIGINT)
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()


def summarize_results(results_csv: Path) -> pd.DataFrame:
    df = pd.read_csv(results_csv)
    if "elapsed_s" not in df.columns and "elapsed" in df.columns:
        df = df.rename(columns={"elapsed": "elapsed_s"})
    df["elapsed_s"] = pd.to_numeric(df["elapsed_s"], errors="coerce")
    df = df.dropna(subset=["elapsed_s"])
    return df.groupby("engine", as_index=False).agg(
        runs=("elapsed_s", "count"),
        mean_elapsed_s=("elapsed_s", "mean"),
        median_elapsed_s=("elapsed_s", "median"),
        min_elapsed_s=("elapsed_s", "min"),
        max_elapsed_s=("elapsed_s", "max"),
    )


def summarize_monitor_csvs(csv_paths: list[Path]) -> pd.DataFrame:
    rows: list[dict[str, object]] = []
    for csv_path in csv_paths:
        df = pd.read_csv(csv_path)
        df["system_cpu_percent"] = pd.to_numeric(df.get("system_cpu_percent"), errors="coerce")
        df["system_mem_used_mb"] = pd.to_numeric(df.get("system_mem_used_mb"), errors="coerce")
        df = df.dropna(subset=["system_cpu_percent", "system_mem_used_mb"])
        if df.empty:
            continue

        stem = csv_path.stem
        engine = stem.split("_")[1] if "_" in stem else stem
        rows.append(
            {
                "engine": engine,
                "samples": int(df.shape[0]),
                "mean_cpu_percent": round(float(df["system_cpu_percent"].mean()), 2),
                "peak_cpu_percent": round(float(df["system_cpu_percent"].max()), 2),
                "mean_memory_mb": round(float(df["system_mem_used_mb"].mean()), 2),
                "peak_memory_mb": round(float(df["system_mem_used_mb"].max()), 2),
            }
        )

    if not rows:
        return pd.DataFrame(columns=["engine", "samples", "mean_cpu_percent", "peak_cpu_percent", "mean_memory_mb", "peak_memory_mb"])

    return pd.DataFrame(rows).groupby("engine", as_index=False).agg(
        samples=("samples", "sum"),
        mean_cpu_percent=("mean_cpu_percent", "mean"),
        peak_cpu_percent=("peak_cpu_percent", "max"),
        mean_memory_mb=("mean_memory_mb", "mean"),
        peak_memory_mb=("peak_memory_mb", "max"),
    )


def write_markdown_report(output_dir: Path, time_summary: pd.DataFrame, resource_summary: pd.DataFrame) -> Path:
    report_path = output_dir / "comparison_summary.md"
    lines = [
        "# Hadoop vs Spark Experimental Evaluation",
        "",
        "## Execution time",
        "",
        time_summary.to_string(index=False, float_format="{:.2f}".format),
        "",
        "## CPU and memory",
        "",
        resource_summary.to_string(index=False, float_format="{:.2f}".format) if not resource_summary.empty else "No resource samples found.",
        "",
        "## Notes",
        "",
        "- Execution time comes from `run_experiment.sh`.",
        "- CPU and memory come from `monitor.py` system sampling.",
        "- Use the generated `perf_chart.png` for the time boxplot.",
    ]
    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return report_path


def main() -> int:
    args = parse_args()
    output_dir = Path(args.output_dir).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    results_csv = output_dir / "results.csv"
    monitor_csvs: list[Path] = []

    for engine in args.engines:
        for run_index in range(1, args.runs + 1):
            monitor_csv = output_dir / f"monitor_{engine}_{run_index}.csv"
            monitor_csvs.append(monitor_csv)
            monitor_proc = start_monitor(monitor_csv, args.monitor_interval)
            try:
                exit_code = run_command(["bash", str(RUNNER), str(results_csv), engine], cwd=SCRIPT_DIR)
                if exit_code != 0:
                    print(f"Benchmark run failed for {engine} run {run_index}", file=sys.stderr)
                    return exit_code
            finally:
                stop_process(monitor_proc)

    perf_chart = output_dir / "perf_chart.png"
    plot_exit = run_command([sys.executable, str(PLOTTER), str(results_csv), str(perf_chart)], cwd=SCRIPT_DIR)
    if plot_exit != 0:
        return plot_exit

    time_summary = summarize_results(results_csv)
    resource_summary = summarize_monitor_csvs(monitor_csvs)
    resource_summary_path = output_dir / "resource_summary.csv"
    resource_summary.to_csv(resource_summary_path, index=False)

    time_summary_path = output_dir / "time_summary.csv"
    time_summary.to_csv(time_summary_path, index=False)

    report_path = write_markdown_report(output_dir, time_summary, resource_summary)

    print("\nExecution time summary:\n")
    print(time_summary.to_string(index=False, float_format="{:.2f}".format))
    print("\nCPU / memory summary:\n")
    if resource_summary.empty:
        print("No monitor samples found.")
    else:
        print(resource_summary.to_string(index=False, float_format="{:.2f}".format))
    print(f"\nWrote report: {report_path}")
    print(f"Wrote chart: {perf_chart}")
    print(f"Wrote results: {results_csv}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
