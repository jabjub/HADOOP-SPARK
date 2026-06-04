#!/usr/bin/env python3
"""Plot benchmark results from `REST/bench/run_experiment.sh`.

Usage:
  python3 plot_results.py results.csv perf_chart.png

The script keeps only successful runs, summarizes the data, and draws a boxplot
with individual run points so repeated experiments are easy to compare.
"""
from __future__ import annotations

import csv
import sys
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns


def _load_results(path: Path) -> pd.DataFrame:
    try:
        return pd.read_csv(path)
    except Exception:
        pass

    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        rows = list(reader)

    if not rows:
        return pd.DataFrame()

    headers = rows[0]
    normalized_rows = []
    expected = len(headers)

    for row in rows[1:]:
        if not row:
            continue

        if len(row) > expected:
            fixed = row[: expected - 1]
            fixed.append(",".join(row[expected - 1 :]))
            row = fixed
        elif len(row) < expected:
            row = row + [""] * (expected - len(row))

        normalized_rows.append(dict(zip(headers, row)))

    return pd.DataFrame(normalized_rows)


def main() -> int:
    if len(sys.argv) < 3:
        print("Usage: plot_results.py <results.csv> <out.png>")
        return 2

    infile = Path(sys.argv[1])
    outfile = Path(sys.argv[2])

    if not infile.exists():
        print(f"ERROR: input file not found: {infile}")
        return 1

    try:
        df = _load_results(infile)
    except pd.errors.ParserError:
        print("ERROR: could not parse results file. Re-run benchmarks with the updated run_experiment.sh.")
        return 1
    if df.empty:
        print("ERROR: results file is empty")
        return 1

    if "status" in df.columns:
        df = df[df["status"].astype(str).str.lower().eq("success")]

    if df.empty:
        print("ERROR: no successful benchmark runs found in results file")
        return 1

    elapsed_series = df["elapsed_s"] if "elapsed_s" in df.columns else df.get("elapsed")
    df["elapsed_s"] = pd.to_numeric(elapsed_series, errors="coerce")
    df = df.dropna(subset=["elapsed_s"])

    if df.empty:
        print("ERROR: no numeric elapsed times found")
        return 1

    if "config" not in df.columns:
        df["config"] = df["engine"].astype(str)

    summary = (
        df.groupby(["engine", "config"], as_index=False)
        .agg(
            count=("elapsed_s", "count"),
            mean=("elapsed_s", "mean"),
            median=("elapsed_s", "median"),
            min=("elapsed_s", "min"),
            max=("elapsed_s", "max"),
        )
    )

    print("Benchmark summary:")
    print(summary.to_string(index=False))

    sns.set_theme(style="whitegrid")
    plt.figure(figsize=(10, 6))
    ax = sns.boxplot(data=df, x="engine", y="elapsed_s", color="#b9d6f2")
    sns.stripplot(data=df, x="engine", y="elapsed_s", color="#1f4e79", size=6, jitter=0.12, ax=ax)
    ax.set_xlabel("Engine")
    ax.set_ylabel("Elapsed time (s)")
    ax.set_title("Hadoop vs Spark benchmark runs")
    plt.tight_layout()
    plt.savefig(outfile, dpi=160)
    print(f"Wrote {outfile}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
