#!/usr/bin/env python3
"""
Simple summarizer for REST/bench/results.csv

Prints count, mean, median, min, max of `elapsed_s` per `engine` and writes
a small CSV summary alongside the input file.

Usage:
  python3 summarize_results.py results.csv

"""
import argparse
import os
import sys

try:
    import pandas as pd
except Exception:
    print("pandas is required. Install with: pip3 install pandas", file=sys.stderr)
    raise


def parse_args():
    p = argparse.ArgumentParser(description="Summarize results.csv from bench runs")
    p.add_argument("csv", help="Path to results.csv")
    return p.parse_args()


def main():
    args = parse_args()
    df = pd.read_csv(args.csv)
    if "elapsed_s" not in df.columns:
        if "elapsed" in df.columns:
            df = df.rename(columns={"elapsed": "elapsed_s"})
        else:
            print("results CSV does not contain 'elapsed_s' or 'elapsed' column", file=sys.stderr)
            sys.exit(1)

    summary = df.groupby("engine").agg(
        runs=("elapsed_s", "count"),
        mean_s=("elapsed_s", "mean"),
        median_s=("elapsed_s", "median"),
        min_s=("elapsed_s", "min"),
        max_s=("elapsed_s", "max"),
    ).reset_index()

    print("\nNumeric summary (elapsed seconds)\n")
    print(summary.to_string(index=False, float_format="{:.2f}".format))

    out_csv = os.path.splitext(args.csv)[0] + "_summary.csv"
    summary.to_csv(out_csv, index=False)
    print(f"\nWrote summary CSV: {out_csv}")


if __name__ == "__main__":
    main()
