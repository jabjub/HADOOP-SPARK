#!/usr/bin/env python3
"""
Unified benchmark dashboard generator.

Reads:
  benchmark_results/benchmark_summary.json  — timing metadata written by run_benchmarks.py
  benchmark_results/scenario_*_monitor.csv  — CPU/RAM time-series from monitor.py

Produces a single high-resolution PNG with three rows:

  Row 0 (full width)  : Grouped bar chart — wall-clock vs server-reported execution time
  Row 1 (three panels): System CPU % over time for Scenarios A, B, C
  Row 2 (three panels): System RAM used (MB) over time for Scenarios A, B, C

Every time-series panel is x-aligned to "seconds since job start" using the
wall_start_epoch saved in benchmark_summary.json, so all three scenarios are
directly comparable on the same time axis.

Usage:
  python3 plot_dashboard.py
  python3 plot_dashboard.py benchmark_results/benchmark_summary.json
  python3 plot_dashboard.py path/to/summary.json --out path/to/dashboard.png
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, Optional

import matplotlib.gridspec as gridspec
import matplotlib.patches as mpatches
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import pandas as pd

# ---------------------------------------------------------------------------
# Visual constants
# ---------------------------------------------------------------------------
# Colour per scenario: A=steel-blue, B=burnt-orange, C=forest-green
PALETTE: Dict[str, str] = {
    "A": "#1a6faf",
    "B": "#c75000",
    "C": "#276922",
}
_FALLBACK_COLOR = "#777777"

FIG_W = 17
FIG_H = 14
DPI = 160
SERIES_ALPHA = 0.85
FILL_ALPHA = 0.12
GRID_ALPHA = 0.38

# ---------------------------------------------------------------------------
# Data loading
# ---------------------------------------------------------------------------

def load_summary(path: Path) -> Dict[str, Any]:
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def load_monitor_df(csv_path: str, wall_start_epoch: float) -> Optional[pd.DataFrame]:
    """
    Load monitor CSV and add elapsed_s = utc_ts - wall_start_epoch.
    Returns None if the file is absent or unreadable.
    """
    p = Path(csv_path)
    if not p.exists():
        return None
    try:
        df = pd.read_csv(p)
    except Exception:
        return None
    if df.empty:
        return None

    df["utc_ts"] = pd.to_numeric(df["utc_ts"], errors="coerce")
    df = df.dropna(subset=["utc_ts"])
    if df.empty:
        return None

    df["elapsed_s"] = df["utc_ts"] - float(wall_start_epoch)
    # Keep rows from slightly before job start (baseline) through end
    return df.sort_values("elapsed_s").reset_index(drop=True)


# ---------------------------------------------------------------------------
# Individual plot helpers
# ---------------------------------------------------------------------------

def _annotate_box(ax: plt.Axes, text: str, color: str) -> None:
    ax.text(
        0.99, 0.97, text,
        transform=ax.transAxes, ha="right", va="top",
        fontsize=8, color=color,
        bbox=dict(boxstyle="round,pad=0.25", fc="white", ec=color, alpha=0.8),
    )


def plot_execution_time(ax: plt.Axes, summary: Dict[str, Any]) -> None:
    """Grouped bar chart: wall-clock and server-reported time per scenario."""
    scenarios = summary.get("scenarios", {})
    if not scenarios:
        ax.text(0.5, 0.5, "No scenario data", ha="center", va="center",
                transform=ax.transAxes)
        return

    keys = list(scenarios.keys())
    labels = [scenarios[k].get("label", k) for k in keys]
    wall_vals = [scenarios[k].get("wall_duration_s") or 0.0 for k in keys]
    srv_vals = [scenarios[k].get("server_duration_s") or 0.0 for k in keys]

    x = list(range(len(keys)))
    bw = 0.36
    colors = [PALETTE.get(k, _FALLBACK_COLOR) for k in keys]

    bars_wall = ax.bar(
        [xi - bw / 2 for xi in x], wall_vals, bw,
        color=colors, alpha=0.88, label="Wall-clock time (client-side)",
        zorder=3,
    )
    bars_srv = ax.bar(
        [xi + bw / 2 for xi in x], srv_vals, bw,
        color=colors, alpha=0.42, edgecolor="white", linewidth=0.8,
        label="Server-reported duration", zorder=3,
    )

    max_val = max(wall_vals + srv_vals, default=1)

    for bar in bars_wall:
        h = bar.get_height()
        if h:
            ax.text(
                bar.get_x() + bar.get_width() / 2, h + max_val * 0.012,
                f"{h:.1f}s", ha="center", va="bottom",
                fontsize=9, fontweight="bold",
            )
    for bar in bars_srv:
        h = bar.get_height()
        if h:
            ax.text(
                bar.get_x() + bar.get_width() / 2, h + max_val * 0.012,
                f"{h:.1f}s", ha="center", va="bottom",
                fontsize=9, color="#555555",
            )

    ax.set_xticks(x)
    ax.set_xticklabels(labels, fontsize=11)
    ax.set_ylabel("Duration (seconds)", fontsize=11)
    ax.set_title("Execution Time — All Scenarios", fontsize=13, fontweight="bold", pad=8)
    ax.legend(fontsize=9, loc="upper left")
    ax.grid(axis="y", linestyle="--", alpha=GRID_ALPHA, zorder=0)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.set_ylim(0, max_val * 1.18)

    # Speedup callout between A and B (same data subset, direct comparison)
    wA = scenarios.get("A", {}).get("wall_duration_s")
    wB = scenarios.get("B", {}).get("wall_duration_s")
    if wA and wB and wB > 0:
        speedup = wA / wB
        direction = "faster" if speedup >= 1 else "slower"
        ratio = speedup if speedup >= 1 else 1 / speedup
        callout = (
            f"A vs B (same 1★+5★ data):\n"
            f"Spark is {ratio:.1f}× {direction} than Hadoop"
        )
        ax.annotate(
            callout,
            xy=(0.99, 0.97), xycoords="axes fraction",
            ha="right", va="top", fontsize=9,
            bbox=dict(boxstyle="round,pad=0.35", fc="lightyellow", ec="#aaa", alpha=0.92),
        )

    # Scenario legend patches
    patches = [
        mpatches.Patch(color=PALETTE.get(k, _FALLBACK_COLOR), label=f"Scenario {k}: {scenarios[k].get('label', k)}")
        for k in keys
    ]
    ax.legend(
        handles=patches,
        title="Scenarios", fontsize=9, title_fontsize=9,
        loc="upper right",
        bbox_to_anchor=(0.78, 1.0),
    )
    # Redraw wall/server legend in a separate inset legend
    wall_patch = mpatches.Patch(color="#555", alpha=0.9, label="Wall-clock (solid bars)")
    srv_patch = mpatches.Patch(color="#555", alpha=0.35, label="Server-reported (faded bars)")
    ax.legend(handles=[wall_patch, srv_patch], fontsize=8, loc="upper left")


def plot_time_series(
    ax: plt.Axes,
    df: Optional[pd.DataFrame],
    col: str,
    ylabel: str,
    title: str,
    color: str,
    wall_duration: Optional[float],
) -> None:
    """
    Plot a single telemetry metric time series. x-axis is seconds since job start.
    A light shaded band marks the job execution window [0, wall_duration].
    """
    ax.set_title(title, fontsize=10, fontweight="bold", pad=5)
    ax.set_xlabel("Seconds since job start", fontsize=9)
    ax.set_ylabel(ylabel, fontsize=9)
    ax.grid(linestyle="--", alpha=GRID_ALPHA)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.tick_params(labelsize=8)

    if df is None or col not in df.columns:
        ax.text(0.5, 0.5, "No telemetry\ndata available",
                ha="center", va="center", transform=ax.transAxes,
                fontsize=9, color="gray", style="italic")
        return

    series = pd.to_numeric(df[col], errors="coerce").fillna(0)
    t = df["elapsed_s"]

    # Shade job execution window
    if wall_duration and wall_duration > 0:
        ax.axvspan(0, wall_duration, alpha=0.07, color=color, zorder=0,
                   label=f"Job window ({wall_duration:.0f}s)")

    # Plot line + fill
    ax.plot(t, series, color=color, linewidth=1.5, alpha=SERIES_ALPHA, zorder=2)
    ax.fill_between(t, series, alpha=FILL_ALPHA, color=color, zorder=1)

    # Mean reference line
    mean_v = series.mean()
    ax.axhline(mean_v, color=color, linestyle=":", linewidth=1.1, alpha=0.75, zorder=3)

    # Mark job-start and job-end verticals
    ax.axvline(0, color="#333", linewidth=0.8, linestyle="--", alpha=0.6, zorder=3)
    if wall_duration:
        ax.axvline(wall_duration, color="#333", linewidth=0.8,
                   linestyle="--", alpha=0.6, zorder=3)

    # Stats annotation box
    peak_v = series.max()
    _annotate_box(ax, f"mean={mean_v:.1f}  peak={peak_v:.1f}", color)


def _no_data_panel(ax: plt.Axes, title: str) -> None:
    ax.set_title(title, fontsize=10)
    ax.set_visible(True)
    ax.text(0.5, 0.5, "Scenario not run", ha="center", va="center",
            transform=ax.transAxes, fontsize=9, color="gray", style="italic")
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)


# ---------------------------------------------------------------------------
# Dashboard assembly
# ---------------------------------------------------------------------------

def make_dashboard(summary: Dict[str, Any], out_path: Path) -> None:
    scenarios = summary.get("scenarios", {})

    fig = plt.figure(figsize=(FIG_W, FIG_H))
    fig.suptitle(
        f"Benchmark Dashboard — {summary.get('benchmark_run_id', 'run')}\n"
        f"Dataset: {summary.get('dataset', '?')}  |  "
        f"top_n = {summary.get('top_n', '?')}  |  "
        f"reducers/partitions = {summary.get('reducers', '?')}  |  "
        f"monitor interval = {summary.get('monitor_interval_s', '?')}s",
        fontsize=11, y=0.995,
    )

    gs = gridspec.GridSpec(
        3, 3, figure=fig,
        hspace=0.60, wspace=0.38,
        top=0.95, bottom=0.06, left=0.07, right=0.97,
    )

    # ── Row 0: execution time bar chart (spans all 3 columns) ─────────────
    ax_bar = fig.add_subplot(gs[0, :])
    plot_execution_time(ax_bar, summary)

    # ── Rows 1-2: per-scenario time series ────────────────────────────────
    ORDERED_KEYS = ["A", "B", "C"]
    ax_cpu: list = [fig.add_subplot(gs[1, i]) for i in range(3)]
    ax_ram: list = [fig.add_subplot(gs[2, i]) for i in range(3)]

    for col_i, key in enumerate(ORDERED_KEYS):
        info = scenarios.get(key)
        color = PALETTE.get(key, _FALLBACK_COLOR)

        if info is None:
            _no_data_panel(ax_cpu[col_i], f"CPU — Scenario {key}")
            _no_data_panel(ax_ram[col_i], f"RAM — Scenario {key}")
            continue

        label = info.get("label", f"Scenario {key}")
        wall_dur = info.get("wall_duration_s")
        wall_start_epoch = info.get("wall_start_epoch") or 0.0
        monitor_csv = info.get("monitor_csv", "")

        df = load_monitor_df(monitor_csv, float(wall_start_epoch))

        plot_time_series(
            ax_cpu[col_i], df, "system_cpu_percent",
            "CPU (%)", f"CPU — {label}",
            color, wall_dur,
        )
        plot_time_series(
            ax_ram[col_i], df, "system_mem_used_mb",
            "RAM used (MB)", f"RAM — {label}",
            color, wall_dur,
        )

    # Row axis labels (rotated, outside the subplots)
    fig.text(
        0.013, 0.475, "CPU Utilization", va="center", rotation="vertical",
        fontsize=11, fontweight="bold", color="#333",
    )
    fig.text(
        0.013, 0.185, "RAM Utilization", va="center", rotation="vertical",
        fontsize=11, fontweight="bold", color="#333",
    )

    plt.savefig(out_path, dpi=DPI, bbox_inches="tight")
    print(f"Dashboard written → {out_path}  ({out_path.stat().st_size // 1024} KB)")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Generate a unified benchmark dashboard PNG from run_benchmarks.py output."
    )
    p.add_argument(
        "summary",
        type=Path,
        nargs="?",
        default=Path(__file__).parent / "benchmark_results" / "benchmark_summary.json",
        help="Path to benchmark_summary.json (default: benchmark_results/benchmark_summary.json)",
    )
    p.add_argument(
        "--out", type=Path, default=None,
        help="Output PNG path (default: <summary_dir>/dashboard.png)",
    )
    return p.parse_args()


def main() -> int:
    args = parse_args()
    summary_path = args.summary.resolve()

    if not summary_path.exists():
        print(f"ERROR: summary file not found: {summary_path}", file=sys.stderr)
        print("Run run_benchmarks.py first, then re-run this script.", file=sys.stderr)
        return 1

    out_path = args.out or (summary_path.parent / "dashboard.png")

    print(f"Loading: {summary_path}")
    try:
        summary = load_summary(summary_path)
    except json.JSONDecodeError as exc:
        print(f"ERROR: invalid JSON in {summary_path}: {exc}", file=sys.stderr)
        return 1

    scenarios = summary.get("scenarios", {})
    print(f"Scenarios found: {list(scenarios.keys())}")
    for k, info in scenarios.items():
        csv_p = Path(info.get("monitor_csv", ""))
        csv_exists = "✓" if csv_p.exists() else "✗ (missing)"
        print(f"  [{k}] {info.get('label', '?')}  "
              f"wall={info.get('wall_duration_s', 'N/A')}s  "
              f"monitor={csv_p.name} {csv_exists}")

    make_dashboard(summary, out_path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
