# Experimental Evaluation — Execution Time, Memory, CPU

Status: DRAFT

Authors: _your name here_

Date: _YYYY-MM-DD_

---

## 1. Goal

Compare the performance of two processing engines (Hadoop MapReduce vs Spark) on the Amazon US reviews dataset using three evaluation dimensions:

- Execution time (elapsed wall-clock seconds)
- Memory usage (MB)
- CPU utilization (%)

This document is a template. Replace placeholders and insert figures produced by the benchmarking tools in `REST/bench`.

## 2. Experimental setup

- Dataset (HDFS path): `/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.tsv`
- Spark script: `Spark/amazon_reviews_top_words.py`
- Hadoop jar: `HADOOP/target/*.jar` (artifact: distributed-nlp-analyzer)
- Bench runner: `REST/bench/run_experiment.sh`
- Plotting: `REST/bench/plot_results.py`
- Monitor (local node): `REST/bench/monitor.py`

Hardware/Cluster: _describe nodes, cores, memory, YARN config_

Command examples used (replace placeholders as needed):

```bash
# Spark run (example)
bash REST/bench/run_experiment.sh results.csv spark

# Hadoop run (example)
bash REST/bench/run_experiment.sh results.csv hadoop

# Start local monitor (system-only)
python3 REST/bench/monitor.py --output monitor_system.csv --interval 1 &

# Generate plot locally
python3 REST/bench/plot_results.py results.csv perf_chart.png
```

## 3. Data collection

- `results.csv` (produced by `run_experiment.sh`) — contains per-run metadata and elapsed time (seconds). Provide this file or its path when sharing results.
- `monitor_<run>.csv` (produced by `monitor.py`) — per-second system and optional PID samples (CPU%, memory MB).

When you provide outputs for the report, please upload (or place in the repo) the following files and indicate their paths:

- `results.csv` — path: _provide path_
- Monitor CSV(s) — path(s): _provide path(s)_, e.g. `REST/bench/monitor_system.csv` and `REST/bench/monitor_with_pid.csv`
- Optional: Spark event logs or YARN counters — path(s): _provide path(s)_

## 4. Analysis procedure

1. Use `REST/bench/compare_benchmarks.py` to run Hadoop and Spark with monitoring enabled and generate all comparison artifacts in one directory.
2. Use `REST/bench/summarize_results.py` or the generated `time_summary.csv` to print numeric summaries from `results.csv` (mean, median, min, max, count per engine).
3. Use the generated `resource_summary.csv` to report CPU and memory statistics.
4. Use `plot_results.py` to create a boxplot + stripplot of elapsed times (produces `perf_chart.png`).
5. Create time-series plots of CPU% and memory (MB) during the run; include them as figures if you need per-run traces beyond the summary.

## 5. Figures (placeholders)

Replace each placeholder with the actual figure file path or embed images here.

- Figure 1 — Execution time comparison (boxplot). Path/placeholder: `figs/figure1_exec_time.png`

  ![Figure 1 — Execution time comparison](figs/figure1_exec_time.png)

- Figure 2 — System CPU utilization over time (example run). Path/placeholder: `figs/figure2_cpu_time.png`

  ![Figure 2 — CPU utilization over time](figs/figure2_cpu_time.png)

- Figure 3 — System memory usage over time (example run). Path/placeholder: `figs/figure3_mem_time.png`

  ![Figure 3 — Memory usage over time](figs/figure3_mem_time.png)

## 6. Results (placeholders for numeric summaries)

- Execution time (elapsed_s):

  - Hadoop — count: _ , mean: _ s, median: _ s, min: _ s, max: _ s
  - Spark  — count: _ , mean: _ s, median: _ s, min: _ s, max: _ s

- CPU utilization (example run):

  - Hadoop — mean CPU%: _ , peak CPU%: _
  - Spark  — mean CPU%: _ , peak CPU%: _

- Memory (example run):

  - Hadoop — mean mem MB: _ , peak mem MB: _
  - Spark  — mean mem MB: _ , peak mem MB: _

## 7. Interpretation and discussion (fill in after analysis)

- Summarize whether the difference in execution time is statistically significant and practically meaningful.
- Attribute likely causes (startup overhead, shuffle, serialization, Python-JVM overhead, partitioning, combiner effectiveness).
- If Spark is slower, note whether tuning (executor count/cores/memory, partitions, Kryo) reduces the gap.

## 8. Recommendations and next steps

- For low-latency, small-to-medium batch jobs, consider keeping the Hadoop pipeline or optimize Spark startup/config.
- For large-scale or iterative workloads, tune Spark and re-run experiments at larger data scales to observe crossover points.

## 9. Appendix: how to provide outputs

Please attach or provide paths to:

- `results.csv` (bench runner output)
- One or more monitor CSVs from `monitor.py` for representative runs
- Any logs (Spark driver logs, YARN application logs) if available

If you attach the files here (or push them to the repo under `REST/bench/`), I will populate the placeholders, compute numeric summaries, and embed the figures into a final PDF or updated Markdown.
