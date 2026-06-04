# Benchmarking Tools

This folder contains a small, self-contained benchmarking kit for the Interstellar Project.

## Files

- `run_experiment.sh` - runs a Hadoop or Spark job, records the outcome to CSV, and captures timing information.
- `plot_results.py` - creates a comparison chart from the CSV results.
- `requirements-bench.txt` - Python packages needed for plotting.

## Default behavior

The runner assumes the dataset is already in HDFS at:

```text
/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.tsv
```

It writes benchmark outputs under:

```text
/user/hadoop/rest_job_outputs/
```

If the Hadoop jar is missing, the script tries to build it with Maven.

## Quick start

On the cluster master node:

```bash
cd ~/Interstellar_Project/REST/bench
chmod +x run_experiment.sh
bash ./run_experiment.sh results.csv spark
bash ./run_experiment.sh results.csv hadoop
```

To run the full performance comparison workflow, including CPU and memory sampling:

```bash
python3 compare_benchmarks.py --runs 3 --output-dir comparison_out
```

This produces:

- `comparison_out/results.csv` - execution time records
- `comparison_out/monitor_<engine>_<run>.csv` - CPU and memory samples
- `comparison_out/perf_chart.png` - execution time comparison chart
- `comparison_out/time_summary.csv` - elapsed time summary
- `comparison_out/resource_summary.csv` - CPU and memory summary
- `comparison_out/comparison_summary.md` - generated report text

To create a chart locally:

```bash
python3 -m pip install -r requirements-bench.txt
python3 plot_results.py results.csv perf_chart.png
```

## Environment overrides

You can change the defaults with environment variables:

- `BENCH_DATASET`
- `BENCH_OUTPUT_BASE`
- `BENCH_SPARK_SCRIPT`
- `BENCH_HADOOP_JAR`
- `BENCH_HADOOP_TOP_N`
- `BENCH_HADOOP_REDUCERS`
- `BENCH_SPARK_ARGS`

Example:

```bash
BENCH_SPARK_ARGS="--top-n 10 --ratings 1,5 --min-word-length 3 --use-explicit-schema" \
  bash ./run_experiment.sh results.csv spark
```

## Resource monitoring (CPU / memory)

A lightweight monitor is provided to sample system CPU/memory and optional process PIDs during a run.

1) Install monitoring dependency:

```bash
python3 -m pip install -r requirements-bench.txt
```

2) Example — run the monitor alongside a Spark job (driver PID sampling):

```bash
# start monitor (no pids -> system-only)
python3 monitor.py --output monitor_system.csv --interval 1 &
MONITOR_PID=$!

# run the job (example) and capture elapsed as usual
bash ./run_experiment.sh results.csv spark

# stop monitor when job finishes
kill $MONITOR_PID || true
```

3) Example — monitor a specific PID (if you run spark-submit yourself and have the driver PID):

```bash
# start the job in background and capture its PID
./spark-submit ... &
SPARK_PID=$!

# start monitoring that PID
python3 monitor.py --pids $SPARK_PID --output monitor_with_pid.csv --interval 1 &
MON_PID=$!

# wait for spark job to finish
wait $SPARK_PID

# stop monitor
kill $MON_PID || true
```

Notes:
- `monitor.py` collects local-node metrics. For cluster executor-level CPU/memory you should use YARN/NodeManager monitoring or the cluster's metrics systems (Ganglia/Prometheus) and the ResourceManager REST API.
- The monitor writes a CSV with per-second samples that can be joined with `results.csv` by wall-clock time for combined analysis.

## Recommended evaluation flow

1. Run `compare_benchmarks.py` with the number of repeats you want.
2. Use `perf_chart.png` for execution-time presentation.
3. Use `resource_summary.csv` and the monitor CSVs to report CPU and memory usage.
4. If you need a written report, start from `comparison_summary.md`.

