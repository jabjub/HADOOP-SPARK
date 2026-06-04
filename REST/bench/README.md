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
