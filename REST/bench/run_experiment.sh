#!/usr/bin/env bash
# Benchmark runner for the Interstellar Project.
#
# Usage:
#   bash ./run_experiment.sh results.csv spark
#   bash ./run_experiment.sh results.csv hadoop
#
# Optional overrides:
#   BENCH_DATASET=/user/hadoop/... \
#   BENCH_OUTPUT_BASE=/user/hadoop/rest_job_outputs \
#   BENCH_SPARK_SCRIPT=/path/to/amazon_reviews_top_words.py \
#   BENCH_HADOOP_JAR=/path/to/distributed-nlp-analyzer.jar \
#   BENCH_HADOOP_TOP_N=10 \
#   BENCH_HADOOP_REDUCERS=4 \
#   BENCH_SPARK_ARGS="--top-n 10 --ratings all --min-word-length 3 --use-explicit-schema" \
#   bash ./run_experiment.sh results.csv spark

set -u -o pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
PROJECT_ROOT=$(cd "$SCRIPT_DIR/../.." && pwd)

OUT_CSV="${1:-}"
ENGINE="${2:-}"
shift 2 >/dev/null 2>&1 || true
EXTRA_ARGS=("$@")

DEFAULT_DATASET="${BENCH_DATASET:-/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.tsv}"
DEFAULT_OUTPUT_BASE="${BENCH_OUTPUT_BASE:-/user/hadoop/rest_job_outputs}"
SPARK_SCRIPT="${BENCH_SPARK_SCRIPT:-$PROJECT_ROOT/Spark/amazon_reviews_top_words.py}"
HADOOP_DIR="$PROJECT_ROOT/HADOOP"
HADOOP_MAIN_CLASS="${BENCH_HADOOP_MAIN_CLASS:-it.unipi.hadoop.nlp.ChainedJobDriver}"
HADOOP_TOP_N="${BENCH_HADOOP_TOP_N:-10}"
HADOOP_REDUCERS="${BENCH_HADOOP_REDUCERS:-2}"
SPARK_DEFAULT_ARGS="${BENCH_SPARK_ARGS:---top-n 10 --ratings all --min-word-length 3 --use-explicit-schema}"

if [ -z "$OUT_CSV" ] || [ -z "$ENGINE" ]; then
  echo "Usage: $0 <out_csv> <spark|hadoop> [extra args]" >&2
  exit 2
fi

if [ ! -d "$PROJECT_ROOT/Spark" ] || [ ! -d "$PROJECT_ROOT/HADOOP" ]; then
  echo "ERROR: expected project root at $PROJECT_ROOT" >&2
  exit 1
fi

timestamp() {
  date -u +"%Y-%m-%dT%H:%M:%SZ"
}

ensure_hdfs_dir() {
  local path="$1"
  if command -v hdfs >/dev/null 2>&1; then
    hdfs dfs -mkdir -p "$path" >/dev/null 2>&1 || true
  elif [ -x /opt/hadoop/bin/hadoop ]; then
    /opt/hadoop/bin/hadoop fs -mkdir -p "$path" >/dev/null 2>&1 || true
  fi
}

resolve_hadoop_jar() {
  if [ -n "${BENCH_HADOOP_JAR:-}" ] && [ -f "$BENCH_HADOOP_JAR" ]; then
    printf '%s\n' "$BENCH_HADOOP_JAR"
    return 0
  fi

  local jar_path=""
  if [ -d "$HADOOP_DIR/target" ]; then
    jar_path=$(find "$HADOOP_DIR/target" -maxdepth 1 -type f -name '*.jar' 2>/dev/null | head -n 1 || true)
  fi
  if [ -n "$jar_path" ] && [ -f "$jar_path" ]; then
    printf '%s\n' "$jar_path"
    return 0
  fi

  if command -v mvn >/dev/null 2>&1; then
    echo "Hadoop jar not found; building in $HADOOP_DIR..." >&2
    (cd "$HADOOP_DIR" && mvn -q -DskipTests package) >&2
    jar_path=""
    if [ -d "$HADOOP_DIR/target" ]; then
      jar_path=$(find "$HADOOP_DIR/target" -maxdepth 1 -type f -name '*.jar' 2>/dev/null | head -n 1 || true)
    fi
    if [ -n "$jar_path" ] && [ -f "$jar_path" ]; then
      printf '%s\n' "$jar_path"
      return 0
    fi
  fi

  echo "ERROR: Hadoop jar not found and Maven build did not produce one." >&2
  exit 1
}

record_result() {
  local engine="$1"
  local job_status="$2"
  local app_id="$3"
  local start_ts="$4"
  local end_ts="$5"
  local elapsed="$6"
  local output_dir="$7"
  local log_path="$8"
  local command_line="$9"

  if [ ! -f "$OUT_CSV" ]; then
    printf '%s\n' 'engine,status,app_id,start_ts,end_ts,elapsed_s,output_path,log_path,command' > "$OUT_CSV"
  fi

  python3 - "$OUT_CSV" "$engine" "$job_status" "$app_id" "$start_ts" "$end_ts" "$elapsed" "$output_dir" "$log_path" "$command_line" <<'PY'
import csv
import os
import sys

out_csv, engine, job_status, app_id, start_ts, end_ts, elapsed, output_dir, log_path, command_line = sys.argv[1:]
write_header = not os.path.exists(out_csv) or os.path.getsize(out_csv) == 0
with open(out_csv, 'a', newline='', encoding='utf-8') as handle:
    writer = csv.writer(handle)
    if write_header:
        writer.writerow(['engine', 'status', 'app_id', 'start_ts', 'end_ts', 'elapsed_s', 'output_path', 'log_path', 'command'])
    writer.writerow([engine, job_status, app_id, start_ts, end_ts, elapsed, output_dir, log_path, command_line])
PY
}

start_ts=$(timestamp)
run_id=$(date -u +"%Y%m%d%H%M%S")
logfile=$(mktemp /tmp/bench_log_XXXXXX)
app_id=""
elapsed=""
job_status="failed"
output_dir="$DEFAULT_OUTPUT_BASE/bench_${ENGINE}_${run_id}"
command_line=""

ensure_hdfs_dir "$DEFAULT_OUTPUT_BASE"

if [ "$ENGINE" = "spark" ]; then
  # Shell words from BENCH_SPARK_ARGS or CLI args. Keep the wrapper simple and deterministic.
  spark_args=()
  if [ -n "${BENCH_SPARK_ARGS:-}" ]; then
    # shellcheck disable=SC2206
    spark_args=(${BENCH_SPARK_ARGS})
  elif [ "${#EXTRA_ARGS[@]}" -gt 0 ]; then
    spark_args=("${EXTRA_ARGS[@]}")
  else
    # shellcheck disable=SC2206
    spark_args=(${SPARK_DEFAULT_ARGS})
  fi

  echo "Running Spark job with dataset: $DEFAULT_DATASET"
  command_line="/opt/spark/bin/spark-submit --master yarn $SPARK_SCRIPT --input $DEFAULT_DATASET --output $output_dir ${spark_args[*]}"
  if [ -x /opt/spark/bin/spark-submit ]; then
    set +e
    /opt/spark/bin/spark-submit --master yarn "$SPARK_SCRIPT" \
      --input "$DEFAULT_DATASET" \
      --output "$output_dir" \
      "${spark_args[@]}" 2>&1 | tee "$logfile"
    exit_code=${PIPESTATUS[0]}
    set -e
  else
    echo "ERROR: /opt/spark/bin/spark-submit not found" | tee "$logfile"
    exit_code=1
  fi
  if [ "$exit_code" -eq 0 ]; then
    app_id=$(grep -oE 'application_[0-9_]+' "$logfile" | tail -n1 || true)
    job_status="success"
  fi
elif [ "$ENGINE" = "hadoop" ]; then
  hadoop_jar=$(resolve_hadoop_jar)
  top_n="$HADOOP_TOP_N"
  reducers="$HADOOP_REDUCERS"
  if [ "${#EXTRA_ARGS[@]}" -gt 0 ]; then
    top_n="${EXTRA_ARGS[0]:-$HADOOP_TOP_N}"
  fi
  if [ "${#EXTRA_ARGS[@]}" -gt 1 ]; then
    reducers="${EXTRA_ARGS[1]:-$HADOOP_REDUCERS}"
  fi

  job1_dir="$DEFAULT_OUTPUT_BASE/step1_${run_id}"
  echo "Running Hadoop job with dataset: $DEFAULT_DATASET"
  command_line="/opt/hadoop/bin/hadoop jar $hadoop_jar $HADOOP_MAIN_CLASS -D mapreduce.job.reduces=$reducers $DEFAULT_DATASET $job1_dir $output_dir $top_n"
  if [ -x /opt/hadoop/bin/hadoop ]; then
    set +e
    /opt/hadoop/bin/hadoop jar "$hadoop_jar" "$HADOOP_MAIN_CLASS" \
      -D mapreduce.job.reduces="$reducers" \
      "$DEFAULT_DATASET" "$job1_dir" "$output_dir" "$top_n" 2>&1 | tee "$logfile"
    exit_code=${PIPESTATUS[0]}
    set -e
  else
    echo "ERROR: /opt/hadoop/bin/hadoop not found" | tee "$logfile"
    exit_code=1
  fi
  if [ "$exit_code" -eq 0 ]; then
    app_id=$(grep -oE 'application_[0-9_]+' "$logfile" | tail -n1 || true)
    job_status="success"
  fi
else
  echo "ERROR: unknown engine '$ENGINE'" >&2
  exit 2
fi

end_ts=$(timestamp)
if [ -n "$app_id" ] && [ "$job_status" = "success" ]; then
  echo "Detected YARN app id: $app_id"
  if command -v yarn >/dev/null 2>&1; then
    while true; do
      state=$(yarn application -status "$app_id" 2>/dev/null | awk -F: '/State/ {gsub(/^[[:space:]]+/, "", $2); print $2; exit}' || true)
      if [ "$state" = "FINISHED" ] || [ "$state" = "KILLED" ] || [ "$state" = "FAILED" ]; then
        break
      fi
      sleep 2
    done
    finish_ts=$(yarn application -status "$app_id" 2>/dev/null | awk -F: '/Finish-Time/ {gsub(/^[[:space:]]+/, "", $2); print $2; exit}' || true)
    start_ts_ms=$(yarn application -status "$app_id" 2>/dev/null | awk -F: '/Start-Time/ {gsub(/^[[:space:]]+/, "", $2); print $2; exit}' || true)
    if [ -n "$finish_ts" ] && [ -n "$start_ts_ms" ] && [ "$finish_ts" -ge 0 ] 2>/dev/null; then
      elapsed=$((finish_ts/1000 - start_ts_ms/1000))
    fi
  fi
fi

record_result "$ENGINE" "$job_status" "$app_id" "$start_ts" "$end_ts" "$elapsed" "$output_dir" "$logfile" "$command_line"

echo "Recorded run to $OUT_CSV (status: $job_status, log: $logfile)"

if [ "$job_status" != "success" ]; then
  exit 1
fi
