#!/usr/bin/env bash
# Simple experiment runner for Interstellar Project benchmarking.
#
# Spark usage:
#   ./run_experiment.sh results.csv spark "--top-n 10 --ratings 1,5 --min-word-length 3"
#
# Hadoop usage:
#   ./run_experiment.sh results.csv hadoop "10 2"
#   (top_n reducers)

set -eu

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
PROJECT_ROOT=$(cd "$SCRIPT_DIR/../.." && pwd)

OUT_CSV="${1:-}"
ENGINE="${2:-}"
shift 2 || true
EXTRA_ARGS="$*"

DEFAULT_DATASET="${BENCH_DATASET:-/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.tsv}"
DEFAULT_OUTPUT_BASE="${BENCH_OUTPUT_BASE:-/user/hadoop/rest_job_outputs}"
SPARK_SCRIPT="${BENCH_SPARK_SCRIPT:-$PROJECT_ROOT/Spark/amazon_reviews_top_words.py}"
HADOOP_DIR="$PROJECT_ROOT/HADOOP"
HADOOP_MAIN_CLASS="${BENCH_HADOOP_MAIN_CLASS:-it.unipi.hadoop.nlp.ChainedJobDriver}"

if [ -z "$OUT_CSV" ] || [ -z "$ENGINE" ]; then
  echo "Usage: $0 <out_csv> <spark|hadoop> [extra args]"
  exit 2
fi

timestamp() { date -u +"%Y-%m-%dT%H:%M:%SZ"; }

resolve_hadoop_jar() {
  if [ -n "${BENCH_HADOOP_JAR:-}" ] && [ -f "$BENCH_HADOOP_JAR" ]; then
    printf '%s\n' "$BENCH_HADOOP_JAR"
    return 0
  fi

  jar_path=$(find "$HADOOP_DIR/target" -maxdepth 1 -type f -name '*.jar' | head -n 1 || true)
  if [ -n "$jar_path" ] && [ -f "$jar_path" ]; then
    printf '%s\n' "$jar_path"
    return 0
  fi

  if command -v mvn >/dev/null 2>&1; then
    echo "Hadoop jar not found; building with Maven in $HADOOP_DIR..."
    (cd "$HADOOP_DIR" && mvn -q -DskipTests package)
    jar_path=$(find "$HADOOP_DIR/target" -maxdepth 1 -type f -name '*.jar' | head -n 1 || true)
    if [ -n "$jar_path" ] && [ -f "$jar_path" ]; then
      printf '%s\n' "$jar_path"
      return 0
    fi
  fi

  echo "ERROR: Hadoop jar not found in $HADOOP_DIR/target and Maven build did not produce one."
  exit 1
}

start_ts=$(timestamp)
logfile=$(mktemp /tmp/bench_log_XXXXXX)
app_id=""
elapsed=""
run_id=$(date -u +"%Y%m%d%H%M%S")
output_dir="$DEFAULT_OUTPUT_BASE/bench_${ENGINE}_${run_id}"

mkdir_cmd="/opt/hadoop/bin/hadoop fs -mkdir -p $(printf %q "$DEFAULT_OUTPUT_BASE")"
eval "$mkdir_cmd" >/dev/null 2>&1 || true

if [ "$ENGINE" = "spark" ]; then
  # Spark script and dataset are inferred from the project layout.
  echo "Running Spark job with dataset: $DEFAULT_DATASET"
  /opt/spark/bin/spark-submit --master yarn "$SPARK_SCRIPT" \
    --input "$DEFAULT_DATASET" \
    --output "$output_dir" \
    $EXTRA_ARGS 2>&1 | tee "$logfile"
  app_id=$(grep -oE "application_[0-9_]+" "$logfile" | tail -n1 || true)
elif [ "$ENGINE" = "hadoop" ]; then
  HADOOP_JAR=$(resolve_hadoop_jar)
  top_n="10"
  reducers="2"
  if [ -n "$EXTRA_ARGS" ]; then
    # Expected format: "top_n reducers"; defaults apply if missing.
    set -- $EXTRA_ARGS
    top_n="${1:-10}"
    reducers="${2:-2}"
  fi
  job1_dir="$DEFAULT_OUTPUT_BASE/step1_${run_id}"
  echo "Running Hadoop job with dataset: $DEFAULT_DATASET"
  /opt/hadoop/bin/hadoop jar "$HADOOP_JAR" "$HADOOP_MAIN_CLASS" \
    -D mapreduce.job.reduces="$reducers" \
    "$DEFAULT_DATASET" "$job1_dir" "$output_dir" "$top_n" 2>&1 | tee "$logfile"
  app_id=$(grep -oE "Submitted application application_[0-9_]+" "$logfile" | awk '{print $2}' || true)
else
  echo "Unknown engine: $ENGINE"; exit 2
fi

end_ts=$(timestamp)

# If we found a YARN app id, poll YARN for final status and elapsed time
if [ -n "$app_id" ]; then
  echo "Detected YARN app id: $app_id"
  while true; do
    state=$(/opt/hadoop/bin/yarn application -status "$app_id" 2>/dev/null | grep "State" | awk -F: '{print $2}' | tr -d ' ' || true)
    if [ "$state" = "FINISHED" ] || [ "$state" = "KILLED" ] || [ "$state" = "FAILED" ]; then
      break
    fi
    sleep 2
  done
  finish_ts=$(/opt/hadoop/bin/yarn application -status "$app_id" 2>/dev/null | grep "Finish-Time" | awk -F: '{print $2}' | tr -d ' ' || true)
  start_ts_ms=$(/opt/hadoop/bin/yarn application -status "$app_id" 2>/dev/null | grep "Start-Time" | awk -F: '{print $2}' | tr -d ' ' || true)
  if [ -n "$finish_ts" ] && [ -n "$start_ts_ms" ]; then
    elapsed=$((finish_ts/1000 - start_ts_ms/1000))
  fi
fi

# Save a CSV line: engine,app_id,start_ts,end_ts,elapsed,logfile
if [ ! -f "$OUT_CSV" ]; then
  echo "engine,app_id,start_ts,end_ts,elapsed,log_path" > "$OUT_CSV"
fi
printf "%s,%s,%s,%s,%s,%s\n" "$ENGINE" "$app_id" "$start_ts" "$end_ts" "$elapsed" "$logfile" >> "$OUT_CSV"

echo "Recorded run to $OUT_CSV (log: $logfile)"
