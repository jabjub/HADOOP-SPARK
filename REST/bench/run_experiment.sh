#!/usr/bin/env bash
# Simple experiment runner for Interstellar Project benchmarking
# Usage:
#   ./run_experiment.sh results.csv spark "--top-n 10 --ratings 1 --reducers 2"
#   ./run_experiment.sh results.csv hadoop "--top-n 10 --reducers 2"

set -eu
OUT_CSV="$1"; shift
ENGINE="$1"; shift
EXTRA_ARGS="$@"

if [ -z "$OUT_CSV" ] || [ -z "$ENGINE" ]; then
  echo "Usage: $0 <out_csv> <spark|hadoop> [extra spark/hadoop args]"
  exit 2
fi

timestamp() { date -u +"%Y-%m-%dT%H:%M:%SZ"; }

start_ts=$(timestamp)
logfile=$(mktemp /tmp/bench_log_XXXXXX)
app_id=""
elapsed=""

if [ "$ENGINE" = "spark" ]; then
  # Build spark-submit command. Assumes Spark is available at /opt/spark
  echo "Running Spark job: $EXTRA_ARGS"
  /opt/spark/bin/spark-submit --master yarn $EXTRA_ARGS 2>&1 | tee "$logfile"
  app_id=$(grep -oE "application_[0-9_]+" "$logfile" | tail -n1 || true)
elif [ "$ENGINE" = "hadoop" ]; then
  echo "Running Hadoop job: $EXTRA_ARGS"
  /opt/hadoop/bin/hadoop jar /home/hadoop/Interstellar_Project/HADOOP/target/distributed-nlp-analyzer-1.0-SNAPSHOT.jar it.unipi.hadoop.nlp.ChainedJobDriver $EXTRA_ARGS 2>&1 | tee "$logfile"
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
