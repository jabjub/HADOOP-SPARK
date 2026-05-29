#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 2 ]]; then
  cat <<'EOF'
Usage:
  run_on_vm.sh <hdfs_input_path> <hdfs_output_path>

Example:
  ./run_on_vm.sh /user/$USER/amazon_reviews/automotive.tsv /user/$USER/amazon_reviews/top_words_out
EOF
  exit 1
fi

INPUT_PATH="$1"
OUTPUT_PATH="$2"
APP_NAME="AmazonReviewsTopWords"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JOB_SCRIPT="$SCRIPT_DIR/amazon_reviews_top_words.py"

spark-submit \
  --master yarn \
  --deploy-mode client \
  --name "$APP_NAME" \
  "$JOB_SCRIPT" \
  --input "$INPUT_PATH" \
  --output "$OUTPUT_PATH" \
  --app-name "$APP_NAME"
