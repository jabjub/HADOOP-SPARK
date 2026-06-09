# Spark VM Testing

This project is designed to run on your Hadoop YARN cluster with 1 namenode and 2 datanodes.

## Job scope

The Spark job reads the Amazon Automotive review TSV, uses `star_rating` and `review_body`, removes stop words, counts word frequency per rating, keeps the top 10 words per star rating, and writes the result back to HDFS as CSV.

The script now defaults to:

- Input: `/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.tsv`
- Output: `/user/hadoop/amazon_reviews/top_words_out`

You can also restrict the job to selected star ratings with `--ratings`, for example `1`, `1,2`, or `all`.

## Cluster requirements

- 1 namenode
- 2 datanodes
- HDFS running
- YARN running
- Spark available on the submit VM

## Test flow on the VMs

1. Start HDFS and YARN if they are not already running.
2. Make sure the repository has the real Automotive TSV content, not the Git LFS pointer, by running `git lfs pull` in `~/Interstellar_Project`.
3. Create an HDFS directory for the dataset.
4. Upload `Dataset/amazon_reviews_us_Automotive_v1_00.tsv` from this repository into HDFS.
5. Run the Spark job from the submit VM with `Spark/run_on_vm.sh`.
6. Verify the CSV output directory in HDFS.

## Paths used by this project

- Local dataset file: `Dataset/amazon_reviews_us_Automotive_v1_00.tsv`
- Local submit script: `Spark/run_on_vm.sh`
- Spark job file: `Spark/amazon_reviews_top_words.py`

## Output behavior

Spark writes the results as a CSV directory in HDFS. The output contains a part file with the top words for each rating.

## Notes

- The job uses `--master yarn` and `--deploy-mode client`.
- If `Dataset/amazon_reviews_us_Automotive_v1_00.tsv` is only 135 bytes, it is still the Git LFS pointer and must be refreshed with `git lfs pull` before uploading to HDFS.
- Only the submit VM needs the repository files.
- The dataset must be available in HDFS before you start the Spark job.

## Quick copy/paste commands

Below are ready-to-run commands you can paste on the namenode submit VM. Adjust paths if your environment differs.

### Start Hadoop services (if not running)
```bash
# Run on namenode (may require sudo or hadoop user)
start-dfs.sh
start-yarn.sh
```

### Ensure the repo has the real dataset (not an LFS pointer)
```bash
cd ~/Interstellar_Project
git lfs pull
```

### Upload dataset to HDFS (overwrite if present)
```bash
hdfs dfs -mkdir -p /user/hadoop/amazon_reviews
hdfs dfs -put -f Dataset/amazon_reviews_us_Automotive_v1_00.tsv /user/hadoop/amazon_reviews/
```

### Run Spark job (produce a single CSV file)
```bash
# Remove previous output (safe to run even if path doesn't exist)
hdfs dfs -rm -r -f /user/hadoop/amazon_reviews/top_words_out

spark-submit Spark/amazon_reviews_top_words.py \
	--min-word-length 3 \
	--ratings 1,2 \
	--single-file
```

If you want all star ratings, omit `--ratings` or pass `--ratings all`.

> Tip: For very large TSV files use `--use-explicit-schema` to avoid `inferSchema` startup cost:
```bash
spark-submit Spark/amazon_reviews_top_words.py \
  --min-word-length 3 \
  --single-file \
  --use-explicit-schema
```

### Re-run (cleanup existing outputs then run)
```bash
hdfs dfs -rm -r -f /user/hadoop/amazon_reviews/top_words_out
# then re-run the spark-submit command above
```

### Run partitioned output (one folder per rating)
```bash
hdfs dfs -rm -r -f /user/hadoop/amazon_reviews/top_words_parted
spark-submit Spark/amazon_reviews_top_words.py \
	--output /user/hadoop/amazon_reviews/top_words_parted \
	--min-word-length 3 \
	--ratings 1 \
	--partition-by-rating
```

### Verify results
```bash
hdfs dfs -ls /user/hadoop/amazon_reviews/top_words_out
hdfs dfs -cat /user/hadoop/amazon_reviews/top_words_out/part-* | head -n 50
```

### Quick troubleshooting
- If you see a 135-byte file in `Dataset/`, it's an LFS pointer — run `git lfs pull` and re-upload.
- If the job errors on output path, remove with `hdfs dfs -rm -r -f <path>` and retry.
- The default output path is `/user/hadoop/amazon_reviews/top_words_out`; override `--output` only when you want a different HDFS destination.
- Check YARN and Spark UIs for driver/executor logs (YARN at http://hadoop-namenode:8088, Spark UI on port 4040 on the submit VM).

## Environment notes
- This project was tested with Spark 3.x and PySpark 3.x client libraries. If your cluster runs an older Spark, behaviour may differ.
- The `--single-file` flag coalesces output to one part file; it is convenient for small runs but may be slow on large datasets.

