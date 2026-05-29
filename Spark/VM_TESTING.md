# Spark VM Testing

This project is ready to run on a Hadoop YARN cluster with 1 namenode and 2 datanodes.

## What this job does

- Reads Amazon US Customer Reviews data from TSV or Parquet.
- Uses `star_rating` and `review_body`.
- Cleans and tokenizes the review text.
- Removes English stop words.
- Counts word frequency per star rating.
- Keeps the top 10 words for each rating.
- Writes the result back to HDFS as CSV.

## Cluster layout

This setup assumes:

- 1 namenode
- 2 datanodes
- YARN available on the cluster
- HDFS available for input and output paths

## Prepare HDFS

Upload the dataset to HDFS before running Spark.

Example:

```bash
hdfs dfs -mkdir -p /user/$USER/amazon_reviews
hdfs dfs -put Dataset/amazon_reviews_us_Automotive_v1_00.tsv /user/$USER/amazon_reviews/
```

## Run the job

Use the helper script from the `Spark/` directory:

```bash
chmod +x Spark/run_on_vm.sh
Spark/run_on_vm.sh /user/$USER/amazon_reviews/amazon_reviews_us_Automotive_v1_00.tsv /user/$USER/amazon_reviews/top_words_out
```

## Output

Spark writes CSV output as a directory in HDFS. The actual result file will be inside the output directory as a part file.

Check the output with:

```bash
hdfs dfs -ls /user/$USER/amazon_reviews/top_words_out
hdfs dfs -cat /user/$USER/amazon_reviews/top_words_out/part-*
```

## Notes

- The script uses `--master yarn` and `--deploy-mode client`.
- If your Spark installation requires a different submit command, edit `Spark/run_on_vm.sh`.
- If you want a smoke test, copy a small sample TSV into HDFS and run the same script against that path.
