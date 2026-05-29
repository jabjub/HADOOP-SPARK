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

Upload the Automotive review TSV to HDFS before running Spark. The job reads the dataset from HDFS, not from the local VM filesystem.

## Run the job

Use the helper script from the `Spark/` directory. Pass the HDFS path of the uploaded TSV and the HDFS output directory for the CSV results.

The script runs the job with YARN client mode, which matches the submit-node workflow used in a small VM cluster.

## Output

Spark writes CSV output as a directory in HDFS. The actual result file will be inside the output directory as a part file.

Check the output in the HDFS output directory. Spark writes the CSV result as a directory containing a part file.

## Notes

- The script uses `--master yarn` and `--deploy-mode client`.
- If your Spark installation requires a different submit command, edit `Spark/run_on_vm.sh`.
