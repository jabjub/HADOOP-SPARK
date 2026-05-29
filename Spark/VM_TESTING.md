# Spark VM Testing

This project is designed to run on your Hadoop YARN cluster with 1 namenode and 2 datanodes.

## Job scope

The Spark job reads the Amazon Automotive review TSV, uses `star_rating` and `review_body`, removes stop words, counts word frequency per rating, keeps the top 10 words per star rating, and writes the result back to HDFS as CSV.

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
