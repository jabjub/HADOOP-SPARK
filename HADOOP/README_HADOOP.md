# Distributed NLP Content Analyzer (Hadoop)

## Build
1. Install Maven if needed:
   sudo apt-get install maven
2. Build the JAR:
   mvn clean package

## HDFS setup
From the `HADOOP` folder, upload the Automotive review dataset from the repository `Dataset` folder:

```bash
hadoop fs -mkdir -p /data/reviews
hadoop fs -put ../Dataset/amazon_reviews_us_Automotive_v1_00.tsv /data/reviews/reviews.tsv
```

The parser is already aligned with this TSV layout.

## Run Job 1 only
hadoop jar target/distributed-nlp-analyzer-1.0-SNAPSHOT.jar \
  it.unipi.hadoop.nlp.Job1Driver \
  /data/reviews/reviews.tsv \
  /tmp/nlp_job1_out

## Run Job 2 only
hadoop jar target/distributed-nlp-analyzer-1.0-SNAPSHOT.jar \
  it.unipi.hadoop.nlp.Job2Driver \
  /tmp/nlp_job1_out \
  /tmp/nlp_job2_out \
  50

## Run chained Job 1 -> Job 2
hadoop jar target/distributed-nlp-analyzer-1.0-SNAPSHOT.jar \
  it.unipi.hadoop.nlp.ChainedJobDriver \
  /data/reviews/reviews.tsv \
  /tmp/nlp_job1_out \
  /tmp/nlp_job2_out \
  50

## Output format
Each line is:
<sentiment>\t<word>\t<count>

## Notes
- The parser assumes the Automotive TSV layout from `Dataset/amazon_reviews_us_Automotive_v1_00.tsv`.
- `star_rating` is read from column index 7 and `review_body` from column index 13.
