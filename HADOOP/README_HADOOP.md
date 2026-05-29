# Distributed NLP Content Analyzer (Hadoop)

## Build
1. Install Maven if needed:
   sudo apt-get install maven
2. Build the JAR:
   mvn clean package

## HDFS setup
hadoop fs -mkdir -p /data/reviews
hadoop fs -put /path/to/reviews.tsv /data/reviews/reviews.tsv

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
- The parser assumes a TSV input with star_rating at index 7 and review_body at index 13.
- Adjust ReviewParser indexes if your dataset columns differ.
