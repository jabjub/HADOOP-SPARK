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

Optional: override the number of reducers for Job 1 (default is 10):

```bash
hadoop jar target/distributed-nlp-analyzer-1.0-SNAPSHOT.jar \
it.unipi.hadoop.nlp.Job1Driver \
-Djob1.reducers=10 \
/data/reviews/reviews.tsv \
/tmp/nlp_job1_out
```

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

## Pipeline overview
The workflow is a two-job MapReduce pipeline designed for large review datasets:

- Job 1 tokenizes reviews, applies in-mapper combining, and aggregates token counts per sentiment.
- Job 2 sorts those counts globally and emits the Top N words for each sentiment class.

## Job 1: Tokenization and counting
Job 1 is optimized for high-volume aggregation and correctness:

- The `ReviewParser` validates each TSV line and extracts the star rating and review text.
- The `SentimentTokenizerMapper` performs in-mapper combining to reduce map output.
- Hadoop Counters are used to track malformed or incomplete lines with
   `context.getCounter("Data Quality", "Malformed Lines").increment(1)`.
   This avoids silent data loss and provides a clean summary at job completion.
- The reducer count is explicitly set via `setNumReduceTasks()` (default 10).
   This prevents the single-reducer bottleneck when aggregating millions of tokens.

## Job 2: Global Top N ranking
Job 2 transforms the aggregated counts into a globally sorted Top N per sentiment:

- The mapper flips each record to use the count as the key and `sentiment\tword` as the value.
- The `TopNReducer` is used both as the Reducer and as the Combiner (the local "bouncer").
   Each mapper emits only its local Top N winners, drastically reducing shuffle traffic.
- In the presence of ties (for example, the same count for "love" and "purchase"),
   the Combiner and Reducer emit each value as a separate record. No string concatenation
   is performed, ensuring the final Top N is exact and easy to verify.

## MapReduce deep dive (why the Combiner matters)
Without a combiner, every mapper would send all counted tokens across the network.
By reusing `TopNReducer` as a combiner, each node keeps only its local Top N records
per sentiment, reducing shuffle volume before the global reducer step. This pattern
is safe because the combiner never merges distinct values for the same count; it only
filters out low-ranked records while preserving all tied entries.

## Driver pattern (ToolRunner)
All drivers (`ChainedJobDriver`, `Job1Driver`, `Job2Driver`) now extend `Configured`
and implement `Tool`, executing via `ToolRunner.run()`. This replaces manual
`GenericOptionsParser` usage and automatically supports standard Hadoop arguments
and configuration overrides (such as `-Djob1.reducers=10`).

## Output format
Each line is:
<sentiment>\t<word>\t<count>

## Notes
- The parser assumes the Automotive TSV layout from `Dataset/amazon_reviews_us_Automotive_v1_00.tsv`.
- `star_rating` is read from column index 7 and `review_body` from column index 13.