# Interstellar Project

Cloud computing project using Hadoop MapReduce, Apache Spark, and a REST service layer.

## Project Parts

- `HADOOP/` - Java MapReduce implementation
- `Spark/` - PySpark implementation and VM run guide
- `REST/` - Dockerized REST server and terminal client
- `Dataset/` - Amazon Automotive review dataset

## How to Start on the VM

These commands assume you are on the namenode or on the VM used to submit jobs.

### 1. Start Hadoop services

```bash
start-dfs.sh
start-yarn.sh
```

### 2. Make sure the dataset is real, not a Git LFS pointer

```bash
cd ~/Interstellar_Project
git lfs pull
```

### 3. Upload the dataset to HDFS

```bash
hdfs dfs -mkdir -p /user/hadoop/amazon_reviews
hdfs dfs -put -f Dataset/amazon_reviews_us_Automotive_v1_00.tsv /user/hadoop/amazon_reviews/
```

### 4. Run the Spark job

The Spark script now defaults to these HDFS paths, so you only need to pass them when you want a different location:

- Input: `/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.tsv`
- Output: `/user/hadoop/amazon_reviews/top_words_out`

```bash
hdfs dfs -rm -r -f /user/hadoop/amazon_reviews/top_words_out

spark-submit Spark/amazon_reviews_top_words.py \
  --min-word-length 3 \
  --ratings 1,2 \
  --single-file \
  --use-explicit-schema
```

If you want a different rating filter, change `--ratings` to `1`, `1,2`, or omit it for all ratings.

### 5. Run the Spark job with 5 partitions

```bash
hdfs dfs -rm -r -f /user/hadoop/amazon_reviews/top_words_out_5part

spark-submit Spark/amazon_reviews_top_words_partitions.py \
  --output /user/hadoop/amazon_reviews/top_words_out_5part \
  --min-word-length 3 \
  --ratings all \
  --num-partitions 5 \
  --use-explicit-schema
```

### 6. Run the Hadoop job

```bash
cd HADOOP
mvn clean package -DskipTests

hadoop jar target/distributed-nlp-analyzer-1.0-SNAPSHOT.jar \
  it.unipi.hadoop.nlp.ChainedJobDriver \
  /data/reviews/reviews.tsv \
  /tmp/nlp_job1_out \
  /tmp/nlp_job2_out \
  50
```

### 7. Start the REST server

Create a `.env` file inside `REST/` from [REST/.env.example](REST/.env.example), then run:

```bash
cd REST
docker compose up --build
```

If you only want the exact command for the REST container, use:

```bash
cd REST
docker compose up
```

Use `docker compose up --build` the first time, then `docker compose up` on later runs if the image does not need rebuilding.

### 8. Run the REST client

In another terminal:

```bash
cd REST
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python client.py
```

## Quick Verification

Check the Spark output:

```bash
hdfs dfs -ls /user/hadoop/amazon_reviews/top_words_out
hdfs dfs -cat /user/hadoop/amazon_reviews/top_words_out/part-* | head -n 20
```

## Benchmarking and Performance Charts

There is a small benchmarking helper under `REST/bench/` to automate runs and plot results.

1) Copy `REST/bench/run_experiment.sh` to the master node and make it executable:

```bash
chmod +x REST/bench/run_experiment.sh
```

2) Run experiments and append results to a CSV:

```bash
# Example: run a Spark configuration and record results
REST/bench/run_experiment.sh results.csv spark "--class org.example --master yarn --deploy-mode client --conf spark.sql.shuffle.partitions=4 /path/to/your/spark_job.py --top-n 10 --ratings 1"

# Example: run Hadoop job
REST/bench/run_experiment.sh results.csv hadoop "/user/hadoop/your_dataset /user/hadoop/out_dir 4 10"
```

3) Plot the results locally (requires `pandas`, `seaborn`, `matplotlib`):

```bash
python3 REST/bench/plot_results.py results.csv perf_chart.png
```

Include `perf_chart.png` in your report to compare wall-clock times across runs.

## Notes

- The Spark job is written in a course-style read -> transform -> aggregate flow.
- The Spark job defaults to the standard input/output HDFS paths, but you can still override `--input` and `--output` when needed.
- The REST service is containerized with Docker Compose.
- If your cluster uses different paths, update them in `REST/.env` before starting the REST container.
- The 5-partition Spark variant is in `Spark/amazon_reviews_top_words_partitions.py`.
