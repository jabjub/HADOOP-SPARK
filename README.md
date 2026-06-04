# Distributed NLP Analytics — Hadoop MapReduce & Apache Spark

**Cloud Computing Project — MSc Artificial Intelligence and Data Engineering, University of Pisa**

> This system extracts the Top-10 most frequent meaningful words per star rating from the Amazon US Automotive Reviews dataset (1.35 GB, ~3.1 M reviews), running the same NLP pipeline on two distributed backends — Hadoop MapReduce and Apache Spark — and exposing both through a REST API and an interactive terminal client.

---

## Repository Structure

```
second/
├── HADOOP/                  Java MapReduce implementation (two chained jobs)
│   └── target/              Pre-built JAR (ready to run — no Maven needed)
├── Spark/
│   └── amazon_reviews_top_words.py   PySpark NLP pipeline
├── REST/
│   ├── server.py            FastAPI server (runs on the NameNode)
│   ├── client.py            Interactive terminal client (runs on your laptop)
│   └── bench/
│       ├── run_benchmarks.py   Automated A/B/C benchmark orchestrator
│       ├── plot_dashboard.py   Generates the 9-panel PNG dashboard
│       └── monitor.py          CPU/RAM sampler (used by the benchmark)
├── Dataset/                 Amazon Reviews TSV (Git LFS — see Step 3)
└── figures/                 Generated report diagrams
```

---

## Cluster at a Glance

| Node | Role | IP | vCPU | RAM |
|------|------|----|------|-----|
| hadoop-namenode | NameNode · ResourceManager · REST server | 10.1.1.5 | 2 | 6.8 GB |
| hadoop-datanode-2 | DataNode · NodeManager | 10.1.1.4 | 2 | 6.8 GB |
| hadoop-datanode-3 | DataNode · NodeManager | 10.1.1.3 | 2 | 6.8 GB |

- **YARN total**: 10.5 GB managed memory · 6 vCores
- **Software**: Hadoop 3.1.3 · Spark 3.4.4 · Python 3.x · FastAPI (uvicorn)

---

## Quick-Start (step by step)

### Step 1 — SSH into the NameNode

```bash
ssh hadoop@10.1.1.5
# password: hadoop   (or use your configured SSH key)
```

---

### Step 2 — Start Hadoop and YARN services

```bash
start-dfs.sh
start-yarn.sh
```

Verify everything is running (should show 3 live nodes):

```bash
hdfs dfsadmin -report | grep "Live datanodes"
yarn node -list -all
```

Expected output: `Live datanodes (2)` and 3 RUNNING entries in the YARN list.

---

### Step 3 — Upload the dataset to HDFS

> **Skip this step if you have already done it.** Check first:
> ```bash
> hdfs dfs -ls /user/hadoop/amazon_reviews/
> ```
> If you see `amazon_reviews_us_Automotive_v1_00.tsv`, go straight to Step 4.

If the dataset is not on HDFS yet, upload it from the project directory:

```bash
cd /home/hadoop/Interstellar_Project

# If the Dataset/ folder only contains a Git LFS pointer, pull the real file first:
git lfs pull

# Create the HDFS directory and upload the TSV
hdfs dfs -mkdir -p /user/hadoop/amazon_reviews
hdfs dfs -put Dataset/amazon_reviews_us_Automotive_v1_00.tsv \
             /user/hadoop/amazon_reviews/
```

---

### Step 4 — Convert the dataset to Parquet (one-time, ~3 minutes)

The Spark backend reads a Parquet version of the dataset for significantly faster I/O (columnar projection reduces effective input from 1.35 GB to ~200 MB).

> **Skip this step if the Parquet file is already on HDFS.** Check first:
> ```bash
> hdfs dfs -ls /user/hadoop/amazon_reviews/ | grep parquet
> ```

If the Parquet file is missing, run the conversion now:

```bash
/opt/spark/bin/spark-submit \
  --master yarn \
  --num-executors 5 --executor-memory 1536m \
  --conf spark.dynamicAllocation.enabled=false \
  - << 'EOF'
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("TSVtoParquet").getOrCreate()
spark.read \
    .option("header", True).option("sep", "\t") \
    .csv("/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.tsv") \
    .write.mode("overwrite") \
    .parquet("/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.parquet")
spark.stop()
EOF
```

When done, verify:

```bash
hdfs dfs -ls /user/hadoop/amazon_reviews/
```

You should see both the `.tsv` file and a `amazon_reviews_us_Automotive_v1_00.parquet/` directory.

---

### Step 5 — Start the REST server

The FastAPI server runs directly on the NameNode (no Docker required).

```bash
cd /home/hadoop/Interstellar_Project/REST
nohup uvicorn server:app --host 0.0.0.0 --port 8000 \
      > /home/hadoop/rest_api.log 2>&1 &
```

Confirm it started (wait 2 seconds, then):

```bash
curl http://localhost:8000/api/health
# Expected: {"status":"ok","service":"Cloud Computing Analytics API"}
```

The server is also reachable from outside the cluster at `http://10.1.1.5:8000`.

> **To stop the server at any time:**
> ```bash
> pkill -f "uvicorn server:app"
> ```

---

### Step 6 — Run the client (from your laptop / Windows machine)

The client is a plain Python script — no Docker, no complex setup.

**Prerequisites on your laptop** (one-time):

```bash
pip install requests
```
Assumes fastapi and uvicorn are already installed on the NameNode environment
**Run the client:**

```bash
cd REST
python client.py
```

You will see an interactive menu:

```
  [1]  Run a custom Hadoop MapReduce Job
  [2]  Run a custom Spark Job
  [3]  Run the "Golden Benchmark Suite"  (automated A/B/C comparison)
  [4]  Exit
```

> The client connects to `http://10.1.1.5:8000` by default.  
> To use a different server address: `REST_SERVER_URL=http://<ip>:8000 python client.py`

---

## What Each Option Does

### Option 1 — Custom Hadoop Job

Submits a Hadoop MapReduce job via the REST API. You will be prompted for:

- **HDFS input path** — defaults to the TSV dataset
- **Top-N** — how many top words to return per star rating (default 10)

The job runs both MapReduce stages in sequence (tokenise+count → rank), then displays the top-N words for 1★ and 5★ reviews.

Typical runtime: **~130 seconds** on the 3-node cluster.

---

### Option 2 — Custom Spark Job

Submits a PySpark job via the REST API. You will be prompted for:

- **HDFS input path** — defaults to the Parquet dataset
- **Top-N** — default 10
- **Star ratings to analyse** — e.g. `1,5` for only 1★ and 5★, or `all` for all ratings
- **YARN resources** — pre-filled with cluster-tuned defaults (5 executors × 1536 MB)

The Spark job runs a full NLP pipeline (clean → tokenise → remove stop words → count → rank) and displays results for each rating group.

Typical runtime: **~110 seconds** (1★+5★) · **~135 seconds** (all ratings)

---

### Option 3 — Golden Benchmark Suite

Runs three scenarios automatically on the server and downloads a performance dashboard PNG to your machine:

| Scenario | Framework | Data |
|----------|-----------|------|
| A | Hadoop MapReduce | 1★ + 5★ reviews (TSV) |
| B | Apache Spark | 1★ + 5★ reviews (Parquet) — apples-to-apples vs A |
| C | Apache Spark | All 5 ratings (Parquet) — full-dataset scalability probe |

CPU and RAM are sampled every 2 seconds throughout. When complete, the client downloads the dashboard PNG and opens it automatically.

Typical total runtime: **10–15 minutes**. The client polls every 30 seconds and shows live progress.

---

## Verification Commands (run on NameNode)

```bash
# Check HDFS contents
hdfs dfs -ls /user/hadoop/amazon_reviews/

# Check YARN cluster resources
yarn node -list -all

# Tail the REST server log
tail -f /home/hadoop/rest_api.log

# List completed YARN applications
yarn application -list -appStates FINISHED

# Inspect the output of the last Spark job (replace JOB_ID)
hdfs dfs -cat /user/hadoop/rest_job_outputs/spark_<JOB_ID>/* | head -60

# Inspect the output of the last Hadoop job
hdfs dfs -cat /user/hadoop/rest_job_outputs/hadoop_<JOB_ID>/* | head -60
```

---

## Running the Backends Directly (without the REST layer)

### Hadoop — direct submission

```bash
hadoop jar \
  /home/hadoop/Interstellar_Project/HADOOP/target/distributed-nlp-analyzer-1.0-SNAPSHOT.jar \
  it.unipi.hadoop.nlp.ChainedJobDriver \
  -D mapreduce.job.reduces=10 \
  /user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.tsv \
  /user/hadoop/direct_hadoop_step1 \
  /user/hadoop/direct_hadoop_out \
  10

# View results
hdfs dfs -cat /user/hadoop/direct_hadoop_out/* | head -30
```

### Spark — direct submission

```bash
/opt/spark/bin/spark-submit \
  --master yarn \
  --num-executors 5 --executor-memory 1536m --executor-cores 1 \
  --driver-memory 1g --driver-cores 1 \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.sql.shuffle.partitions=10 \
  /home/hadoop/Interstellar_Project/Spark/amazon_reviews_top_words.py \
  --input  /user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.parquet \
  --output /user/hadoop/direct_spark_out \
  --top-n  10 \
  --ratings 1,5 \
  --use-explicit-schema

# View results
hdfs dfs -cat /user/hadoop/direct_spark_out/* | head -30
```

### Running the Benchmark manually (without the client)

```bash
cd /home/hadoop/Interstellar_Project/REST/bench
pip install -r requirements-bench.txt

python3 run_benchmarks.py \
  --server http://localhost:8000 \
  --reducers 10 --top-n 10 \
  --num-executors 5 --executor-memory 1536m \
  --executor-cores 1 --driver-memory 1g --driver-cores 1

# When finished, generate the dashboard
python3 plot_dashboard.py benchmark_results/benchmark_summary.json \
  --out benchmark_results/dashboard.png
```

---

## Rebuilding the Hadoop JAR (only if source changes)

The compiled JAR is already included in `HADOOP/target/`. Only rebuild if you modify the Java source:

```bash
cd /home/hadoop/Interstellar_Project/HADOOP
mvn clean package -DskipTests
```

The new JAR will be at `HADOOP/target/distributed-nlp-analyzer-1.0-SNAPSHOT.jar`.

---

## Troubleshooting

| Symptom | Fix |
|---------|-----|
| `Connection refused` on port 8000 | The REST server is not running — repeat Step 5 |
| YARN shows 0 live nodes | Run `start-yarn.sh` on the NameNode; check DataNode SSH |
| Spark job fails immediately | Verify the Parquet file exists (Step 4) |
| Hadoop results show garbage characters | Ensure you passed the `.tsv` path, not `.parquet` |
| `hdfs dfs` command not found | Add Hadoop to PATH: `export PATH=$PATH:/opt/hadoop/bin` |
| Client cannot reach server | Check `REST_SERVER_URL` env var and firewall on port 8000 |

---

## Key File Paths on the Cluster

| Resource | Path |
|----------|------|
| TSV dataset (HDFS) | `/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.tsv` |
| Parquet dataset (HDFS) | `/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.parquet` |
| Job outputs (HDFS) | `/user/hadoop/rest_job_outputs/<job_id>/` |
| Hadoop JAR | `/home/hadoop/Interstellar_Project/HADOOP/target/distributed-nlp-analyzer-1.0-SNAPSHOT.jar` |
| Spark script | `/home/hadoop/Interstellar_Project/Spark/amazon_reviews_top_words.py` |
| REST server | `/home/hadoop/Interstellar_Project/REST/server.py` |
| Server log | `/home/hadoop/rest_api.log` |
| Job logs | `/home/hadoop/rest_job_logs/<job_id>.log` |
