# Cloud Computing Analytics REST Service

## Overview
The REST service provides a unified HTTP interface for submitting and tracking Hadoop and Spark analytics jobs on a remote cluster. It abstracts away the complexity of cluster access and job management through a simple REST API and interactive terminal client.

## Setup

### Installation
1. Install Python 3.9 or higher
2. Install dependencies:
```bash
cd REST
pip install -r requirements.txt
```

### Configuration
1. Copy the environment template (if available):
```bash
cp .env.example .env
```

2. Update `.env` with your cluster credentials:
```bash
REST_SSH_HOST=10.1.1.5
REST_SSH_USER=hadoop
REST_SSH_PASS=123
REST_SSH_KEY_PATH=
REST_HADOOP_JAR_PATH=/home/hadoop/Interstellar_Project/HADOOP/target/distributed-nlp-analyzer-1.0-SNAPSHOT.jar
REST_SPARK_SCRIPT_PATH=/home/hadoop/Interstellar_Project/Spark/amazon_reviews_top_words.py
REST_JOB_OUTPUT_BASE=/user/hadoop/rest_job_outputs
REST_JOB_LOG_BASE=/home/hadoop/rest_job_logs
REST_JOB_STATE_FILE=job_state.json
```

## Run the Server

### Local Development
```bash
python3 -m uvicorn server:app --host 0.0.0.0 --port 8000
```

Then visit:
- API docs: `http://localhost:8000/docs`
- Health check: `http://localhost:8000/api/health`

### Docker Deployment
```bash
docker build -t interstellar-rest:latest .
docker run --rm --env-file .env -p 8000:8000 interstellar-rest:latest
```

## Run the Terminal Client
```bash
python3 client.py
```

The client provides an interactive menu:
```
1. Submit a new Hadoop/Spark job
2. Check job status
3. Retrieve job results
4. Exit
```

## REST API Endpoints

### Submit a Job
**POST /api/jobs**

Submit a new analytics job to the cluster.

Request body:
```json
{
  "job_type": "spark",
  "dataset": "/user/hadoop/data/amazon_reviews_us_Automotive_v1_00.tsv",
  "reducers": 2,
  "top_n": 10,
  "output_format": "csv",
  "single_file": false,
  "partition_by_rating": false
}
```

Example using curl:
```bash
curl -X POST "http://localhost:8000/api/jobs" \
  -H "Content-Type: application/json" \
  -d '{
    "job_type":"spark",
    "dataset":"/user/hadoop/data/amazon_reviews_us_Automotive_v1_00.tsv",
    "reducers":2,
    "top_n":10,
    "output_format":"csv"
  }'
```

Response:
```json
{
  "job_id": "spark_20260603102030_a1b2c3",
  "status": "submitted",
  "output_path": "/user/hadoop/rest_job_outputs/spark_20260603102030_a1b2c3",
  "command": "/opt/spark/bin/spark-submit ...",
  "message": "Job submitted successfully. Use /api/jobs/{job_id} or /api/jobs/{job_id}/results to check status and output."
}
```

### Check Job Status
**GET /api/jobs/{job_id}**

Retrieve current status and execution details of a job.

Example:
```bash
curl http://localhost:8000/api/jobs/spark_20260603102030_a1b2c3
```

Response:
```json
{
  "job_id": "spark_20260603102030_a1b2c3",
  "status": "completed",
  "job_type": "spark",
  "dataset": "/user/hadoop/data/amazon_reviews_us_Automotive_v1_00.tsv",
  "reducers": 2,
  "top_n": 10,
  "output_path": "/user/hadoop/rest_job_outputs/spark_20260603102030_a1b2c3",
  "output_format": "csv",
  "log_path": "/home/hadoop/rest_job_logs/spark_20260603102030_a1b2c3.log",
  "command": "/opt/spark/bin/spark-submit --master yarn ...",
  "created_at": "2026-06-03T10:20:30Z",
  "started_at": "2026-06-03T10:20:31Z",
  "completed_at": "2026-06-03T10:25:45Z",
  "duration_seconds": 314.5,
  "updated_at": "2026-06-03T10:25:45Z"
}
```

Possible statuses:
- `submitted`: Job registered but not yet started
- `running`: Job currently executing on cluster
- `completed`: Job finished successfully (output available)
- `failed`: Job encountered errors (check log_path)

### Retrieve Job Results
**GET /api/jobs/{job_id}/results**

Get the results preview of a completed job.

Example:
```bash
curl http://localhost:8000/api/jobs/spark_20260603102030_a1b2c3/results
```

Response:
```json
{
  "job_id": "spark_20260603102030_a1b2c3",
  "status": "completed",
  "output_path": "/user/hadoop/rest_job_outputs/spark_20260603102030_a1b2c3",
  "job_type": "spark",
  "output_format": "csv",
  "top_n": 10,
  "reducers": 2,
  "results": [
    {
      "star_rating": 5,
      "word": "love",
      "count": 12543
    },
    {
      "star_rating": 5,
      "word": "great",
      "count": 9876
    },
    {
      "star_rating": 1,
      "word": "broke",
      "count": 5432
    }
  ],
  "execution_stats": {
    "log_path": "/home/hadoop/rest_job_logs/spark_20260603102030_a1b2c3.log",
    "command": "/opt/spark/bin/spark-submit ...",
    "created_at": "2026-06-03T10:20:30Z",
    "updated_at": "2026-06-03T10:25:45Z",
    "completed_at": "2026-06-03T10:25:45Z",
    "duration_seconds": 314.5
  },
  "preview": "star_rating,word,count\n5,love,12543\n5,great,9876\n..."
}
```

### Health Check
**GET /api/health**

Check if the REST service is running and healthy.

Example:
```bash
curl http://localhost:8000/api/health
```

Response:
```json
{
  "status": "ok",
  "service": "Cloud Computing Analytics API"
}
```

## Job Request Parameters

| Parameter | Type | Required | Default | Description |
|-----------|------|----------|---------|-------------|
| `job_type` | string | Yes | - | 'hadoop' or 'spark' |
| `dataset` | string | Yes | - | HDFS path to input dataset |
| `reducers` | integer | No | 1 | Number of reduce tasks/shuffle partitions |
| `top_n` | integer | No | 10 | Top N words per rating (1-100) |
| `output_format` | string | No | csv | 'csv' or 'parquet' (Spark only) |
| `single_file` | boolean | No | false | Single file output (Spark only) |
| `partition_by_rating` | boolean | No | false | Partition by rating (Spark only) |

## Architecture

### Service Components

**server.py**: FastAPI application handling REST endpoints
- Submits jobs via SSH to remote cluster
- Tracks job state in persistent JSON file
- Retrieves results from HDFS
- Provides status updates via log inspection

**client.py**: Interactive terminal client
- User-friendly menu interface
- Submits jobs with parameter validation
- Displays results in formatted output
- Handles errors gracefully

**Dockerfile**: Container image definition
- Based on Python 3.9-slim
- Includes all dependencies
- Runs uvicorn server on startup

### Job Execution Flow

1. User submits job via REST endpoint or terminal client
2. Server generates unique job_id and builds command
3. Command executed on remote cluster via SSH (background)
4. Job metadata persisted in JSON file
5. Server monitors execution by checking for _SUCCESS file
6. Results fetched from HDFS output directory when complete
7. Results parsed and returned to client

### Remote Command Execution

The service uses SSH (paramiko library) to execute jobs on remote cluster:
- Supports password or key-based authentication
- Commands run with nohup for background execution
- Timeout handling prevents hanging connections
- Error output captured for diagnostics

### State Persistence

Job state stored in JSON file (`job_state.json`):
```json
{
  "spark_20260603102030_a1b2c3": {
    "job_type": "spark",
    "dataset": "/user/hadoop/data/...",
    "reducers": 2,
    "top_n": 10,
    "status": "completed",
    "output_path": "/user/hadoop/rest_job_outputs/...",
    "log_path": "/home/hadoop/rest_job_logs/...",
    "command": "...",
    "created_at": "2026-06-03T10:20:30Z",
    "started_at": "2026-06-03T10:20:31Z",
    "completed_at": "2026-06-03T10:25:45Z",
    "duration_seconds": 314.5,
    "updated_at": "2026-06-03T10:25:45Z"
  }
}
```

## Dependencies

| Package | Purpose |
|---------|---------|
| fastapi | REST API framework with auto-documentation |
| uvicorn | ASGI server for FastAPI |
| pydantic | Data validation and type hints |
| paramiko | SSH client for remote execution |
| requests | HTTP client for terminal client |

## Performance Characteristics

- **Latency**: Minimal overhead (server adds <100ms per request)
- **Throughput**: Supports concurrent job submissions (limited by cluster)
- **Scalability**: JSON state file scales linearly with job count
- **Reliability**: SSH timeout protection prevents hanging; persistent state survives restarts

## Troubleshooting

### Connection Refused
- Check if server is running: `curl http://localhost:8000/api/health`
- Verify firewall allows port 8000
- Check server logs for errors

### SSH Authentication Failed
- Verify SSH_HOST, SSH_USER, SSH_PASS in `.env`
- Test SSH connection manually: `ssh -u {user} {host}`
- Check if key-based auth is needed

### Job Not Starting
- Verify dataset path exists: `hadoop fs -ls {dataset}`
- Check HADOOP_JAR_PATH or SPARK_SCRIPT_PATH exists
- Review job log: `hadoop fs -tail {log_path}`

### Results Not Available
- Job may still be running; check status first
- Verify output_path in response matches actual HDFS path
- Check for errors in log file

## Container Registry

Built images can be stored in Docker Hub or private registry:
```bash
docker build -t interstellar-rest:v1.0 .
docker tag interstellar-rest:v1.0 myregistry/interstellar-rest:v1.0
docker push myregistry/interstellar-rest:v1.0
```

## Future Enhancements

- Web dashboard for job monitoring and visualization
- Database persistence for job history (PostgreSQL)
- User authentication and role-based access control (OAuth2/JWT)
- Result caching and download endpoints
- Kubernetes integration with auto-scaling
- Advanced scheduling and job prioritization
- WebSocket support for real-time status updates
- Result streaming for large datasets

## License
Part of the Interstellar Project (Cloud Computing Analytics System)
