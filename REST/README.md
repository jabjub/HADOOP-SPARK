# Interstellar Project REST Service

This folder contains the REST service for the Interstellar Project.
It provides an API to submit Hadoop and Spark jobs, check job status, and retrieve result previews.

## What is included
- `server.py` — FastAPI REST service
- `client.py` — terminal client for submitting jobs and checking results
- `Dockerfile` — container image definition for the service
- `requirements.txt` — Python dependencies
- `.env.example` — environment variable template

## Key REST endpoints
- `POST /api/jobs` — submit a new job
- `GET /api/jobs/{job_id}` — check job status and timing metadata
- `GET /api/jobs/{job_id}/results` — retrieve the job result preview
- `GET /api/health` — health check

### Legacy compatibility
- `POST /api/jobs/submit` is preserved for backwards compatibility
- `GET /api/jobs/results?job_id=<job_id>` is preserved for legacy clients

## Setup

1. Copy the environment example:

```bash
cd /home/hadoop/Interstellar_Project/REST
cp .env.example .env
```

2. Update `.env` values to match your cluster and credentials.

3. Install dependencies:

```bash
python3 -m pip install --user -r requirements.txt
```

## Run locally

```bash
cd /home/hadoop/Interstellar_Project/REST
-
python3 -m uvicorn server:app --host 0.0.0.0 --port 8000

Then visit:
- `http://localhost:8000/api/health`
- `http://localhost:8000/docs` for automatic API docs

## Example requests

Submit a Spark job:

```bash
curl -X POST "http://localhost:8000/api/jobs" \
  -H "Content-Type: application/json" \
  -d '{
    "job_type":"spark",
    "dataset":"/user/hadoop/data/amazon_reviews_us_Automotive_v1_00.tsv",
    "reducers":2,
    "top_n":10,
    "output_format":"csv",
    "single_file":false,
    "partition_by_rating":false
  }'
```

Check job status:
```bash
curl http://localhost:8000/api/jobs/<job_id>
```

or

```bash
curl http://localhost:8000/api/jobs/status/<job_id>
```

Retrieve results preview:

```bash
curl http://localhost:8000/api/jobs/<job_id>/results
```

or

```bash
curl http://localhost:8000/api/jobs/results/<job_id>
```

## Docker

Build and run:

```bash
docker build -t interstellar-rest:latest .
docker run --rm --env-file .env -p 8000:8000 interstellar-rest:latest
```

## Notes
- The service stores job metadata in `job_state.json`.
- The REST service uses SSH to submit remote Hadoop/Spark jobs and to fetch HDFS output.
- FastAPI automatically exposes interactive docs at `/docs` and `/redoc`.
