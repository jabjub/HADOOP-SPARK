# REST Service

This folder contains the REST-based interface for submitting and monitoring the Hadoop/Spark analytics jobs.

## Clean layout

- `server.py` - FastAPI REST server that orchestrates job submission and result retrieval.
- `client.py` - Canonical terminal client for interactive job submission.
- `Cloud_Client/client.py` - Compatibility wrapper for the legacy client path.
- `Dockerfile` / `docker-compose.yml` - Containerized REST server.
- `bench/` - Benchmark runner, plotting, resource monitoring, and report template.
- `requirements.txt` - REST server/client dependencies.
- `.env.example` - Environment variable template for local or containerized runs.

## Run the server

Local development:

```bash
cd REST
pip3 install -r requirements.txt
python3 -m uvicorn server:app --host 0.0.0.0 --port 8000
```

Docker:

```bash
cd REST
cp .env.example .env
docker compose up --build
```

## Run the client

```bash
cd REST
python3 client.py
```

The legacy path still works:

```bash
cd REST/Cloud_Client
python3 client.py
```

## What the client can do

- Start Hadoop or Spark jobs.
- Select execution parameters such as reducers, Top-N, output format, and Spark options.
- Retrieve results and execution statistics returned by the REST server.

## Core endpoints

- `POST /api/jobs` - submit a job
- `GET /api/jobs/{job_id}` - check job status and timing metadata
- `GET /api/jobs/{job_id}/results` - retrieve result preview and execution statistics
- `GET /api/health` - health check

## Notes

- For execution-time benchmarking, use the scripts under `bench/`.
- For CPU and memory evaluation, use `bench/monitor.py` during a run and join its CSV output with `results.csv`.