import datetime
import json
import os
import secrets
import shlex
from pathlib import Path
from typing import Dict, Optional

import paramiko
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field, validator

app = FastAPI(title="Cloud Computing Analytics API")

@app.get("/api/health")
def health_check():
    return {"status": "ok", "service": "Cloud Computing Analytics API"}

# Configuration via environment variables for easier containerization and deployment.
SSH_HOST = os.getenv("REST_SSH_HOST", "10.1.1.5")
SSH_USER = os.getenv("REST_SSH_USER", "hadoop")
SSH_PASS = os.getenv("REST_SSH_PASS", "123")
SSH_KEY_PATH = os.getenv("REST_SSH_KEY_PATH", "")
HADOOP_JAR_PATH = os.getenv("REST_HADOOP_JAR_PATH", "/home/hadoop/Interstellar_Project/HADOOP/target/distributed-nlp-analyzer-1.0-SNAPSHOT.jar")
HADOOP_MAIN_CLASS = os.getenv("REST_HADOOP_MAIN_CLASS", "it.unipi.hadoop.nlp.ChainedJobDriver")
SPARK_SCRIPT_PATH = os.getenv("REST_SPARK_SCRIPT_PATH", "/home/hadoop/Interstellar_Project/Spark/amazon_reviews_top_words.py")
JOB_OUTPUT_BASE = os.getenv("REST_JOB_OUTPUT_BASE", "/user/hadoop/rest_job_outputs")
JOB_LOG_BASE = os.getenv("REST_JOB_LOG_BASE", "/home/hadoop/rest_job_logs")
JOB_STATE_FILE = os.getenv("REST_JOB_STATE_FILE", "job_state.json")

Path(JOB_LOG_BASE).mkdir(parents=True, exist_ok=True)

class JobRequest(BaseModel):
    job_type: str = Field(..., description="Choose 'hadoop' or 'spark'")
    dataset: str = Field(..., description="HDFS input path for the dataset")
    reducers: int = Field(1, gt=0, description="Number of reduce tasks or shuffle partitions")
    top_n: int = Field(10, gt=0, le=100, description="Top N words per category")
    output_format: Optional[str] = Field("csv", description="Output format for Spark results (csv or parquet)")
    single_file: bool = Field(False, description="Write Spark results as a single file")
    partition_by_rating: bool = Field(False, description="Partition Spark results by rating")

    @validator("job_type")
    def valid_job_type(cls, value: str) -> str:
        normalized = value.strip().lower()
        if normalized not in {"hadoop", "spark"}:
            raise ValueError("job_type must be 'hadoop' or 'spark'")
        return normalized

    @validator("output_format")
    def valid_output_format(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return value
        normalized = value.strip().lower()
        if normalized not in {"csv", "parquet"}:
            raise ValueError("output_format must be 'csv' or 'parquet'")
        return normalized

class JobResponse(BaseModel):
    job_id: str
    status: str
    output_path: str
    command: str
    message: Optional[str] = None

class JobStatusResponse(BaseModel):
    job_id: str
    status: str
    job_type: str
    dataset: str
    reducers: int
    top_n: int
    output_path: str
    log_path: str
    command: str
    created_at: str
    started_at: Optional[str] = None
    completed_at: Optional[str] = None
    duration_seconds: Optional[float] = None
    updated_at: str
    preview: Optional[str] = None


def parse_iso_timestamp(value: str) -> datetime.datetime:
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    return datetime.datetime.fromisoformat(value)


def load_job_state() -> Dict[str, Dict]:
    if not os.path.exists(JOB_STATE_FILE):
        return {}

    try:
        with open(JOB_STATE_FILE, "r", encoding="utf-8") as descriptor:
            return json.load(descriptor)
    except (json.JSONDecodeError, OSError):
        return {}


def save_job_state(state: Dict[str, Dict]) -> None:
    with open(JOB_STATE_FILE, "w", encoding="utf-8") as descriptor:
        json.dump(state, descriptor, indent=2)


def generate_job_id(job_type: str) -> str:
    timestamp = datetime.datetime.utcnow().strftime("%Y%m%d%H%M%S")
    suffix = secrets.token_hex(3)
    return f"{job_type}_{timestamp}_{suffix}"


def build_ssh_client() -> paramiko.SSHClient:
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    connect_kwargs = {
        "hostname": SSH_HOST,
        "username": SSH_USER,
        "timeout": 20,
        "look_for_keys": False,
        "allow_agent": False,
    }
    if SSH_KEY_PATH:
        connect_kwargs["key_filename"] = SSH_KEY_PATH
    else:
        connect_kwargs["password"] = SSH_PASS

    client.connect(**connect_kwargs)
    return client


def run_remote_command(command: str) -> Dict[str, str]:
    with build_ssh_client() as ssh:
        stdin, stdout, stderr = ssh.exec_command(command)
        exit_status = stdout.channel.recv_exit_status()
        return {
            "stdout": stdout.read().decode("utf-8", errors="replace"),
            "stderr": stderr.read().decode("utf-8", errors="replace"),
            "exit_status": exit_status,
        }


def build_hadoop_command(dataset: str, output_dir: str, reducers: int, top_n: int) -> str:
    job1_dir = f"{JOB_OUTPUT_BASE}/step1_{Path(output_dir).name}"
    quoted_jar = shlex.quote(HADOOP_JAR_PATH)
    quoted_dataset = shlex.quote(dataset)
    quoted_job1 = shlex.quote(job1_dir)
    quoted_output = shlex.quote(output_dir)
    return (
        f"/opt/hadoop/bin/hadoop jar -D mapreduce.job.reduces={reducers} "
        f"{quoted_jar} {HADOOP_MAIN_CLASS} {quoted_dataset} {quoted_job1} {quoted_output} {top_n}"
    )


def build_spark_command(dataset: str, output_dir: str, reducers: int, top_n: int, output_format: str, single_file: bool, partition_by_rating: bool) -> str:
    quoted_script = shlex.quote(SPARK_SCRIPT_PATH)
    quoted_dataset = shlex.quote(dataset)
    quoted_output = shlex.quote(output_dir)
    flags = [f"--input {quoted_dataset}", f"--output {quoted_output}", f"--top-n {top_n}", f"--output-format {output_format}", f"--use-explicit-schema", f"--shuffle-partitions {reducers}"]
    if single_file:
        flags.append("--single-file")
    if partition_by_rating:
        flags.append("--partition-by-rating")

    return f"/opt/spark/bin/spark-submit --master yarn --conf spark.sql.shuffle.partitions={reducers} {quoted_script} {' '.join(flags)}"


def format_log_path(job_id: str) -> str:
    return f"{JOB_LOG_BASE}/{job_id}.log"


def get_output_success_path(output_dir: str) -> str:
    return f"{output_dir}/_SUCCESS"


def format_hdfs_test_command(path: str) -> str:
    return f"/opt/hadoop/bin/hadoop fs -test -e {shlex.quote(path)} && echo exists || echo missing"


@app.post("/api/jobs/submit", response_model=JobResponse)
def submit_job(request: JobRequest):
    job_id = generate_job_id(request.job_type)
    output_dir = f"{JOB_OUTPUT_BASE}/{job_id}"
    log_path = format_log_path(job_id)

    if request.job_type == "hadoop":
        command = build_hadoop_command(request.dataset, output_dir, request.reducers, request.top_n)
    else:
        command = build_spark_command(
            request.dataset,
            output_dir,
            request.reducers,
            request.top_n,
            request.output_format,
            request.single_file,
            request.partition_by_rating,
        )

    background_command = f"mkdir -p {shlex.quote(JOB_LOG_BASE)} && nohup {command} > {shlex.quote(log_path)} 2>&1 &"

    try:
        result = run_remote_command(background_command)
        if result["exit_status"] != 0:
            raise RuntimeError(result["stderr"].strip() or "Failed to start remote job")

        now = datetime.datetime.utcnow().isoformat() + "Z"
        state = load_job_state()
        state[job_id] = {
            "job_type": request.job_type,
            "dataset": request.dataset,
            "reducers": request.reducers,
            "top_n": request.top_n,
            "output_format": request.output_format,
            "single_file": request.single_file,
            "partition_by_rating": request.partition_by_rating,
            "output_path": output_dir,
            "log_path": log_path,
            "command": command,
            "status": "submitted",
            "created_at": now,
            "started_at": now,
            "completed_at": None,
            "duration_seconds": None,
            "updated_at": now,
        }
        save_job_state(state)

        return JobResponse(
            job_id=job_id,
            status="submitted",
            output_path=output_dir,
            command=command,
            message="Job submitted successfully. Use /api/jobs/{job_id} or /api/jobs/results to check status and output.",
        )
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/jobs/{job_id}", response_model=JobStatusResponse)
def get_job(job_id: str):
    state = load_job_state()
    metadata = state.get(job_id)
    if metadata is None:
        raise HTTPException(status_code=404, detail="Job not found")

    try:
        status = metadata.get("status", "submitted")
        hdfs_test_command = format_hdfs_test_command(get_output_success_path(metadata["output_path"]))
        check = run_remote_command(hdfs_test_command)
        if check["stdout"].strip() == "exists":
            status = "completed"
        elif check["stdout"].strip() == "missing":
            status = "running"

        if status == "completed" and metadata.get("completed_at") is None:
            now = datetime.datetime.utcnow()
            started = parse_iso_timestamp(metadata.get("started_at") or metadata["created_at"])
            metadata["completed_at"] = now.isoformat() + "Z"
            metadata["duration_seconds"] = (now - started).total_seconds()

        if status == "running" and metadata.get("started_at") is not None:
            started = parse_iso_timestamp(metadata["started_at"])
            metadata["duration_seconds"] = (datetime.datetime.utcnow() - started).total_seconds()

        metadata["status"] = status
        metadata["updated_at"] = datetime.datetime.utcnow().isoformat() + "Z"
        save_job_state(state)
    except Exception:
        status = metadata.get("status", "submitted")

    return JobStatusResponse(
        job_id=job_id,
        status=status,
        job_type=metadata["job_type"],
        dataset=metadata["dataset"],
        reducers=metadata["reducers"],
        top_n=metadata["top_n"],
        output_path=metadata["output_path"],
        log_path=metadata["log_path"],
        command=metadata["command"],
        created_at=metadata["created_at"],
        started_at=metadata.get("started_at"),
        completed_at=metadata.get("completed_at"),
        duration_seconds=metadata.get("duration_seconds"),
        updated_at=metadata["updated_at"],
    )


@app.get("/api/jobs/results")
def get_results(job_id: str = Query(..., description="Job ID assigned at submission")):
    state = load_job_state()
    metadata = state.get(job_id)
    if metadata is None:
        raise HTTPException(status_code=404, detail="Job not found")

    output_dir = metadata["output_path"]
    command = f"/opt/hadoop/bin/hadoop fs -cat {shlex.quote(output_dir)}/part-* | head -n 200"

    try:
        result = run_remote_command(command)
        if result["exit_status"] != 0 or not result["stdout"].strip():
            raise HTTPException(
                status_code=404,
                detail=(
                    "Results are not yet available. The job may still be running or failed."
                    + ("\n" + result["stderr"].strip() if result["stderr"].strip() else "")
                ),
            )

        return {
            "job_id": job_id,
            "status": "completed",
            "output_path": output_dir,
            "results_preview": result["stdout"].strip(),
        }
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))
