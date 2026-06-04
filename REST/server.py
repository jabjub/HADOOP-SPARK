import datetime
import json
import os
import secrets
import shlex
import csv
import re
import subprocess
from threading import Lock
from typing import Any, Dict, List, Optional
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Body
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field, validator

app = FastAPI(
    title="Cloud Computing Analytics API",
    description="REST API for submitting and tracking Hadoop and Spark jobs on a remote cluster.",
)

_JOB_STATE_LOCK = Lock()

@app.get("/api/health")
def health_check():
    return {"status": "ok", "service": "Cloud Computing Analytics API"}


def require_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


HADOOP_JAR_PATH = os.getenv("REST_HADOOP_JAR_PATH", "/home/hadoop/Interstellar_Project/HADOOP/target/distributed-nlp-analyzer-1.0-SNAPSHOT.jar")
HADOOP_MAIN_CLASS = os.getenv("REST_HADOOP_MAIN_CLASS", "it.unipi.hadoop.nlp.ChainedJobDriver")
SPARK_SCRIPT_PATH = os.getenv("REST_SPARK_SCRIPT_PATH", "/home/hadoop/Interstellar_Project/Spark/amazon_reviews_top_words.py")
JOB_OUTPUT_BASE = os.getenv("REST_JOB_OUTPUT_BASE", "/user/hadoop/rest_job_outputs")
JOB_LOG_BASE = os.getenv("REST_JOB_LOG_BASE", "/home/hadoop/rest_job_logs")
JOB_STATE_FILE = os.getenv("REST_JOB_STATE_FILE", "job_state.json")
BENCH_SCRIPT_DIR = Path(os.getenv(
    "REST_BENCH_DIR",
    "/home/hadoop/Interstellar_Project/REST/bench",
))
_BENCH_STATE: Dict[str, Dict] = {}

DEFAULT_DATASET_PATH = os.getenv(
    "REST_DEFAULT_DATASET",
    "/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.parquet", # <-- Changed to .parquet
)

class JobRequest(BaseModel):
    job_type: str = Field(..., description="Choose 'hadoop' or 'spark'")
    dataset: str = Field(
        DEFAULT_DATASET_PATH,
        description="HDFS input path for the dataset",
    )
    reducers: int = Field(1, gt=0, description="Number of reduce tasks or shuffle partitions")
    top_n: int = Field(10, gt=0, le=100, description="Top N words per category")
    output_format: Optional[str] = Field("csv", description="Output format for Spark results (csv or parquet)")
    single_file: bool = Field(False, description="Write Spark results as a single file")
    partition_by_rating: bool = Field(False, description="Partition Spark results by rating")
    use_explicit_schema: bool = Field(False, description="Use explicit Spark schema for TSV input")
    filter_ratings: Optional[str] = Field(None, description="Comma-separated list of ratings (e.g., '1,5')")

    # ── Spark YARN resource allocation ─────────────────────────────────────
    # Without these, YARN applies bare-minimum defaults (typically 1 executor,
    # 1 vCore, 1 GB) which causes Spark to run far slower than Hadoop.
    num_executors: Optional[int] = Field(
        None, gt=0,
        description="YARN executor count (e.g. 6). Unset = YARN default / dynamic allocation.",
    )
    executor_memory: Optional[str] = Field(
        None,
        description="JVM heap per executor, e.g. '2g' or '512m'. Unset = YARN default (often 1g).",
    )
    executor_cores: Optional[int] = Field(
        None, gt=0, le=16,
        description="vCores per executor (e.g. 2). Unset = YARN default (often 1).",
    )
    driver_memory: Optional[str] = Field(
        None,
        description="Driver JVM heap (e.g. '1g'). Caps memory on NameNode in client deploy mode.",
    )
    driver_cores: Optional[int] = Field(
        None, gt=0, le=8,
        description="Driver vCore limit (e.g. 2). Prevents driver from starving the NameNode in client mode.",
    )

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

    @validator("executor_memory", "driver_memory", pre=True)
    def valid_memory_string(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return value
        v = value.strip().lower()
        if not re.fullmatch(r"\d+[gmk]", v):
            raise ValueError("Memory must be a positive integer followed by g/m/k, e.g. '2g', '512m'")
        return v

class BenchmarkRequest(BaseModel):
    """Resource parameters for the Golden Benchmark Suite (Phase 2 optimal defaults)."""
    num_executors:   Optional[int] = Field(None, gt=0)
    executor_memory: Optional[str] = Field(None)
    executor_cores:  Optional[int] = Field(None, gt=0, le=16)
    driver_memory:   Optional[str] = Field(None)
    driver_cores:    Optional[int] = Field(None, gt=0, le=8)

    @validator("executor_memory", "driver_memory", pre=True)
    def valid_memory_string(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        if not re.fullmatch(r"\d+[gmk]", v.strip().lower()):
            raise ValueError("Memory must be a positive integer followed by g/m/k")
        return v.strip().lower()


class JobResponse(BaseModel):
    job_id: str
    status: str
    output_path: str
    command: str
    message: Optional[str] = None


class JobResultRow(BaseModel):
    star_rating: int
    word: str
    count: int

class JobStatusResponse(BaseModel):
    job_id: str
    status: str
    job_type: str
    dataset: str
    reducers: int
    top_n: int
    output_path: str
    output_format: Optional[str]
    single_file: Optional[bool]
    partition_by_rating: Optional[bool]
    log_path: str
    command: str
    created_at: str
    started_at: Optional[str] = None
    completed_at: Optional[str] = None
    duration_seconds: Optional[float] = None
    updated_at: str
    preview: Optional[str] = None


class JobResultResponse(BaseModel):
    job_id: str
    status: str
    output_path: str
    job_type: str
    output_format: Optional[str]
    top_n: int
    reducers: int
    results: List[JobResultRow]
    execution_stats: Dict[str, Optional[Any]]
    preview: Optional[str] = None


def parse_iso_timestamp(value: str) -> datetime.datetime:
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    return datetime.datetime.fromisoformat(value)


def load_job_state() -> Dict[str, Dict]:
    with _JOB_STATE_LOCK:
        if not os.path.exists(JOB_STATE_FILE):
            return {}

        try:
            with open(JOB_STATE_FILE, "r", encoding="utf-8") as descriptor:
                return json.load(descriptor)
        except (json.JSONDecodeError, OSError):
            return {}


def save_job_state(state: Dict[str, Dict]) -> None:
    with _JOB_STATE_LOCK:
        temp_file = f"{JOB_STATE_FILE}.tmp"
        with open(temp_file, "w", encoding="utf-8") as descriptor:
            json.dump(state, descriptor, indent=2)
        os.replace(temp_file, JOB_STATE_FILE)


def generate_job_id(job_type: str) -> str:
    timestamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d%H%M%S")
    suffix = secrets.token_hex(3)
    return f"{job_type}_{timestamp}_{suffix}"


def run_command(command: str, is_background: bool = False) -> Dict[str, str]:
    """Execute a command locally on the master node."""
    try:
        if is_background:
            # Run in background using nohup through shell
            subprocess.Popen(
                command,
                shell=True,
                start_new_session=True,
            )
            return {
                "stdout": "Background job started",
                "stderr": "",
                "exit_status": 0,
            }
        else:
            # Run synchronously and capture output
            result = subprocess.run(
                command,
                shell=True,
                capture_output=True,
                text=True,
                timeout=300,
            )
            return {
                "stdout": result.stdout,
                "stderr": result.stderr,
                "exit_status": result.returncode,
            }
    except subprocess.TimeoutExpired:
        return {
            "stdout": "",
            "stderr": "Command execution timed out",
            "exit_status": 124,
        }
    except Exception as exc:
        return {
            "stdout": "",
            "stderr": str(exc),
            "exit_status": 1,
        }


def build_hadoop_command(dataset: str, output_dir: str, reducers: int, top_n: int) -> str:
    job1_dir = f"{JOB_OUTPUT_BASE}/step1_{Path(output_dir).name}"
    quoted_jar = shlex.quote(HADOOP_JAR_PATH)
    quoted_dataset = shlex.quote(dataset)
    quoted_job1 = shlex.quote(job1_dir)
    quoted_output = shlex.quote(output_dir)
    return (
        f"/opt/hadoop/bin/hadoop jar {quoted_jar} {HADOOP_MAIN_CLASS} "
        f"-D mapreduce.job.reduces={reducers} {quoted_dataset} {quoted_job1} {quoted_output} {top_n}"
    )


def build_spark_command(
    dataset: str,
    output_dir: str,
    reducers: int,
    top_n: int,
    output_format: str,
    single_file: bool,
    partition_by_rating: bool,
    use_explicit_schema: bool,
    filter_ratings: Optional[str],
    num_executors: Optional[int] = None,
    executor_memory: Optional[str] = None,
    executor_cores: Optional[int] = None,
    driver_memory: Optional[str] = None,
    driver_cores: Optional[int] = None,
) -> str:
    quoted_script = shlex.quote(SPARK_SCRIPT_PATH)
    quoted_dataset = shlex.quote(dataset)
    quoted_output = shlex.quote(output_dir)

    # ── YARN resource allocation (prevents bare-minimum default starvation) ─
    resource_flags: List[str] = []
    if num_executors is not None:
        resource_flags.append(f"--num-executors {num_executors}")
    if executor_memory:
        resource_flags.append(f"--executor-memory {shlex.quote(executor_memory)}")
    if executor_cores is not None:
        resource_flags.append(f"--executor-cores {executor_cores}")
    if driver_memory:
        resource_flags.append(f"--driver-memory {shlex.quote(driver_memory)}")

    # ── Spark configuration flags ──────────────────────────────────────────
    # AQE: allows runtime coalescing of small shuffle partitions.
    # driver.cores: prevents the driver from monopolising all NameNode vCores
    #               during the GroupBy shuffle when running in client mode.
    conf_flags: List[str] = [
        f"--conf spark.sql.shuffle.partitions={reducers}",
        "--conf spark.sql.adaptive.enabled=true",
        # coalescePartitions must stay OFF: after groupBy aggregation the word-count
        # data is tiny (~5 MB). With coalesce ON, AQE merges all shuffle partitions
        # into 1, so the Window ranking runs as a single task on 1 executor while
        # the rest sit idle — turning a 5-way parallel sort into a serial one.
        "--conf spark.sql.adaptive.coalescePartitions.enabled=false",
    ]
    if num_executors is not None:
        conf_flags.append("--conf spark.dynamicAllocation.enabled=false")
    if driver_cores is not None:
        conf_flags.append(f"--conf spark.driver.cores={driver_cores}")

    # ── Application-level flags (passed to the Python script) ─────────────
    app_flags: List[str] = [
        f"--input {quoted_dataset}",
        f"--output {quoted_output}",
        f"--top-n {top_n}",
        f"--output-format {output_format}",
    ]
    if use_explicit_schema:
        app_flags.append("--use-explicit-schema")
    if single_file:
        app_flags.append("--single-file")
    if partition_by_rating:
        app_flags.append("--partition-by-rating")
    if filter_ratings:
        app_flags.append(f"--ratings {shlex.quote(filter_ratings)}")

    parts = ["/opt/spark/bin/spark-submit", "--master yarn"]
    parts.extend(resource_flags)
    parts.extend(conf_flags)
    parts.append(quoted_script)
    parts.extend(app_flags)
    return " ".join(parts)


def format_log_path(job_id: str) -> str:
    return f"{JOB_LOG_BASE}/{job_id}.log"


def get_output_success_path(output_dir: str) -> str:
    return f"{output_dir}/_SUCCESS"


def format_hdfs_test_command(path: str) -> str:
    return f"/opt/hadoop/bin/hadoop fs -test -e {shlex.quote(path)} && echo exists || echo missing"


def build_log_error_check_command(log_path: str) -> str:
    quoted_log = shlex.quote(log_path)
    return (
        f"if [ -f {quoted_log} ]; then "
        f"grep -E '^(ERROR|Exception|FATAL|Failed)' {quoted_log} | tail -n 5; "
        "fi"
    )


def build_spark_preview_command(output_path: str, job_id: str) -> str:
    script_path = f"/tmp/rest_preview_{job_id}.py"
    script = (
        "from pyspark.sql import SparkSession\n"
        "spark = SparkSession.builder.master('yarn').appName('InterstellarResultPreview').getOrCreate()\n"
        f"df = spark.read.parquet({json.dumps(output_path)})\n"
        "if 'rank' in df.columns:\n"
        "    df = df.orderBy('star_rating','rank')\n"
        "else:\n"
        "    df = df.orderBy('star_rating')\n"
        "for row in df.limit(200).collect():\n"
        "    values = []\n"
        "    for col_name in ['star_rating','word','word_count','rank']:\n"
        "        if col_name in df.columns:\n"
        "            value = getattr(row, col_name)\n"
        "            values.append('' if value is None else str(value))\n"
        "    print(','.join(values))\n"
        "spark.stop()\n"
    )
    return (
        f"cat > {shlex.quote(script_path)} <<'PY'\n{script}PY\n"
        f"/opt/spark/bin/spark-submit --master yarn --conf spark.submit.deployMode=client {shlex.quote(script_path)}; "
        f"rm -f {shlex.quote(script_path)}"
    )


def build_result_fetch_command(metadata: Dict[str, object]) -> str:
    output_dir = metadata["output_path"]
    if metadata["job_type"] == "spark" and metadata.get("output_format") == "parquet":
        return build_spark_preview_command(output_dir, metadata["job_id"])

    quoted_output = shlex.quote(output_dir)
    if metadata.get("partition_by_rating"):
        # Partitioned: data is in rating subdirectories; skip the subdir level and cat all files
        cat_glob = f"{quoted_output}/*/*"
    else:
        # Flat: cat every file in the output dir (part-r-*, part-*.csv, *.c000, etc.)
        cat_glob = f"{quoted_output}/*"
    return f"/opt/hadoop/bin/hadoop fs -cat {cat_glob} 2>/dev/null | head -n 500"


def parse_result_line(line: str, metadata: Dict[str, object]) -> Optional[Dict[str, object]]:
    line = line.strip()
    if not line:
        return None
    
    if line.lstrip().lower().startswith("star_rating") or line.lstrip().lower().startswith("word"):
        return None

    # Handle both CSV (comma) and standard TSV/text (tab)
    if "," in line and "\t" not in line:
        try:
            parts = next(csv.reader([line]))
        except Exception:
            parts = line.split(",") 
    else:
        parts = line.split("\t")
        
    parts = [part.strip() for part in parts if part.strip()]
    if len(parts) < 2:
        return None

    try:
        # Scenario A: Output includes Star Rating (rating, word, count[, rank])
        # Hadoop TSV = 3 cols (rating, word, count); Spark CSV = 4 cols (+ rank)
        if len(parts) >= 3 and parts[0].isdigit():
            rating = int(parts[0])
            word = parts[1]
            count = int(parts[2])
            
        # Scenario B: Output is just word, count, rank (no star rating due to partitioning)
        elif not parts[0].isdigit():
            rating = 0  # Default or placeholder since it's missing
            word = parts[0]
            count = int(parts[1])
            
        # Fallback for unexpected formats
        else:
             return None
             
    except ValueError:
        return None

    return {
        "star_rating": rating,
        "word": word,
        "count": count,
    }


def parse_results(raw: str, metadata: Dict[str, object]) -> List[Dict[str, object]]:
    rows = []
    for line in raw.splitlines():
        item = parse_result_line(line, metadata)
        if item is not None:
            rows.append(item)
    return rows


@app.post("/api/jobs", response_model=JobResponse)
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
            request.use_explicit_schema,
            request.filter_ratings,
            num_executors=request.num_executors,
            executor_memory=request.executor_memory,
            executor_cores=request.executor_cores,
            driver_memory=request.driver_memory,
            driver_cores=request.driver_cores,
        )

    
    background_command = f"mkdir -p {shlex.quote(JOB_LOG_BASE)} && nohup {command} > {shlex.quote(log_path)} 2>&1 </dev/null &"

    try:
        result = run_command(background_command, is_background=True)
        if result["exit_status"] != 0:
            raise RuntimeError(result["stderr"].strip() or "Failed to start remote job")

        now = datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")
        state = load_job_state()
        state[job_id] = {
            "job_type": request.job_type,
            "dataset": request.dataset,
            "reducers": request.reducers,
            "top_n": request.top_n,
            "output_format": request.output_format,
            "single_file": request.single_file,
            "partition_by_rating": request.partition_by_rating,
            "num_executors": request.num_executors,
            "executor_memory": request.executor_memory,
            "executor_cores": request.executor_cores,
            "driver_memory": request.driver_memory,
            "driver_cores": request.driver_cores,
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
            message="Job submitted successfully. Use /api/jobs/{job_id} or /api/jobs/{job_id}/results to check status and output.",
        )
    except Exception as exc:
        import traceback
        error_msg = f"{type(exc).__name__}: {str(exc)}\n{traceback.format_exc()}"
        print(f"Error submitting job {job_id}: {error_msg}", flush=True)
        raise HTTPException(status_code=500, detail=f"Failed to submit job: {str(exc)}")


@app.post("/api/jobs/submit", include_in_schema=False, response_model=JobResponse)
def submit_job_legacy(request: JobRequest):
    return submit_job(request)


@app.get("/api/jobs/{job_id}", response_model=JobStatusResponse)
def get_job(job_id: str):
    state = load_job_state()
    metadata = state.get(job_id)
    if metadata is None:
        raise HTTPException(status_code=404, detail="Job not found")

    try:
        status = metadata.get("status", "submitted")
        hdfs_test_command = format_hdfs_test_command(get_output_success_path(metadata["output_path"]))
        check = run_command(hdfs_test_command)
        if check["stdout"].strip() == "exists":
            status = "completed"
        elif check["stdout"].strip() == "missing":
            status = "running"

            elapsed_seconds = (datetime.datetime.now(datetime.timezone.utc) - parse_iso_timestamp(metadata.get("created_at", metadata["created_at"]))).total_seconds()
            if elapsed_seconds > 30:
                error_check = build_log_error_check_command(metadata["log_path"])
                error_result = run_command(error_check)
                if error_result["stdout"].strip():
                    status = "failed"

        if status == "completed" and metadata.get("completed_at") is None:
            now = datetime.datetime.now(datetime.timezone.utc)
            started = parse_iso_timestamp(metadata.get("started_at") or metadata["created_at"])
            metadata["completed_at"] = now.isoformat().replace("+00:00", "Z")
            metadata["duration_seconds"] = (now - started).total_seconds()

        if status == "running" and metadata.get("started_at") is not None:
            started = parse_iso_timestamp(metadata["started_at"])
            metadata["duration_seconds"] = (datetime.datetime.now(datetime.timezone.utc) - started).total_seconds()

        metadata["status"] = status
        metadata["updated_at"] = datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")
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
        output_format=metadata.get("output_format"),
        single_file=metadata.get("single_file"),
        partition_by_rating=metadata.get("partition_by_rating"),
        log_path=metadata["log_path"],
        command=metadata["command"],
        created_at=metadata["created_at"],
        started_at=metadata.get("started_at"),
        completed_at=metadata.get("completed_at"),
        duration_seconds=metadata.get("duration_seconds"),
        updated_at=metadata["updated_at"],
    )


@app.get("/api/jobs/status/{job_id}", response_model=JobStatusResponse, include_in_schema=True)
def get_job_status_alias(job_id: str):
    return get_job(job_id)


@app.get("/api/jobs/{job_id}/results", response_model=JobResultResponse)
def get_job_results(job_id: str):
    state = load_job_state()
    metadata = state.get(job_id)
    if metadata is None:
        raise HTTPException(status_code=404, detail="Job not found")

    output_dir = metadata["output_path"]
    command = build_result_fetch_command({**metadata, "job_id": job_id})

    try:
        result = run_command(command)
        if result["exit_status"] != 0 or not result["stdout"].strip():
            raise HTTPException(
                status_code=404,
                detail=(
                    "Results are not yet available. The job may still be running or failed."
                    + ("\n" + result["stderr"].strip() if result["stderr"].strip() else "")
                ),
            )

        parsed_results = parse_results(result["stdout"], {**metadata, "job_id": job_id})
        return JobResultResponse(
            job_id=job_id,
            status="completed",
            output_path=output_dir,
            job_type=metadata["job_type"],
            output_format=metadata.get("output_format"),
            top_n=metadata["top_n"],
            reducers=metadata["reducers"],
            results=parsed_results,
            execution_stats={
                "log_path": metadata["log_path"],
                "command": metadata["command"],
                "created_at": metadata["created_at"],
                "updated_at": metadata["updated_at"],
                "completed_at": metadata.get("completed_at"),
                "duration_seconds": metadata.get("duration_seconds"),
            },
            preview=result["stdout"].strip().splitlines()[:20] and "\n".join(result["stdout"].strip().splitlines()[:20]) or None,
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/jobs/results/{job_id}", response_model=JobResultResponse, include_in_schema=True)
def get_job_results_alias(job_id: str):
    return get_job_results(job_id)


@app.get("/api/jobs/results", include_in_schema=False)
def get_results_legacy(job_id: str = Query(..., description="Job ID assigned at submission")):
    return get_job_results(job_id)


# ── Golden Benchmark Suite (server-side orchestration) ────────────────────────

@app.post("/api/benchmark/golden")
def start_golden_benchmark(request: BenchmarkRequest = Body(BenchmarkRequest())):
    """
    Launch the three-scenario A/B/C benchmark entirely on the server.
    Returns a benchmark_id; poll GET /api/benchmark/{id} for status.
    When status == 'completed', download the dashboard PNG from
    GET /api/benchmark/{id}/dashboard.
    """
    bench_id = (
        "bench_"
        + datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d_%H%M%S")
        + "_"
        + secrets.token_hex(3)
    )

    results_dir  = BENCH_SCRIPT_DIR / "benchmark_results" / bench_id
    summary_json = results_dir / "benchmark_summary.json"
    dashboard_png = results_dir / "dashboard.png"
    log_path     = results_dir / "benchmark.log"

    run_bench = BENCH_SCRIPT_DIR / "run_benchmarks.py"
    plot_dash  = BENCH_SCRIPT_DIR / "plot_dashboard.py"

    if not run_bench.exists() or not plot_dash.exists():
        raise HTTPException(
            status_code=500,
            detail=f"Benchmark scripts not found in {BENCH_SCRIPT_DIR}. "
                   f"Set REST_BENCH_DIR env var to the correct path.",
        )

    try:
        results_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise HTTPException(status_code=500, detail=f"Cannot create results dir: {exc}")

    # Phase 2 defaults when client does not override
    num_exec  = request.num_executors   if request.num_executors   is not None else 5
    exec_mem  = request.executor_memory if request.executor_memory is not None else "1536m"
    exec_cor  = request.executor_cores  if request.executor_cores  is not None else 1
    drv_mem   = request.driver_memory   if request.driver_memory   is not None else "1g"
    drv_cor   = request.driver_cores    if request.driver_cores    is not None else 1

    # TSV path for Hadoop (MapReduce cannot read Parquet).
    _tsv = DEFAULT_DATASET_PATH.replace(".parquet", ".tsv")
    bench_cmd = [
        "python3", str(run_bench),
        "--server",          "http://localhost:8000",
        "--reducers",        "10",
        "--top-n",           "10",
        "--num-executors",   str(num_exec),
        "--executor-memory", exec_mem,
        "--executor-cores",  str(exec_cor),
        "--driver-memory",   drv_mem,
        "--driver-cores",    str(drv_cor),
        "--dataset",         DEFAULT_DATASET_PATH,  # Parquet for Spark
        "--hadoop-dataset",  _tsv,                  # TSV for Hadoop
        "--output-dir",      str(results_dir),
    ]
    plot_cmd = [
        "python3", str(plot_dash),
        str(summary_json),
        "--out", str(dashboard_png),
    ]

    # Chain: run benchmarks, then generate plot.  All output → log file.
    full_cmd = (
        " ".join(shlex.quote(p) for p in bench_cmd)
        + " && "
        + " ".join(shlex.quote(p) for p in plot_cmd)
    )

    try:
        with open(log_path, "w") as logf:
            proc = subprocess.Popen(
                full_cmd, shell=True,
                stdout=logf, stderr=subprocess.STDOUT,
                start_new_session=True,
            )
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to start benchmark: {exc}")

    _BENCH_STATE[bench_id] = {
        "benchmark_id": bench_id,
        "pid":           proc.pid,
        "results_dir":   str(results_dir),
        "summary_path":  str(summary_json),
        "dashboard_path": str(dashboard_png),
        "log_path":      str(log_path),
        "created_at":    datetime.datetime.now(datetime.timezone.utc).isoformat(),
    }

    return {
        "benchmark_id": bench_id,
        "status":       "running",
        "message": (
            "Golden Benchmark Suite started (scenarios A, B, C). "
            "Poll GET /api/benchmark/{benchmark_id} for progress. "
            "Download the PNG via GET /api/benchmark/{benchmark_id}/dashboard "
            "once status == 'completed'."
        ),
    }


@app.get("/api/benchmark/{bench_id}")
def get_benchmark_status(bench_id: str):
    """Poll the status of a running or completed Golden Benchmark Suite."""
    state = _BENCH_STATE.get(bench_id)
    if state is None:
        raise HTTPException(status_code=404, detail="Benchmark not found")

    dashboard_path = Path(state["dashboard_path"])
    summary_path   = Path(state["summary_path"])
    pid            = state.get("pid")

    is_running = False
    if pid:
        try:
            os.kill(pid, 0)
            is_running = True
        except (ProcessLookupError, PermissionError, OSError):
            pass

    if dashboard_path.exists():
        status = "completed"
    elif is_running:
        status = "plotting" if summary_path.exists() else "benchmarking"
    else:
        status = "plot_failed" if summary_path.exists() else "failed"

    return {
        "benchmark_id": bench_id,
        "status":       status,
        "has_summary":  summary_path.exists(),
        "has_dashboard": dashboard_path.exists(),
        "created_at":   state["created_at"],
        "log_path":     state["log_path"],
    }


@app.get("/api/benchmark/{bench_id}/dashboard")
def get_benchmark_dashboard(bench_id: str):
    """Download the dashboard PNG once the benchmark is complete."""
    state = _BENCH_STATE.get(bench_id)
    if state is None:
        raise HTTPException(status_code=404, detail="Benchmark not found")

    dashboard_path = Path(state["dashboard_path"])
    if not dashboard_path.exists():
        raise HTTPException(
            status_code=404,
            detail="Dashboard not yet generated. Check GET /api/benchmark/{benchmark_id} for status.",
        )

    return FileResponse(
        str(dashboard_path),
        media_type="image/png",
        filename="dashboard.png",
    )