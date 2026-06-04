#!/usr/bin/env python3
"""Terminal client for the Interstellar Project REST service."""

from __future__ import annotations

import os
import sys
import time
from typing import Any, Dict, Optional

import requests


SERVER_URL = os.getenv("REST_SERVER_URL", "http://10.1.1.5:8000")
DEFAULT_DATASET_PATH = os.getenv(
    "REST_DEFAULT_DATASET",
    "/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.tsv",
)


def print_response(label: str, payload: Dict[str, Any]) -> None:
    print(f"\n{label}")
    for key, value in payload.items():
        print(f"- {key}: {value}")


def _request_json(method: str, path: str, *, json_payload: Optional[Dict[str, Any]] = None, timeout: int = 30) -> Dict[str, Any]:
    response = requests.request(method, f"{SERVER_URL}{path}", json=json_payload, timeout=timeout)
    response.raise_for_status()
    return response.json()


def poll_job_until_completion(job_id: str, poll_interval: int = 5, timeout: Optional[int] = 3600) -> None:
    start = time.time()
    print(f"Polling job {job_id} every {poll_interval}s (timeout {timeout}s)...")

    while True:
        try:
            data = _request_json("GET", f"/api/jobs/{job_id}", timeout=30)
        except requests.exceptions.RequestException as exc:
            print(f"Error polling job status: {exc}; retrying in {poll_interval}s")
            if timeout and time.time() - start > timeout:
                print("Polling timed out.")
                return
            time.sleep(poll_interval)
            continue

        status = data.get("status")
        updated = data.get("updated_at")
        print(f"- {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} STATUS: {status} (updated_at={updated})")

        if status not in {"running", "submitted"}:
            try:
                results_data = _request_json("GET", f"/api/jobs/{job_id}/results", timeout=60)
                print_response(f"✅ Final results for {job_id}:", results_data)
            except requests.exceptions.RequestException as exc:
                print(f"Failed to fetch results: {exc}")
            return

        if timeout and time.time() - start > timeout:
            print("Polling timed out.")
            return

        time.sleep(poll_interval)


def submit_analytics_job() -> None:
    print("\n--- Submit a New Job ---")

    job_type = input("Enter job type (hadoop or spark): ").strip().lower()
    if job_type not in {"hadoop", "spark"}:
        print("Invalid choice. Please choose 'hadoop' or 'spark'.")
        return

    dataset = input("Enter HDFS dataset path (press Enter to use default): ").strip() or DEFAULT_DATASET_PATH
    if dataset == DEFAULT_DATASET_PATH:
        print(f"Using default dataset path: {dataset}")

    reducers_input = input("Enter number of reducers / shuffle partitions [default 2]: ").strip()
    reducers = int(reducers_input) if reducers_input.isdigit() and int(reducers_input) > 0 else 2

    top_n_input = input("Enter Top N words per rating [default 10]: ").strip()
    top_n = int(top_n_input) if top_n_input.isdigit() and int(top_n_input) > 0 else 10

    payload: Dict[str, Any] = {
        "job_type": job_type,
        "dataset": dataset,
        "reducers": reducers,
        "top_n": top_n,
        "output_format": "csv",
        "single_file": False,
        "partition_by_rating": False,
        "use_explicit_schema": False,
        "filter_ratings": None,
    }

    if job_type == "spark":
        output_format = input("Output format for Spark results (csv/parquet) [default csv]: ").strip().lower()
        if output_format in {"csv", "parquet"}:
            payload["output_format"] = output_format

        payload["single_file"] = input("Write Spark output to a single file? (y/N): ").strip().lower() == "y"
        payload["partition_by_rating"] = input("Partition Spark output by star rating? (y/N): ").strip().lower() == "y"
        payload["use_explicit_schema"] = input("Use explicit Spark TSV schema? (y/N): ").strip().lower() == "y"

        filter_input = input("Enter star ratings to filter by (e.g., '1,5' or press Enter for all): ").strip()
        if filter_input:
            payload["filter_ratings"] = filter_input

    try:
        response_data = _request_json("POST", "/api/jobs", json_payload=payload, timeout=60)
        print_response("✅ Job submitted successfully:", response_data)

        wait_choice = input("Wait for job to complete and fetch results? (y/N): ").strip().lower()
        if wait_choice == "y":
            job_id = response_data.get("job_id")
            if job_id:
                poll_job_until_completion(job_id)
            else:
                print("No job_id returned by server; cannot poll status.")
    except requests.exceptions.RequestException as exc:
        print(f"\n❌ Request failed: {exc}")


def get_job_status() -> None:
    print("\n--- Check Job Status ---")
    job_id = input("Enter Job ID: ").strip()
    if not job_id:
        print("Job ID cannot be empty.")
        return

    try:
        response_data = _request_json("GET", f"/api/jobs/{job_id}", timeout=30)
        print_response(f"✅ Job status for {job_id}:", response_data)
    except requests.exceptions.RequestException as exc:
        print(f"\n❌ Request failed: {exc}")


def check_results() -> None:
    print("\n--- Check Job Results ---")
    job_id = input("Enter Job ID: ").strip()
    if not job_id:
        print("Job ID cannot be empty.")
        return

    try:
        response_data = _request_json("GET", f"/api/jobs/{job_id}/results", timeout=30)
        print_response(f"✅ Results for {job_id}:", response_data)
    except requests.exceptions.RequestException as exc:
        print(f"\n❌ Request failed: {exc}")


def main() -> None:
    while True:
        print("\n" + "=" * 45)
        print(" Cloud Computing Analytics REST Client ")
        print("=" * 45)
        print("1. Submit a new Hadoop/Spark job")
        print("2. Check job status")
        print("3. Retrieve job results")
        print("4. Exit")

        choice = input("\nChoose an option (1-4): ").strip()
        if choice == "1":
            submit_analytics_job()
        elif choice == "2":
            get_job_status()
        elif choice == "3":
            check_results()
        elif choice == "4":
            print("Exiting. Goodbye!")
            sys.exit(0)
        else:
            print("Invalid choice. Please select 1, 2, 3 or 4.")

        time.sleep(1)


if __name__ == "__main__":
    main()
