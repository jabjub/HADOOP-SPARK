import os
import sys
import time
from typing import Any, Dict

import requests

SERVER_URL = os.getenv("REST_SERVER_URL", "http://localhost:8000")


def print_response(label: str, payload: Dict[str, Any]) -> None:
    print(f"\n{label}")
    for key, value in payload.items():
        print(f"- {key}: {value}")


def submit_analytics_job() -> None:
    print("\n--- Submit a New Job ---")

    job_type = input("Enter job type (hadoop or spark): ").strip().lower()
    if job_type not in {"hadoop", "spark"}:
        print("Invalid choice. Please choose 'hadoop' or 'spark'.")
        return

    dataset = input("Enter HDFS dataset path (e.g., /user/hadoop/data/amazon_reviews_us_Automotive_v1_00.tsv): ").strip()
    if not dataset:
        print("Dataset path cannot be empty.")
        return

    reducers_input = input("Enter number of reducers / shuffle partitions [default 2]: ").strip()
    reducers = int(reducers_input) if reducers_input.isdigit() and int(reducers_input) > 0 else 2

    top_n_input = input("Enter Top N words per rating [default 10]: ").strip()
    top_n = int(top_n_input) if top_n_input.isdigit() and int(top_n_input) > 0 else 10

    output_format = "csv"
    if job_type == "spark":
        output_format_input = input("Output format for Spark results (csv/parquet) [default csv]: ").strip().lower()
        if output_format_input in {"csv", "parquet"}:
            output_format = output_format_input

    single_file = False
    if job_type == "spark":
        single_file = input("Write Spark output to a single file? (y/N): ").strip().lower() == "y"

    partition_by_rating = False
    if job_type == "spark":
        partition_by_rating = input("Partition Spark output by star rating? (y/N): ").strip().lower() == "y"

    payload: Dict[str, Any] = {
        "job_type": job_type,
        "dataset": dataset,
        "reducers": reducers,
        "top_n": top_n,
        "output_format": output_format,
        "single_file": single_file,
        "partition_by_rating": partition_by_rating,
    }

    try:
        response = requests.post(f"{SERVER_URL}/api/jobs/submit", json=payload, timeout=15)
        response.raise_for_status()
        response_data = response.json()
        print_response("✅ Job submitted successfully:", response_data)
    except requests.exceptions.RequestException as exc:
        print(f"\n❌ Request failed: {exc}")


def get_job_status() -> None:
    print("\n--- Check Job Status ---")
    job_id = input("Enter Job ID: ").strip()
    if not job_id:
        print("Job ID cannot be empty.")
        return

    try:
        response = requests.get(f"{SERVER_URL}/api/jobs/{job_id}", timeout=15)
        response.raise_for_status()
        response_data = response.json()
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
        response = requests.get(f"{SERVER_URL}/api/jobs/results", params={"job_id": job_id}, timeout=15)
        response.raise_for_status()
        response_data = response.json()
        print_response(f"✅ Results for {job_id}:", response_data)
    except requests.exceptions.RequestException as exc:
        print(f"\n❌ Request failed: {exc}")


def main() -> None:
    while True:
        print("\n" + "=" * 45)
        print(" ☁️ Cloud Computing Analytics REST Client ☁️")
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
