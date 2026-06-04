#!/usr/bin/env python3
"""
Interactive terminal client for the Interstellar Project REST API.
Run this on your local workstation; configure REST_SERVER_URL in the environment
or pass it when prompted.
"""
import json
import os
import sys
import requests

REST_SERVER_URL = os.getenv("REST_SERVER_URL", "http://localhost:8000")

MENU = """
Cloud Computing Analytics Client
Server: {server}

1) Submit a new job (Hadoop or Spark)
2) Check job status
3) Retrieve job results
4) Exit
"""


def prompt(prompt_text: str, default=None):
    if default is None:
        return input(f"{prompt_text}: ").strip()
    else:
        val = input(f"{prompt_text} [{default}]: ").strip()
        return val if val != "" else default


def submit_job():
    print("\nSubmit a new job")
    job_type = prompt("Job type ('spark' or 'hadoop')", "spark").lower()
    if job_type not in {"spark", "hadoop"}:
        print("Invalid job type")
        return

    dataset = prompt("HDFS dataset path", "/user/hadoop/amazon_reviews/amazon_reviews_us_Automotive_v1_00.tsv")
    reducers = int(prompt("Reducers / shuffle partitions", "2"))
    top_n = int(prompt("Top N words", "10"))

    payload = {
        "job_type": job_type,
        "dataset": dataset,
        "reducers": reducers,
        "top_n": top_n,
    }

    if job_type == "spark":
        output_format = prompt("Output format ('csv' or 'parquet')", "csv")
        single_file = prompt("Single file output? (y/N)", "N").lower().startswith("y")
        partition_by_rating = prompt("Partition by rating? (y/N)", "N").lower().startswith("y")
        use_explicit_schema = prompt("Use explicit schema? (y/N)", "N").lower().startswith("y")
        filter_ratings = prompt("Ratings filter (e.g. '1,2' or 'all')", "all")

        payload.update({
            "output_format": output_format,
            "single_file": single_file,
            "partition_by_rating": partition_by_rating,
            "use_explicit_schema": use_explicit_schema,
            "filter_ratings": None if filter_ratings in ("", "all") else filter_ratings,
        })

    url = f"{REST_SERVER_URL.rstrip('/')}/api/jobs"
    try:
        r = requests.post(url, json=payload, timeout=10)
        r.raise_for_status()
        data = r.json()
        print("\nJob submitted:")
        print(json.dumps(data, indent=2))
    except Exception as exc:
        print("Failed to submit job:", exc)


def check_status():
    job_id = prompt("Job ID to check")
    if not job_id:
        print("Job ID required")
        return
    url = f"{REST_SERVER_URL.rstrip('/')}/api/jobs/{job_id}"
    try:
        r = requests.get(url, timeout=10)
        r.raise_for_status()
        print(json.dumps(r.json(), indent=2))
    except Exception as exc:
        print("Failed to get status:", exc)


def get_results():
    job_id = prompt("Job ID to fetch results for")
    if not job_id:
        print("Job ID required")
        return
    url = f"{REST_SERVER_URL.rstrip('/')}/api/jobs/{job_id}/results"
    try:
        r = requests.get(url, timeout=20)
        r.raise_for_status()
        resp = r.json()
        print(f"\nResults (top {resp.get('top_n')}):\n")
        for row in resp.get("results", [])[:50]:
            print(f"{row.get('star_rating')}: {row.get('word')} ({row.get('count')})")

        if resp.get("preview"):
            print("\nPreview:\n")
            print(resp.get("preview"))
    except Exception as exc:
        print("Failed to fetch results:", exc)


def main():
    print(MENU.format(server=REST_SERVER_URL))
    while True:
        choice = prompt("Select option", "4")
        if choice == "1":
            submit_job()
        elif choice == "2":
            check_status()
        elif choice == "3":
            get_results()
        elif choice == "4":
            print("Goodbye")
            sys.exit(0)
        else:
            print("Unknown option")


if __name__ == "__main__":
    main()
