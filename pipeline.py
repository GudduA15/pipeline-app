import os
import datetime
from acceldata_sdk import AcceldataClient
import requests
import argparse

# ---------------- CONFIG ----------------
AUTOSYS_API_BASE = os.getenv("AUTOSYS_API_BASE")
AUTOSYS_API_TOKEN = os.getenv("AUTOSYS_API_TOKEN")
ACCELDATA_TOKEN = os.getenv("ACCELDATA_TOKEN")
ACCELDATA_URL = os.getenv("ACCELDATA_URL")

JOBS_CONFIG = [
    {"name": "JobA", "stage": 1, "schedule": "daily", "deps": []},
    {"name": "JobB", "stage": 2, "schedule": "daily", "deps": ["JobA"]},
    {"name": "JobC", "stage": 2, "schedule": "weekly", "deps": ["JobA"]},
    {"name": "JobD", "stage": 3, "schedule": "monthly", "deps": ["JobB"]},
]

# -----------------------------------------

def get_autosys_job_status(job_name):
    """Fetch today's execution status from AutoSys API."""
    resp = requests.get(
        f"{AUTOSYS_API_BASE}/jobs/{job_name}/runs?date={datetime.date.today()}",
        headers={"Authorization": f"Bearer {AUTOSYS_API_TOKEN}"}
    )
    resp.raise_for_status()
    data = resp.json()

    if not data["runs"]:
        return None  # not run today
    return data["runs"][0]["status"]

def get_last_run_date(job_name):
    """Fetch last execution date from AutoSys."""
    resp = requests.get(
        f"{AUTOSYS_API_BASE}/jobs/{job_name}/runs?limit=1",
        headers={"Authorization": f"Bearer {AUTOSYS_API_TOKEN}"}
    )
    resp.raise_for_status()
    data = resp.json()
    if data["runs"]:
        return data["runs"][0]["start_time"].split("T")[0]
    return None

def build_pipeline(dry_run=False):
    client = AcceldataClient(base_url=ACCELDATA_URL, token=ACCELDATA_TOKEN)

    pipeline_nodes = []
    pipeline_edges = []

    for job in JOBS_CONFIG:
        status = get_autosys_job_status(job["name"])
        if status is None:
            if job["schedule"] in ["weekly", "monthly"]:
                label_status = "Not Scheduled Today"
            else:
                label_status = "Not Run Yet"
        else:
            label_status = status  # Running / Success / Failed

        node_payload = {
            "name": job["name"],
            "stage": job["stage"],
            "status": label_status,
            "metadata": {
                "schedule": job["schedule"],
                "last_run_date": get_last_run_date(job["name"])
            }
        }

        pipeline_nodes.append(node_payload)

        # dependencies
        for dep in job["deps"]:
            pipeline_edges.append({"from": dep, "to": job["name"]})

    # API payload for ADOC
    adoc_payload = {
        "name": f"Daily Job Pipeline - {datetime.date.today()}",
        "nodes": pipeline_nodes,
        "edges": pipeline_edges
    }

    if dry_run:
        print("DRY-RUN: Would send to Acceldata ADOC API:")
        print(adoc_payload)
    else:
        client.adoc.create_pipeline(adoc_payload)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="Print API calls without sending")
    args = parser.parse_args()

    build_pipeline(dry_run=args.dry_run)
