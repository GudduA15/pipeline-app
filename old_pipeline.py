#!/usr/bin/env python3
"""
autosys_to_acceldata.py

Observes AutoSys jobs and reports runs to Acceldata:
- Creates pipeline (if not exists) and pipeline run.
- Watches provided jobs and when a job transitions to RUNNING -> create/start span in Acceldata (so node appears).
- When job transitions to SUCCESS/FAILURE -> end span with appropriate status.
- Supports dry-run (--dry-run) that logs ADOC API calls instead of sending them.
"""

import os
import time
import argparse
import logging
import json
import threading
from datetime import datetime, timezone
import requests
from dateutil import parser as date_parser
import uuid

# Optional autorep fallback
import subprocess, shlex

# --- Acceldata SDK import: adapt if your SDK package name differs ---
try:
    from acceldata_sdk.torch_client import TorchClient
    from acceldata_sdk.models.pipeline import CreatePipeline, PipelineMetadata
    from acceldata_sdk.models.job import CreateJob
    # NOTE: specific model names may differ across SDK versions. Adjust as required.
except Exception:
    TorchClient = None

# -------------------------
# Config via env vars / CLI
# -------------------------
AUTOSYS_BASE = os.environ.get("AUTOSYS_BASE", "https://autosys.example.com:9443/AEWS")
AUTOSYS_USER = os.environ.get("AUTOSYS_USER", "autosys_user")
AUTOSYS_PASS = os.environ.get("AUTOSYS_PASS", "autosys_pass")
USE_AUTOREP_FALLBACK = os.environ.get("USE_AUTOREP_FALLBACK", "false").lower() == "true"

ACCELDATA_URL = os.environ.get("ACCELDATA_URL", "https://torch.acceldata.local")
ACCELDATA_ACCESS_KEY = os.environ.get("ACCELDATA_ACCESS_KEY", "")
ACCELDATA_SECRET_KEY = os.environ.get("ACCELDATA_SECRET_KEY", "")
ACCELDATA_VERIFY_TLS = os.environ.get("ACCELDATA_VERIFY_TLS", "true").lower() == "true"

POLL_INTERVAL = int(os.environ.get("POLL_INTERVAL", "5"))  # seconds per poll

# Logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
log = logging.getLogger("autosys-adoc")

# -------------------------
# Helpers: AutoSys status
# -------------------------
def autosys_get_job_status_via_rest(session, job_name):
    """
    Query AutoSys AEWS job status for the latest instance.
    Adapt endpoint paths and returned fields to your AEWS version.
    Returns normalized status string: RUNNING|SUCCESS|FAILURE|PENDING|UNKNOWN
    """
    # Example AEWS endpoint path - adapt to your environment
    # Common endpoints: /AEWS/jobs/{jobName}/runs or /AEWS/job-run-info?name=...
    try:
        url = f"{AUTOSYS_BASE}/job-run-info"
        params = {"filter": f"name={job_name}", "count": 1, "order": "desc"}  # get latest run
        resp = session.get(url, params=params, timeout=20, verify=False)
        resp.raise_for_status()
        payload = resp.json()

        # Normalize payload -> find latest run and status field
        # Many AEWS responses contain 'runs' or data array.
        runs = None
        if isinstance(payload, dict):
            runs = payload.get("runs") or payload.get("jobRuns") or payload.get("data") or []
        elif isinstance(payload, list):
            runs = payload
        else:
            runs = []

        if not runs:
            return "PENDING", None  # not started yet

        latest = runs[0] if isinstance(runs, list) else runs
        # try common status fields:
        st = latest.get("status") or latest.get("run_status") or latest.get("job_status") or latest.get("statusName")
        start = latest.get("start_time") or latest.get("startTime") or latest.get("running_time")
        end = latest.get("end_time") or latest.get("endTime") or latest.get("completion_time")
        # Normalize known status codes (AutoSys uses SU/FA etc)
        if not st:
            return "UNKNOWN", (start, end)
        stu = str(st).upper()
        mapping = {
            "RUNNING": "RUNNING",
            "ACTIVE": "RUNNING",
            "RU": "RUNNING",
            "EXECUTING": "RUNNING",
            "SU": "SUCCESS",
            "SUCCESS": "SUCCESS",
            "OK": "SUCCESS",
            "FA": "FAILURE",
            "FAILURE": "FAILURE",
            "TE": "FAILURE",  # terminated
            "AC": "FAILURE",  # aborted/ cancelled
            "PENDING": "PENDING",
            "QUEUED": "PENDING",
        }
        # Try to match substring codes
        for k in mapping:
            if k in stu:
                return mapping[k], (start, end)
        return "UNKNOWN", (start, end)
    except Exception as e:
        log.warning("AutoSys REST query failed for %s: %s", job_name, e)
        return "UNKNOWN", None

def autorep_latest_status(job_name):
    """
    Fallback: use autorep -J <job> to get latest run status.
    Output parsing is environment-specific; this is a best-effort approximation.
    """
    try:
        cmd = f"autorep -J {shlex.quote(job_name)} -L 1"
        proc = subprocess.run(shlex.split(cmd), capture_output=True, text=True, check=True)
        out = proc.stdout.strip()
        # crude parse for SU/FA/RU etc
        if " SU " in out or out.endswith(" SU"):
            return "SUCCESS", None
        if " FA " in out or out.endswith(" FA"):
            return "FAILURE", None
        if " RU " in out or out.endswith(" RU"):
            return "RUNNING", None
        return "UNKNOWN", None
    except Exception as e:
        log.exception("autorep failed for %s: %s", job_name, e)
        return "UNKNOWN", None

# -------------------------
# Acceldata wrapper
# -------------------------
class AcceldataClientWrapper:
    def __init__(self, dry_run=False):
        self.dry_run = dry_run
        self.client = None
        if not dry_run:
            if TorchClient is None:
                raise RuntimeError("acceldata_sdk not installed or import failed.")
            log.info("Connecting to Acceldata at %s", ACCELDATA_URL)
            # Example ctor signature — adjust to your SDK
            self.client = TorchClient(url=ACCELDATA_URL,
                                      access_key=ACCELDATA_ACCESS_KEY,
                                      secret_key=ACCELDATA_SECRET_KEY,
                                      verify_tls=ACCELDATA_VERIFY_TLS)

    def ensure_pipeline(self, pipeline_uid, name, description=""):
        if self.dry_run:
            log.info("[DRY-RUN] ensure_pipeline(uid=%s, name=%s)", pipeline_uid, name)
            # return a stub object with create_pipeline_run method placeholder
            class PipelineStub: pass
            return PipelineStub()
        # try get or create
        try:
            p = self.client.get_pipeline(pipeline_uid)
            log.info("Found pipeline %s", pipeline_uid)
            return p
        except Exception:
            log.info("Creating pipeline %s", pipeline_uid)
            meta = PipelineMetadata(owner="autosys-import", description=description)
            create = CreatePipeline(uid=pipeline_uid, name=name, description=description, meta=meta)
            resp = self.client.create_pipeline(pipeline=create)
            log.info("Created pipeline: %s", pipeline_uid)
            return resp

    def create_pipeline_run(self, pipeline_obj, continuation_id=None):
        if self.dry_run:
            log.info("[DRY-RUN] create_pipeline_run(cont_id=%s)", continuation_id)
            class PipelineRunStub:
                def __init__(self): pass
                def create_job(self, *a, **k): pass
                def create_span(self, *a, **k): return None
                def update_pipeline_run(self, *a, **k): pass
            return PipelineRunStub()
        # pipeline_obj may be SDK pipeline object; many SDKs expose create_pipeline_run on the client instead
        # attempt both ways
        try:
            if hasattr(pipeline_obj, "create_pipeline_run"):
                run = pipeline_obj.create_pipeline_run(continuation_id=continuation_id)
            else:
                # client-level call (alternative)
                run = self.client.create_pipeline_run(pipeline_uid=pipeline_obj.uid, continuation_id=continuation_id)
            log.info("Created pipeline run id: %s", getattr(run, "id", "<no-id>"))
            return run
        except Exception as e:
            log.exception("Failed to create pipeline run: %s", e)
            raise

    def create_job_in_run(self, pipeline_run, job_name):
        if self.dry_run:
            log.info("[DRY-RUN] create_job_in_run(%s)", job_name)
            return None
        try:
            job_obj = CreateJob(uid=job_name, name=job_name, description=f"AutoSys job {job_name}")
            # Many SDKs provide pipeline_run.create_job
            if hasattr(pipeline_run, "create_job"):
                job_resp = pipeline_run.create_job(job_obj)
            else:
                # fallback: client-level
                job_resp = self.client.create_job(pipeline_uid=pipeline_run.pipeline_uid, job=job_obj)
            log.info("Created job in ADOC: %s", job_name)
            return job_resp
        except Exception as e:
            log.exception("create_job failed: %s", e)
            return None

    def start_span(self, pipeline_run, job_name, run_id=None, start_time=None):
        """Start or create a span for the job-run. Return span_handle (SDK object) or stub ID."""
        span_uid = f"{job_name}::{run_id or uuid.uuid4()}"
        if self.dry_run:
            log.info("[DRY-RUN] Would start span: %s start_time=%s", span_uid, start_time)
            return {"span_uid": span_uid}
        try:
            # Many SDKs expose pipeline_run.create_span or client.create_span
            if hasattr(pipeline_run, "create_span"):
                span = pipeline_run.create_span(uid=span_uid)
            else:
                span = self.client.create_span(pipeline_run_id=getattr(pipeline_run, "id", None), uid=span_uid)
            # Optionally send an event with start_time metadata
            try:
                if start_time:
                    # Some SDK spans have send_event method
                    data = {"job_name": job_name, "start_time": start_time.isoformat() if hasattr(start_time, "isoformat") else str(start_time)}
                    if hasattr(span, "send_event"):
                        from acceldata_sdk.events.generic_event import GenericEvent
                        evt = GenericEvent(context_data=data, event_uid=f"autosys.start.{span_uid}")
                        span.send_event(evt)
            except Exception:
                pass
            log.info("Started span: %s", span_uid)
            return span
        except Exception as e:
            log.exception("start_span failed for %s: %s", job_name, e)
            return None

    def end_span(self, span_handle, status="SUCCESS", end_time=None):
        """End the provided span handle; if dry-run just log"""
        if self.dry_run:
            log.info("[DRY-RUN] Would end span: %s status=%s end_time=%s", getattr(span_handle, "uid", span_handle), status, end_time)
            return
        try:
            # Try different SDK patterns
            if hasattr(span_handle, "end"):
                span_handle.end()
            elif hasattr(span_handle, "failed") and status not in ("SUCCESS",):
                span_handle.failed()
            elif hasattr(span_handle, "finish"):
                span_handle.finish(status=status)
            else:
                # As a fallback use client API if available (not implemented generically)
                log.info("No standard end() on span_handle; skipping actual end call.")
            log.info("Ended span %s -> %s", getattr(span_handle, "uid", span_handle), status)
        except Exception as e:
            log.exception("end_span exception: %s", e)


# -------------------------
# Controller: observe & report
# -------------------------
class JobObserver:
    def __init__(self, jobs_def, accel_client: AcceldataClientWrapper, dry_run=False):
        """
        jobs_def: dict mapping job_name -> {"depends_on": [...]}
        """
        self.jobs_def = jobs_def
        self.accel = accel_client
        self.dry_run = dry_run
        self.session = requests.Session()
        self.session.auth = (AUTOSYS_USER, AUTOSYS_PASS)
        # internal state
        self.state = {name: {"status": "PENDING", "span": None} for name in jobs_def}
        self.pipeline_obj = None
        self.pipeline_run = None

    def start(self, pipeline_uid, pipeline_name):
        # ensure pipeline in Acceldata
        self.pipeline_obj = self.accel.ensure_pipeline(pipeline_uid, pipeline_name, description="AutoSys pipeline import")
        cont_id = f"autosys-observe-{int(time.time())}"
        self.pipeline_run = self.accel.create_pipeline_run(self.pipeline_obj, continuation_id=cont_id)
        # Optionally create job definitions in ADOC (not required for span creation in many SDKs)
        for job in self.jobs_def:
            self.accel.create_job_in_run(self.pipeline_run, job)
        # start polling loop
        self._run_observer_loop()

    def _run_observer_loop(self):
        log.info("Starting observer loop (poll interval %s sec)...", POLL_INTERVAL)
        all_finished = False
        while not all_finished:
            all_finished = True
            for job_name in self.jobs_def:
                # Evaluate whether we should poll this job.
                # We always poll; status normalization handles not-yet-run.
                status, times = None, None
                if USE_AUTOREP_FALLBACK:
                    status, times = autorep_latest_status(job_name)
                else:
                    status, times = autosys_get_job_status_via_rest(self.session, job_name)

                prev_status = self.state[job_name]["status"]
                # If changed to RUNNING from something else -> start span
                if prev_status != "RUNNING" and status == "RUNNING":
                    log.info("Job %s transitioned %s -> RUNNING", job_name, prev_status)
                    start_time = None
                    if times and times[0]:
                        try:
                            start_time = date_parser.parse(times[0]) if isinstance(times[0], str) else times[0]
                        except Exception:
                            start_time = None
                    span_handle = self.accel.start_span(self.pipeline_run, job_name, run_id=None, start_time=start_time)
                    self.state[job_name]["span"] = span_handle
                    self.state[job_name]["status"] = "RUNNING"
                # If previously RUNNING and now terminal -> end span
                elif prev_status == "RUNNING" and status in ("SUCCESS", "FAILURE", "UNKNOWN"):
                    span_handle = self.state[job_name]["span"]
                    log.info("Job %s transitioned RUNNING -> %s", job_name, status)
                    self.accel.end_span(span_handle, status=status, end_time=(times[1] if times else None))
                    self.state[job_name]["status"] = status
                else:
                    # update known non-running states (PENDING etc)
                    self.state[job_name]["status"] = status or prev_status

                # decide if some jobs still pending or running
                if self.state[job_name]["status"] not in ("SUCCESS", "FAILURE"):
                    all_finished = False

            # Sleep before next poll
            time.sleep(POLL_INTERVAL)

        # After observing all jobs finish, update pipeline_run as completed
        log.info("All observed jobs have completed (or terminal). Marking pipeline run complete.")
        try:
            self.pipeline_run.update_pipeline_run(context_data={"observed_at": datetime.now(timezone.utc).isoformat()},
                                                  status="COMPLETED", result="SUCCESS")
        except Exception:
            # in dry-run or some SDKs this may fail; ignore
            pass
        log.info("Observer finished.")

# -------------------------
# CLI Entrypoint
# -------------------------
def main():
    parser = argparse.ArgumentParser(description="Observe AutoSys jobs and report runs to Acceldata")
    parser.add_argument("--jobs-file", "-j", required=True, help="JSON file with jobs definitions (see README)")
    parser.add_argument("--dry-run", action="store_true", help="Don't send calls to Acceldata; just log them")
    args = parser.parse_args()

    # load jobs file
    with open(args.jobs_file, "r") as fh:
        config = json.load(fh)
    pipeline_uid = config.get("pipeline_uid") or config.get("pipeline_name") or f"autosys-pipeline-{int(time.time())}"
    pipeline_name = config.get("pipeline_name", pipeline_uid)
    jobs_def = config.get("jobs", {})
    if not jobs_def:
        log.error("No jobs found in jobs-file")
        return

    accel = AcceldataClientWrapper(dry_run=args.dry_run)
    observer = JobObserver(jobs_def, accel_client=accel, dry_run=args.dry_run)
    observer.start(pipeline_uid=pipeline_uid, pipeline_name=pipeline_name)

if __name__ == "__main__":
    main()
