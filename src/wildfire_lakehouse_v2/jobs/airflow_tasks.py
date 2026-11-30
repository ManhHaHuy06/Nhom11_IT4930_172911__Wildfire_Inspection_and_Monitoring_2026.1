"""Airflow task boundary for V2 jobs; unsupported jobs fail closed."""
from __future__ import annotations

from datetime import timedelta
from typing import Any, Mapping

from wildfire_lakehouse_v2.jobs.cli import JobNotImplementedError, run_job


class JobBlockedError(RuntimeError):
    """Raised when an Airflow task has no implemented V2 job handler."""


REQUIRED_RUN_FIELDS = ("run_id", "input_snapshot", "output_version", "dry_run")

def execute_airflow_job(job_key: str, **context):
    dag_run = context.get("dag_run")
    conf: Mapping[str, Any] = getattr(dag_run, "conf", None) or {}
    missing = [field for field in REQUIRED_RUN_FIELDS if field not in conf]
    if missing:
        raise ValueError(f"Explicit run configuration is required; missing: {', '.join(missing)}")
    if not conf["run_id"] or not conf["input_snapshot"] or not conf["output_version"]:
        raise ValueError("run_id, input_snapshot and output_version must be non-empty")
    if type(conf["dry_run"]) is not bool:
        raise ValueError("dry_run must be a JSON boolean")
    source_ingest = job_key in {"ingest_gridmet", "ingest_noaa_hms", "ingest_landfire", "ingest_usfs", "ingest_gacc"}
    namespace = conf.get("namespace", "test_fixture")
    if namespace == "new_pipeline":
        if not source_ingest and job_key != "storage_health":
            raise ValueError("Production transform/inference disabled until full snapshot acceptance")
        if conf.get("provenance") != "new_pipeline":
            raise ValueError("Production ingestion requires provenance=new_pipeline")
    elif namespace != "test_fixture" or conf.get("provenance") != "test_fixture":
        raise ValueError("Only approved new_pipeline ingestion or test_fixture jobs permitted")
    try:
        return run_job(job_key, {**conf, "namespace": namespace})
    except JobNotImplementedError as exc:
        raise JobBlockedError(str(exc)) from exc


def task_timeout(minutes: int = 60) -> timedelta:
    if minutes < 1:
        raise ValueError("timeout must be positive")
    return timedelta(minutes=minutes)
