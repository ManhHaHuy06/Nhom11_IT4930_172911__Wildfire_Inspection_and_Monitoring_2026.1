"""Explicitly versioned V2 job CLI. Unsupported operations fail nonzero."""
from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
from typing import Any, Mapping

from wildfire_lakehouse_v2.jobs.bronze_validation import validate_bronze_fixture
from wildfire_lakehouse_v2.jobs.fixture_smoke import fixture_airflow_handler
from wildfire_lakehouse_v2.jobs.gold_ml_job import run_gold_ml_partition_job
from wildfire_lakehouse_v2.jobs.gold_dashboard_job import run_gold_dashboard_job
from wildfire_lakehouse_v2.jobs.silver_core_job import run_silver_core_fixture
from wildfire_lakehouse_v2.jobs.silver_quality_job import run_silver_quality_fixture
from wildfire_lakehouse_v2.jobs.gold_quality_job import run_gold_quality_fixture
from wildfire_lakehouse_v2.jobs.batch_inference_job import run_batch_inference_fixture
from wildfire_lakehouse_v2.jobs.raw_bronze_sample_job import run_raw_bronze_sample_e2e

from wildfire_lakehouse_v2.jobs.source_ingestion import make_ingest_handler, storage_health
from wildfire_lakehouse_v2.jobs.silver_extension_job import run_silver_extension

LOG = logging.getLogger("wildfire_v2.jobs")
JOB_HANDLERS = {
    **{f"ingest_{source}": make_ingest_handler(source) for source in ("gridmet", "noaa_hms", "landfire", "usfs", "gacc")},
    "storage_health": storage_health,
    "silver_dashboard_extension": run_silver_extension,
    "fixture_smoke": fixture_airflow_handler,
    "bronze_validation": validate_bronze_fixture,
    "gold_ml": run_gold_ml_partition_job,
    "gold_dashboard": run_gold_dashboard_job,
    "silver_core": run_silver_core_fixture,
    "silver_quality": run_silver_quality_fixture,
    "gold_quality": run_gold_quality_fixture,
    "batch_inference": run_batch_inference_fixture,
    "raw_bronze_sample_e2e": run_raw_bronze_sample_e2e,
}
REQUIRED = ("run_id", "input_snapshot", "output_version", "dry_run", "namespace")


class JobNotImplementedError(RuntimeError):
    pass


def run_job(job_key: str, conf: Mapping[str, Any]) -> dict[str, Any]:
    missing = [field for field in REQUIRED if field not in conf]
    if missing:
        raise ValueError(f"explicit job configuration missing: {', '.join(missing)}")
    if conf["namespace"] not in {"test_fixture", "new_pipeline"}:
        raise ValueError("test_fixture namespace or explicitly approved new_pipeline namespace required")
    if conf.get("provenance", conf["namespace"]) != conf["namespace"]:
        raise ValueError("Provenance must match namespace")
    if conf["namespace"] == "new_pipeline" and job_key not in {*[f"ingest_{s}" for s in ("gridmet", "noaa_hms", "landfire", "usfs", "gacc")], "storage_health"}:
        raise ValueError("Production transformation is not yet accepted; refuse execution")
    if type(conf["dry_run"]) is not bool:
        raise ValueError("dry_run must be a JSON boolean")
    if any(not str(conf[field]).strip() for field in ("run_id", "input_snapshot", "output_version")):
        raise ValueError("run_id, input_snapshot and output_version must be non-empty")
    if job_key == "fixture_smoke" and conf["input_snapshot"] != "synthetic-fixture-v1":
        raise ValueError("fixture_smoke accepts only input_snapshot=synthetic-fixture-v1")
    if job_key == "bronze_validation" and conf.get("input_snapshot") != "synthetic-fixture-v1":
        raise ValueError("this Bronze validator currently accepts fixture inputs only")
    handler = JOB_HANDLERS.get(job_key)
    if handler is None:
        raise JobNotImplementedError(f"job '{job_key}' has no executable V2 handler")
    LOG.info("job_started", extra={"job_key": job_key, "run_id": conf["run_id"], "output_version": conf["output_version"], "namespace": conf["namespace"]})
    result = handler(conf)
    if result.get("status") == "quality_failed":
        raise RuntimeError(f"quality gate failed for job '{job_key}'")
    LOG.info("job_completed", extra={"job_key": job_key, "run_id": conf["run_id"], "status": result.get("status")})
    return result


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="wildfire-v2-job")
    parser.add_argument("job_key")
    parser.add_argument("--run-id")
    parser.add_argument("--input-snapshot")
    parser.add_argument("--output-version")
    parser.add_argument("--namespace", choices=("test_fixture", "new_pipeline", "legacy_import"))
    parser.add_argument("--dry-run", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument("--provenance", choices=("test_fixture", "new_pipeline", "legacy_import"))
    parser.add_argument("--config", help="JSON fixture configuration with operation-specific inputs")
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = vars(build_parser().parse_args(argv))
    job_key = args.pop("job_key")
    config_path = args.pop("config")
    if config_path:
        configured = json.loads(Path(config_path).read_text(encoding="utf-8"))
        if not isinstance(configured, dict):
            raise ValueError("job config must be a JSON object")
        args = {**configured, **{key: value for key, value in args.items() if value is not None}}
    try:
        result = run_job(job_key, args)
    except Exception as exc:
        LOG.error("job_failed", extra={"job_key": job_key, "error_type": type(exc).__name__, "error": str(exc)})
        return 2
    print(json.dumps(result, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
