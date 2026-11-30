"""Run the same explicit Airflow task handler against the migrated 10-row fixture."""
from __future__ import annotations

from types import SimpleNamespace

from wildfire_lakehouse_v2.jobs.airflow_tasks import execute_airflow_job


def main() -> int:
    prefix = "test_fixture/run_id=migrated-gold-sample-input-v1/version=v1/staged"
    conf = {
        "run_id": "airflow-inference-handler-mlflow-v3",
        "input_snapshot": "legacy_import-audit-initial-sampled-v1",
        "output_version": "v1", "dry_run": False, "provenance": "test_fixture",
        "quality_target": "inference",
        "input_uris": {
            "gold_ml_station_day_features": f"s3://wildfire-test-gold/{prefix}/gold_ml_station_day_features.parquet",
            "dim_station_region_map": f"s3://wildfire-test-gold/{prefix}/dim_station_region_map.parquet",
        },
        "input_versions": {"gold_ml_station_day_features": "v1", "dim_station_region_map": "v1"},
        "model_uri": "models:/wildfire_xgb_legacy/1", "start_date": "2024-01-07",
        "max_input_rows": 10, "max_uncompressed_bytes": 128 * 1024 * 1024,
    }
    context = {"dag_run": SimpleNamespace(conf=conf)}
    quality = execute_airflow_job("gold_quality", **context)
    if quality.get("status") != "quality_pass":
        raise RuntimeError("Airflow inference quality gate did not pass")
    result = execute_airflow_job("batch_inference", **context)
    if result.get("status") not in {"published_verified", "already_present_verified"} or result.get("rows") != 10:
        raise RuntimeError(f"Airflow inference handler returned unexpected result: {result}")
    print(
        "AIRFLOW_TASK_HANDLER_MLFLOW_INFERENCE_PASS "
        f"quality={quality['status']} rows={result['rows']} features={result['feature_count']} "
        f"manifest={result['publication']['manifest_uri']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
