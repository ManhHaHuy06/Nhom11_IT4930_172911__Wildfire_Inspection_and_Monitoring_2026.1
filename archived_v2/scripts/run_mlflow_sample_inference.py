"""Execute real migrated-Gold sample inference against the V2 MLflow registry."""
from __future__ import annotations

import os
from pathlib import Path

from wildfire_lakehouse_v2.jobs.batch_inference_job import run_batch_inference_fixture


def main() -> int:
    os.environ.setdefault("AWS_ACCESS_KEY_ID", os.environ["V2_MINIO_RUNTIME_ACCESS_KEY"])
    os.environ.setdefault("AWS_SECRET_ACCESS_KEY", os.environ["V2_MINIO_RUNTIME_SECRET_KEY"])
    os.environ.setdefault("AWS_DEFAULT_REGION", os.environ.get("V2_MINIO_REGION", "us-east-1"))
    os.environ.setdefault("MLFLOW_S3_ENDPOINT_URL", os.environ["V2_MINIO_ENDPOINT"])
    os.environ.setdefault("V2_TRANSFORM_STATE_DIR", "/tmp/wildfire-v2/inference-state")
    prefix = "test_fixture/run_id=migrated-gold-sample-input-v1/version=v1/staged"
    result = run_batch_inference_fixture({
        "run_id": "migrated-model-mlflow-sample-inference-v1",
        "input_snapshot": "legacy_import-audit-initial-sampled-v1",
        "output_version": "v1", "namespace": "test_fixture", "provenance": "test_fixture",
        "dry_run": False,
        "input_uris": {
            "gold_ml_station_day_features": f"s3://wildfire-test-gold/{prefix}/gold_ml_station_day_features.parquet",
            "dim_station_region_map": f"s3://wildfire-test-gold/{prefix}/dim_station_region_map.parquet",
        },
        "input_versions": {"gold_ml_station_day_features": "v1", "dim_station_region_map": "v1"},
        "model_uri": "models:/wildfire_xgb_legacy/1", "start_date": "2024-01-07",
        "max_input_rows": 10, "max_uncompressed_bytes": 128 * 1024 * 1024,
    })
    print(
        "MLFLOW_REGISTERED_MODEL_SAMPLE_INFERENCE_PASS "
        f"rows={result['rows']} features={result['feature_count']} "
        f"model_sha256={result['model_sha256']} calibrated=false "
        f"manifest={result['publication']['manifest_uri']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
