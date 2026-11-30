"""Run the manual-only Airflow inference DAG on the migrated 10-row fixture."""
from __future__ import annotations

import json

import pendulum
from airflow.models.dagbag import DagBag


def main() -> int:
    dagbag = DagBag(dag_folder="/opt/airflow/dags", include_examples=False)
    if dagbag.import_errors:
        raise RuntimeError(f"Airflow DAG import errors: {dagbag.import_errors}")
    dag = dagbag.get_dag("wildfire_v2_batch_inference")
    if dag is None or dag.schedule_interval is not None or dag.catchup:
        raise RuntimeError("batch inference DAG must remain manual-only with catchup disabled")
    for task in dag.tasks:
        task.retries = 0  # no delay in isolated dag.test diagnostics
    prefix = "test_fixture/run_id=migrated-gold-sample-input-v1/version=v1/staged"
    result = dag.test(
        execution_date=pendulum.datetime(2026, 11, 22, tz="UTC"),
        run_conf={
            "run_id": "airflow-migrated-model-mlflow-sample-debug-v1",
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
        },
    )
    states = {item.task_id: item.state for item in result.get_task_instances()}
    if not states or any(state != "success" for state in states.values()):
        raise RuntimeError(f"Airflow inference fixture tasks did not all succeed: {states}")
    print(f"AIRFLOW_MLFLOW_INFERENCE_FIXTURE_PASS tasks={json.dumps(states, sort_keys=True)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
