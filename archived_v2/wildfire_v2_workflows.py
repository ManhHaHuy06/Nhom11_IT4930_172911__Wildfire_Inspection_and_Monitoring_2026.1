"""Paused, manual-only Airflow workflow definitions for V2.

No task invokes legacy code. Until a real handler is registered in
`wildfire_lakehouse_v2.jobs.airflow_tasks.JOB_HANDLERS`, execution fails closed.
"""
from __future__ import annotations

from datetime import timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from wildfire_lakehouse_v2.jobs.airflow_tasks import execute_airflow_job, task_timeout


DEFAULT_ARGS = {
    "owner": "wildfire-v2",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": task_timeout(60),
    "do_xcom_push": False,
}


def _task(dag, task_id: str, job_key: str, timeout_minutes: int = 60):
    return PythonOperator(
        task_id=task_id,
        python_callable=execute_airflow_job,
        op_kwargs={"job_key": job_key},
        execution_timeout=task_timeout(timeout_minutes),
        do_xcom_push=False,
        dag=dag,
    )


def _dag(dag_id: str, description: str, tags: list[str]):
    return DAG(
        dag_id=dag_id,
        description=description,
        default_args=DEFAULT_ARGS,
        schedule=None,
        catchup=False,
        max_active_runs=1,
        max_active_tasks=2,
        tags=["wildfire-v2", *tags],
        params={
            "run_id": "",
            "input_snapshot": "",
            "output_version": "",
            "dry_run": True,
            "provenance": "test_fixture",
        },
    )


# Source-specific ingestion DAGs remain paused by the Airflow deployment
# setting AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=true in compose.yaml.
for _source in ("gridmet", "noaa_hms", "landfire", "usfs", "gacc"):
    _dag_id = f"wildfire_v2_ingest_{_source}"
    globals()[_dag_id] = _dag(_dag_id, f"Manual { _source } ingestion; handler must be explicitly enabled.", ["ingestion", _source])
    with globals()[_dag_id] as _workflow:
        _task(_workflow, "ingest", f"ingest_{_source}", 240)


bronze_to_silver = _dag("wildfire_v2_bronze_to_silver", "Bronze validation and Silver transformation.", ["bronze", "silver"])
with bronze_to_silver:
    bronze_validate = _task(bronze_to_silver, "bronze_validation", "bronze_validation")
    silver_core = _task(bronze_to_silver, "silver_core", "silver_core")
    silver_quality = _task(bronze_to_silver, "silver_quality", "silver_quality")
    bronze_validate >> silver_core >> silver_quality


silver_extension = _dag("wildfire_v2_silver_dashboard_extension", "Silver geography and dashboard extensions.", ["silver", "geography"])
with silver_extension:
    _task(silver_extension, "silver_extension", "silver_dashboard_extension", 120)


gold_ml = _dag("wildfire_v2_gold_ml", "Silver to Gold ML features and labels.", ["gold", "ml"])
with gold_ml:
    silver_gate = _task(gold_ml, "silver_quality_gate", "silver_quality")
    ml_gold = _task(gold_ml, "gold_ml", "gold_ml", 240)
    gold_gate = _task(gold_ml, "gold_quality_gate", "gold_quality")
    silver_gate >> ml_gold >> gold_gate


gold_dashboard = _dag("wildfire_v2_gold_dashboard", "Silver to Gold dashboard and serving tables.", ["gold", "dashboard"])
with gold_dashboard:
    silver_gate = _task(gold_dashboard, "silver_quality_gate", "silver_quality")
    dash_gold = _task(gold_dashboard, "gold_dashboard", "gold_dashboard", 180)
    gold_gate = _task(gold_dashboard, "gold_quality_gate", "gold_quality")
    silver_gate >> dash_gold >> gold_gate


batch_inference = _dag("wildfire_v2_batch_inference", "Explicitly requested bounded batch inference.", ["inference", "ml"])
with batch_inference:
    gold_gate = _task(batch_inference, "gold_ml_quality_gate", "gold_quality")
    inference = _task(batch_inference, "batch_inference", "batch_inference", 240)
    gold_gate >> inference


maintenance = _dag("wildfire_v2_maintenance", "Read-only storage and metadata health checks.", ["maintenance"])
with maintenance:
    _task(maintenance, "storage_health", "storage_health", 15)


fixture_smoke = _dag("wildfire_v2_fixture_smoke", "Isolated synthetic-fixture workflow; no production paths.", ["test_fixture"])
with fixture_smoke:
    _task(fixture_smoke, "fixture_smoke", "fixture_smoke", 30)


raw_bronze_sample_e2e = _dag(
    "wildfire_v2_raw_bronze_sample_e2e",
    "Explicit, bounded raw Bronze sample through V2 Silver and Gold; writes only test_fixture.",
    ["test_fixture", "raw_bronze", "silver", "gold"],
)
with raw_bronze_sample_e2e:
    _task(raw_bronze_sample_e2e, "raw_bronze_to_gold_sample", "raw_bronze_sample_e2e", 30)
