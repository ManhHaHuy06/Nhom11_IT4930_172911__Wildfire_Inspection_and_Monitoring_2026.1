"""Trigger and observe a bounded inference DagRun in the real Airflow runtime."""
from __future__ import annotations

import json
import subprocess
import time

from airflow.models.dagrun import DagRun
from airflow.models.dag import DagModel
from airflow.utils.session import create_session


DAG_ID = "wildfire_v2_batch_inference"
RUN_ID = "manual__wildfire_v2_inference_fixture_20261118_01"
PREFIX = "test_fixture/run_id=migrated-gold-sample-input-v1/version=v1/staged"
CONF = {
    "run_id": "airflow-runtime-inference-20261118-01",
    "input_snapshot": "legacy_import-audit-initial-sampled-v1",
    "output_version": "v1", "dry_run": False, "provenance": "test_fixture",
    "quality_target": "inference",
    "input_uris": {
        "gold_ml_station_day_features": f"s3://wildfire-test-gold/{PREFIX}/gold_ml_station_day_features.parquet",
        "dim_station_region_map": f"s3://wildfire-test-gold/{PREFIX}/dim_station_region_map.parquet",
    },
    "input_versions": {"gold_ml_station_day_features": "v1", "dim_station_region_map": "v1"},
    "model_uri": "models:/wildfire_xgb_legacy/1", "start_date": "2024-01-07",
    "max_input_rows": 10, "max_uncompressed_bytes": 128 * 1024 * 1024,
}


def main() -> int:
    dag = __import__("airflow.models.dagbag", fromlist=["DagBag"]).DagBag(
        dag_folder="/opt/airflow/dags", include_examples=False
    ).get_dag(DAG_ID)
    if dag is None or dag.schedule_interval is not None or dag.catchup:
        raise RuntimeError("Inference DAG missing or unsafe scheduling configuration")
    with create_session() as session:
        model = session.query(DagModel).filter_by(dag_id=DAG_ID).one()
        if dag.schedule_interval is not None or dag.catchup or model.max_active_runs > 1:
            raise RuntimeError("Inference DAG scheduling/concurrency safety contract failed")
    try:
        subprocess.run(
            ["airflow", "dags", "trigger", DAG_ID, "--run-id", RUN_ID,
             "--conf", json.dumps(CONF, separators=(",", ":"))],
            check=True, text=True, capture_output=True,
        )
        print(f"dagrun_triggered dag_id={DAG_ID} run_id={RUN_ID}")
    except Exception as exc:
        # An identical existing run is acceptable only when its full run conf matches.
        with create_session() as session:
            existing = session.query(DagRun).filter_by(dag_id=DAG_ID, run_id=RUN_ID).one_or_none()
            if existing is None or existing.conf != CONF:
                raise
        print(f"existing_dagrun_reused dag_id={DAG_ID} run_id={RUN_ID} trigger_detail={type(exc).__name__}")
    deadline = time.monotonic() + 600
    outcome = None
    try:
        while time.monotonic() < deadline:
            with create_session() as session:
                dr = session.query(DagRun).filter_by(dag_id=DAG_ID, run_id=RUN_ID).one()
                state = dr.state
                tasks = {ti.task_id: ti.state for ti in dr.get_task_instances(session=session)}
            print(f"dagrun_state={state} tasks={json.dumps(tasks, sort_keys=True)}")
            if state in {"success", "failed"}:
                outcome = (state, tasks)
                break
            time.sleep(5)
        if outcome is None:
            raise TimeoutError(f"Timed out waiting for inference DagRun {RUN_ID}")
    finally:
        subprocess.run(["airflow", "dags", "pause", DAG_ID], check=True, text=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
        with create_session() as session:
            if not session.query(DagModel).filter_by(dag_id=DAG_ID, is_paused=True).one_or_none():
                raise RuntimeError("Inference DAG did not return to paused state")
    state, tasks = outcome
    if state != "success" or any(value != "success" for value in tasks.values()):
        raise RuntimeError(f"Inference DagRun failed: state={state} tasks={tasks}")
    print("AIRFLOW_RUNTIME_INFERENCE_DAG_PASS rows=10 model=models:/wildfire_xgb_legacy/1 namespace=test_fixture dag_paused=true")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
