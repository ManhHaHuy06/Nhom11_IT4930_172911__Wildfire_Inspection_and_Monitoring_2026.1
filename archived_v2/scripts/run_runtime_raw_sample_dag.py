"""Run one bounded raw Bronze-to-Gold sample DagRun in Airflow service."""
from __future__ import annotations

import json
import subprocess
import time

from airflow.models.dag import DagModel
from airflow.models.dagbag import DagBag
from airflow.models.dagrun import DagRun
from airflow.utils.session import create_session


DAG_ID = "wildfire_v2_raw_bronze_sample_e2e"
RUN_ID = "manual__wildfire_v2_raw_sample_20261119_01"
CONF = {
    "run_id": "airflow-raw-bronze-sample-20261119-01",
    "input_snapshot": "raw-bronze-tahoe-20240701-14-small-sample-v1",
    "output_version": "v1", "dry_run": False, "provenance": "test_fixture",
}


def command(*args: str) -> None:
    subprocess.run(["airflow", *args], check=True, text=True, capture_output=True)


def main() -> int:
    dag = DagBag(dag_folder="/opt/airflow/dags", include_examples=False).get_dag(DAG_ID)
    if dag is None:
        raise RuntimeError("raw sample DAG was not found in the runtime DagBag")
    with create_session() as session:
        model = session.query(DagModel).filter_by(dag_id=DAG_ID).one()
        if dag.schedule_interval is not None or dag.catchup or model.max_active_runs > 1:
            raise RuntimeError("raw sample DAG scheduling safety contract failed")
        if not model.is_paused:
            raise RuntimeError("raw sample DAG must be paused before this explicit test run")
    outcome = None
    command("dags", "unpause", DAG_ID)
    try:
        try:
            command("dags", "trigger", DAG_ID, "--run-id", RUN_ID,
                    "--conf", json.dumps(CONF, separators=(",", ":")))
            print(f"triggered dag_id={DAG_ID} run_id={RUN_ID}")
        except subprocess.CalledProcessError:
            with create_session() as session:
                existing = session.query(DagRun).filter_by(dag_id=DAG_ID, run_id=RUN_ID).one_or_none()
                if existing is None or existing.conf != CONF:
                    raise
            print(f"reused dag_id={DAG_ID} run_id={RUN_ID}")
        deadline = time.monotonic() + 600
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
            raise TimeoutError(f"timed out waiting for {RUN_ID}")
    finally:
        command("dags", "pause", DAG_ID)
        with create_session() as session:
            if not session.query(DagModel).filter_by(dag_id=DAG_ID, is_paused=True).one_or_none():
                raise RuntimeError("raw sample DAG did not return to paused state")
    state, tasks = outcome
    if state != "success" or not tasks or any(task_state != "success" for task_state in tasks.values()):
        raise RuntimeError(f"raw sample E2E DagRun did not pass: state={state} tasks={tasks}")
    print("AIRFLOW_RAW_BRONZE_TO_GOLD_SAMPLE_PASS rows<=10000 namespace=test_fixture dag_paused=true")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
