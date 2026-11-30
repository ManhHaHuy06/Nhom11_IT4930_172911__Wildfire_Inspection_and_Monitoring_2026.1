"""Execute only the synthetic fixture DAG through the active Airflow database."""

from __future__ import annotations

import json
import argparse

import pendulum
from airflow.models.dagbag import DagBag


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publish", action="store_true", help="publish only to wildfire-test-gold/test_fixture")
    args = parser.parse_args()
    dagbag = DagBag(dag_folder="/opt/airflow/dags", include_examples=False)
    if dagbag.import_errors:
        raise RuntimeError(f"Airflow DAG import errors: {dagbag.import_errors}")
    dag = dagbag.get_dag("wildfire_v2_fixture_smoke")
    if dag is None or dag.schedule_interval is not None or dag.catchup:
        raise RuntimeError("Fixture DAG missing or does not meet manual-only safety settings")
    run = dag.test(
        execution_date=pendulum.datetime(2026, 11, 19 if args.publish else 18, tz="UTC"),
        run_conf={
            "run_id": "airflow-fixture-publish-v1" if args.publish else "airflow-fixture-v1",
            "input_snapshot": "synthetic-fixture-v1",
            "output_version": "v1",
            "dry_run": not args.publish,
            "provenance": "test_fixture",
        },
    )
    states = {item.task_id: item.state for item in run.get_task_instances()}
    if not states or any(state != "success" for state in states.values()):
        raise RuntimeError(f"Fixture DAG tasks did not all succeed: {states}")
    print(f"AIRFLOW_RUNTIME_FIXTURE_PASS dag_id={dag.dag_id} task_states={json.dumps(states, sort_keys=True)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
