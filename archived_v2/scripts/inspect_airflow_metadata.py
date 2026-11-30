"""Read-only inspection of Airflow metadata tables and migration state."""
from airflow.settings import engine
from airflow.models.dagrun import DagRunNote
from sqlalchemy import text
import socket


def main() -> None:
    note_table = DagRunNote.__table__
    fk_targets = sorted(fk.target_fullname for fk in note_table.foreign_keys)
    print(f"dag_run_note_orm_fk_targets={fk_targets}")
    print(f"dag_run_note_orm_metadata_contains_ab_user={'ab_user' in note_table.metadata.tables}")
    with engine.connect() as conn:
        tables = conn.execute(text(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema='public' AND table_name IN "
            "('ab_user','dag_run_note','alembic_version') ORDER BY table_name"
        )).scalars().all()
        print(f"tables={tables}")
        print(f"container_hostname={socket.gethostname()}")
        if "alembic_version" in tables:
            print("alembic_revisions=" + repr(conn.execute(text("SELECT version_num FROM alembic_version ORDER BY version_num")).scalars().all()))
        if "dag_run_note" in tables:
            print("dag_run_note_rows=" + str(conn.execute(text("SELECT COUNT(*) FROM dag_run_note")).scalar_one()))
        runs = conn.execute(text(
            "SELECT dag_id, run_id, state FROM dag_run "
            "WHERE run_id LIKE 'manual__wildfire_v2_%' "
            "ORDER BY execution_date DESC LIMIT 3"
        )).all()
        print("wildfire_test_runs=" + repr(runs))
        task_rows = conn.execute(text(
            "SELECT ti.task_id, ti.state FROM task_instance ti JOIN dag_run dr "
            "ON ti.dag_id=dr.dag_id AND ti.run_id=dr.run_id "
            "WHERE dr.run_id LIKE 'manual__wildfire_v2_%' "
            "ORDER BY dr.execution_date DESC, ti.task_id LIMIT 10"
        )).all()
        print("wildfire_test_tasks=" + repr(task_rows))
        jobs = conn.execute(text(
            "SELECT job_type, hostname, state, latest_heartbeat FROM job "
            "WHERE job_type='SchedulerJob' ORDER BY latest_heartbeat DESC LIMIT 3"
        )).all()
        print("scheduler_jobs=" + repr(jobs))


if __name__ == "__main__":
    main()
