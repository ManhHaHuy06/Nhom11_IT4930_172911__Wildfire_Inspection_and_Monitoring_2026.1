"""Single manually-triggered full Lakehouse rebuild. NO crawler DAGs.

Uploads are performed manually in MinIO Bronze. Fresh isolated MinIO required:
all Silver/Gold destination buckets MUST be empty before publication.
"""
from datetime import datetime,timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowException


def command(task):
    return ('python -m wildfire_rebuild.runner '+task+
            ' --start "{{ dag_run.conf.get(\'start_date\', \'2023-01-01\') }}"'+
            ' --end "{{ dag_run.conf.get(\'end_date\', \'2024-12-31\') }}"'+
            ' --run-id "{{ dag_run.run_id | replace(\':\', \'_\') | replace(\'+\', \'_\') }}"')

with DAG('wildfire_full_rebuild',start_date=datetime(2024,1,1),schedule=None,
         catchup=False,max_active_runs=1,default_args={'owner':'wildfire','retries':0,'execution_timeout':timedelta(hours=18)},
         tags=['manual-bronze','pyspark','full-rebuild']) as dag:
    stages=['preflight','stage','normalize_hms','bronze_quality','landfire','silver','spark_silver','geography','gold','spark_serving','train','inference','spark_predictions','publish']
    tasks=[BashOperator(task_id=s,bash_command=command(s),append_env=True) for s in stages]
    for left,right in zip(tasks,tasks[1:]):left >> right
