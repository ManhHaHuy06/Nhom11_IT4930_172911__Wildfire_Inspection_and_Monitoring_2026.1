"""Create a fresh, isolated .env; never overwrite an existing configuration."""
import os,secrets,base64
from pathlib import Path
p=Path(__file__).resolve().parents[1]/'.env'
if p.exists():raise SystemExit('.env exists; no overwrite. Back up manually if changing deployment.')
vals={'COMPOSE_PROJECT_NAME':'wildfire-lakehouse-rebuild',
'V2_MINIO_API_PORT':'9100','V2_MINIO_CONSOLE_PORT':'9101',
'V2_AIRFLOW_PORT':'8181','V2_MLFLOW_PORT':'5101',
'V2_MINIO_DATA_DIR':'D:/wildfire_lakehouse_rebuild_data/minio',
'REBUILD_WORK_DIR':'D:/wildfire_lakehouse_rebuild_work',
'V2_MINIO_ROOT_USER':'wildfirerebuild',
'V2_MINIO_ROOT_PASSWORD':secrets.token_urlsafe(40),
'V2_MINIO_BOOTSTRAP_ACCESS_KEY':'rebuildbootstrap',
'V2_MINIO_BOOTSTRAP_SECRET_KEY':secrets.token_urlsafe(36),
'V2_MINIO_RUNTIME_ACCESS_KEY':'rebuildruntime',
'V2_MINIO_RUNTIME_SECRET_KEY':secrets.token_urlsafe(36),
'V2_AIRFLOW_DB_USER':'rebuild_airflow',
'V2_AIRFLOW_DB_PASSWORD':secrets.token_urlsafe(36),
'V2_AIRFLOW_DB_NAME':'rebuild_airflow',
'V2_AIRFLOW_FERNET_KEY':base64.urlsafe_b64encode(os.urandom(32)).decode(),
'V2_AIRFLOW_WEBSERVER_SECRET_KEY':secrets.token_urlsafe(36),
'V2_AIRFLOW_PARALLELISM':'2','V2_AIRFLOW_DAG_CONCURRENCY':'1',
'V2_AIRFLOW_MAX_ACTIVE_RUNS':'1','V2_AIRFLOW_MEMORY_LIMIT':'10g',
'V2_AIRFLOW_CPUS':'6.0','V2_MLFLOW_MEMORY_LIMIT':'1g',
'V2_MLFLOW_CPUS':'1.0','START_DATE':'2023-01-01','END_DATE':'2024-12-31'}
p.write_text('\n'.join(f'{k}={v}' for k,v in vals.items())+'\n',encoding='utf-8')
print('Created fresh .env; never commit or share it. No existing deployment modified.')
