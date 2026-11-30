# Wildfire acceptance skill
Use for auditing a claimed completed module.
1. Run `python scripts/audit_delivery.py` for static missing-handler overview.
2. Run Python compile and existing tests with `PYTHONPATH=src` in a compatible environment.
3. Compare exact row keys/counts/types and quarantine; use measured table-specific numeric tolerance.
4. Test Airflow DagRun on an isolated fixture MinIO namespace, then controlled real partition.
5. Record PASS / FAIL / NOT RUN separately, with logs and a reproducible command; report incomplete status honestly.
