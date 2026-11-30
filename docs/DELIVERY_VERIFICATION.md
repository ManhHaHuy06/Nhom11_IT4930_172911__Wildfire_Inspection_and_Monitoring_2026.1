# Delivery verification — 2026-11-19

## Verified in artifact build environment

- `python -m pytest -q tests`: **10 passed** (contract and small domain behavior tests).
- `python -m compileall -q src legacy_source dags scripts wildfire_dashboard.py dashboard_fresh.py`: **passed**.
- YAML parse of Compose, module inventory, 207-feature allowlist and absence of `.env` were inspected.
- ZIP is checked with `ZipFile.testzip()` and excludes `__pycache__`, `.pytest_cache`, local secrets, venv and user datasets.

## Not verified here

- Actual Docker Compose boot and Airflow DagRun.
- Full 2023–2024 NetCDF / TIFF / HMS processing at scale through PySpark.
- End-to-end table schema, spatial identity, and numeric parity versus earlier Silver/Gold baseline.
- MLflow model training, inference and actual Dashboard V2 interaction/KPI parity.

**Status**: deliverable implementation source to run and validate on user's machine, not a certified production release. On errors, follow `docs/ACCEPTANCE.md` and preserve all old V2 data. Source inputs are manually uploaded to fresh MinIO Bronze; no crawler is invoked.
