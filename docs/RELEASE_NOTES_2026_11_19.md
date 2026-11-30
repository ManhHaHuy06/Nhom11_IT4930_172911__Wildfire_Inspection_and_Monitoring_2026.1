# Release notes — V2 extended source adapters and contract package

## Scope and result

This package is a source-code deliverable, not an accepted operational deployment. It extends the existing V2 repository; the current legacy data, Docker volumes, Gold objects, MLflow versions and Streamlit UI are **not** modified.

### Newly executable handlers

- `ingest_gridmet`: approved, explicit year/variable GridMET NetCDF URL acquisition; raw source files stored immutably in MinIO Bronze.
- `ingest_noaa_hms`: approved, explicit annual NOAA HMS ZIP acquisition (normalization is a distinct Silver job, **not** implied by upload).
- `ingest_usfs`: official archive download or approved local source file; canonical geometry processing still required downstream.
- `ingest_gacc`: ArcGIS ObjectID/GeoJSON acquisition with completeness check and failed-batch refusal, or approved local source file.
- `ingest_landfire`: at most 3 explicit forest AOIs/run, async submit/status/download, or approved local source files; tree-only raster extraction still required downstream.
- `silver_dashboard_extension`: bounded `test_fixture` geometry bridge/station map transformation with immutable output publication.
- `storage_health`: read-only MinIO bucket existence check.

For all five ingestion handlers: immutable versioned prefixes, explicit user/run version, bounded input counts, content SHA256 readback, create-only writes, completeness manifest last. The non-dry-run *production* ingestion path additionally requires environment `V2_PRODUCTION_WRITES_APPROVED=YES` and for local source files `V2_APPROVED_INPUT_ROOT`.

### Inherited working code (kept)

Current V2 transformations, Gold ML features, batch model inference, dashboard-cache integration, Docker Compose, Airflow DAG skeleton, bootstrap copy-only importer and reports remain included. No unnecessary retraining or historical recrawl was run.

### Acceptance evidence generated here

- Python compileall on `src` succeeded.
- 44 selected focused tests passed, 1 skipped (test command below). This is an **offline** code-unit result, not an end-to-end pipeline result.
- All registered DAG handler names present and 207 feature config columns inspected by `scripts/acceptance_check.py`.
- Full test collection is blocked in this container by missing PyArrow and DuckDB; dependency installation failed because network package access was unavailable.

### What is **not** accepted yet

1. Full normalized raw geography/HMS/LANDFIRE → Silver transformation driven from new Pipeline MinIO snapshot (only existing bounded sample job demonstrated previously).
2. Complete multi-partition Silver/Gold processing on the actual full dataset; source and spatial match value/row parity cannot be asserted here.
3. Production Gold predictions from pinned MLflow on the full snapshot and value-level Dashboard parity for all pages/filters.
4. A new, full production Airflow chain; the production transform/inference gate remains intentionally blocked to avoid corrupting historical output.
5. Runtime Compose health, persistent storage backup/restore, runtime credentials and actual S3 conditional-write/readback on the user's Windows host.

Do **not** describe this package as a fully accepted production system until all five acceptance items pass with actual run manifests and evidence on the user's environment.

## Offline checks

From project root with a Python environment satisfying `requirements-runtime.txt` and `requirements-dev.txt`:

```powershell
$env:PYTHONPATH = "$PWD\src;$PWD"
python scripts/acceptance_check.py
python -m pytest -q tests
python -m compileall -q src dags scripts tests
```

In a minimal offline container (without PyArrow) use only this contract subset:

```powershell
python -m pytest -q tests/test_source_ingestion_contracts.py tests/test_adapters_and_contracts.py tests/test_airflow_definitions.py tests/test_delivery_contracts.py tests/test_object_uri.py
```

Example no-network planning call:

```powershell
$env:PYTHONPATH = "$PWD\src"
python -m wildfire_lakehouse_v2.jobs.cli ingest_gridmet --config config/ingest_gridmet_dryrun.example.json
```

No task performs an unapproved historical bootstrap or retraining.
