# WILDFIRE LAKEHOUSE V2 — integration delivery

The original V2 source is preserved with its existing workflow, caches, model tools, tests, original Streamlit app, Compose and requirements. Additional directories: `legacy_source/` (original crawler code for reference, non-operational), `docs/system_audit/` (from docs.zip), `docs/reference_reports/` (supplied source reports), `AGENTS.md`, `docs/BUSINESS_RULES.md`, `docs/DATA_ANALYSIS.md`, `docs/SYSTEMS.md`, `.agents/skills/`, `scripts/audit_delivery.py`.

**Important:** Not a fully production-accepted E2E project. The upstream latest implementation report explicitly labels production ingest handlers and full dashboard parity PARTIAL. This package is designed to support completion without destroying proven functionality. Read `docs/IMPLEMENTATION_STATUS.md`.

Quick review from PowerShell at extracted root:
```powershell
python scripts/audit_delivery.py
$env:PYTHONPATH = (Resolve-Path .\src).Path
python -m pytest -q tests
python -m compileall -q src dags tests scripts wildfire_dashboard.py
```

For existing Compose, MinIO, MLflow, dashboard and bootstrap read the original `README.md`, but treat any previous milestone-only claims as historical. Never copy `.env` credentials into tickets or Git. Do not run the bootstrap again after verified import, and never allow old source crawlers to operate on historical local data implicitly.

## 2026-11-19 source-handler update

Read `docs/RELEASE_NOTES_2026_11_19.md` before using the newly added ingestion and Silver geography extension handlers. It gives the exact operation limits, required approvals, test evidence and unresolved production gates. No background services or user historical data were run to produce this archive.
