"""Offline repository acceptance audit; never triggers crawls, ETL, ML or writes to S3."""
from __future__ import annotations

import ast
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PYROOT = ROOT / "src" / "wildfire_lakehouse_v2"
HANDLERS = ("ingest_gridmet", "ingest_noaa_hms", "ingest_landfire", "ingest_usfs", "ingest_gacc",
            "bronze_validation", "silver_core", "silver_quality", "silver_dashboard_extension",
            "gold_ml", "gold_dashboard", "gold_quality", "batch_inference", "storage_health")


def run():
    required = ["AGENTS.md", "docs/BUSINESS_RULES.md", "docs/DATA_ANALYSIS.md", "docs/SYSTEMS.md",
                "docs/IMPLEMENTATION_STATUS.md", "dags/wildfire_v2_workflows.py", "compose.yaml",
                "wildfire_dashboard.py", "config/feature_columns.json"]
    missing = [name for name in required if not (ROOT / name).is_file()]
    ast.parse((PYROOT / "jobs" / "cli.py").read_text(encoding="utf-8"))
    sources = (PYROOT / "jobs" / "cli.py").read_text(encoding="utf-8")
    # Verify dynamically generated handlers by importing the CLI contract; no job invoked.
    import sys
    sys.path.insert(0, str(ROOT / "src"))
    from wildfire_lakehouse_v2.jobs.cli import JOB_HANDLERS
    unregistered = [name for name in HANDLERS if name not in JOB_HANDLERS]
    features = json.loads((ROOT / "config/feature_columns.json").read_text(encoding="utf-8"))
    if isinstance(features, dict):
        feature_list = features.get("feature_columns", features.get("features", []))
    else:
        feature_list = features
    report = {"documentation_missing": missing, "handlers_unregistered": unregistered,
              "feature_count": len(feature_list), "source_import_only": (ROOT / "legacy_source").exists(),
              "production_e2e_runtime_verified": False,
              "dashboard_numeric_parity_verified": False,
              "status": "offline_contracts_pass" if not missing and not unregistered and len(feature_list) == 207 else "offline_contracts_fail"}
    return report


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=False, indent=2))
    if run()["status"] != "offline_contracts_pass":
        raise SystemExit(1)
