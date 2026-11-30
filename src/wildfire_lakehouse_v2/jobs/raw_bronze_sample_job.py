"""Invoke the bounded raw-Bronze sample CLI from the real Airflow runtime."""
from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any, Mapping


def run_raw_bronze_sample_e2e(conf: Mapping[str, Any]) -> dict[str, Any]:
    script = Path(os.getenv("WILDFIRE_V2_RAW_SAMPLE_SCRIPT", "/opt/wildfire_v2_scripts/run_raw_bronze_sample_e2e.py"))
    if not script.is_file():
        raise FileNotFoundError(f"raw-Bronze fixture CLI is not mounted: {script}")
    args = [
        "python", str(script), "--run-id", str(conf["run_id"]),
        "--output-version", str(conf["output_version"]),
    ]
    if bool(conf["dry_run"]):
        args.append("--dry-run")
    env = os.environ.copy()
    proc = subprocess.run(args, check=False, capture_output=True, text=True, env=env, timeout=240)
    if proc.returncode:
        tail = (proc.stderr or proc.stdout)[-4000:]
        raise RuntimeError(f"raw-Bronze fixture CLI failed exit={proc.returncode}: {tail}")
    try:
        summary = json.loads(proc.stdout)
    except Exception as exc:
        raise RuntimeError("raw-Bronze fixture CLI did not return a JSON result") from exc
    if summary.get("namespace") != "test_fixture" or summary.get("stations", 10**9) > 3:
        raise RuntimeError("raw-Bronze fixture CLI violated namespace/sample bounds")
    if not bool(conf["dry_run"]):
        if summary.get("silver_publish_status") not in {"published_verified", "already_published_verified"}:
            raise RuntimeError("raw-Bronze sample Silver publication was not verified")
        if summary.get("gold_publish_status") not in {"published_verified", "already_published_verified"}:
            raise RuntimeError("raw-Bronze sample Gold publication was not verified")
    return {
        "status": "validated_only" if conf["dry_run"] else "published_verified",
        "run_id": summary["run_id"], "stations": summary["stations"],
        "weather_rows": summary["weather_rows"], "hms_raw_rows": summary["hms_raw_rows"],
        "mart_rows": summary["mart_rows"], "ml_feature_rows": summary["ml_feature_rows"],
        "silver_manifest": summary.get("silver_manifest"),
        "gold_manifest": summary.get("gold_manifest"),
    }
