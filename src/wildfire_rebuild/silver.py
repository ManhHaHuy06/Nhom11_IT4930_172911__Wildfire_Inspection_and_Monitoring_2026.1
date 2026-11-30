"""Wildfire V3 source-specific Silver: forest/station/HMS + GridMET checkpoints.

The 26.5M-row weather join runs later in spark_silver, never in Pandas.
"""
from __future__ import annotations
import os
from pathlib import Path


def build(workspace: Path, start: str, end: str):
    os.environ["DATA_ROOT"] = str(workspace / "data")
    os.environ["START_DATE"] = start
    os.environ["END_DATE"] = end
    # No crawlers and no MTBS: only manually staged Bronze assets.
    from legacy_source import build_silver
    result = build_silver.prepare_source_silver_v3(resume=True)
    base = workspace / "data" / "silver"
    for rel in (
        "dimensions/dim_station.parquet",
        "dimensions/dim_date.parquet",
        "facts/fact_landcover_station.parquet",
        "facts/fact_fire_detection.parquet",
    ):
        if not (base / rel).is_file():
            raise RuntimeError(f"V3 source Silver input missing: {rel}")
    return result
