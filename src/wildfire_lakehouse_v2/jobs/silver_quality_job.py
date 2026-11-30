"""Read-only Silver quality gate for explicitly versioned fixture outputs."""
from __future__ import annotations

from typing import Any, Mapping

from wildfire_lakehouse_v2.jobs.parquet_inputs import read_fixture_relations
from wildfire_lakehouse_v2.transformations.quality import validate_foreign_key, validate_silver_relations


REQUIRED = {"dim_station", "fact_weather_daily", "fact_fire_detection", "fact_fire_station_daily", "fact_landcover_station", "mart_station_daily"}


def run_silver_quality_fixture(conf: Mapping[str, Any]) -> dict[str, Any]:
    tables, versions, _uris = read_fixture_relations(conf, required=REQUIRED)
    metrics = validate_silver_relations(tables)
    blocking = []
    for table, fields in metrics.items():
        if table == "fact_fire_detection":
            checks = ("duplicate_detection_id",)
        elif table in {"dim_station"}:
            checks = ("null_station_id", "duplicate_station_id")
        elif table in {"fact_weather_daily"}:
            checks = ("null_station_id", "null_date", "duplicate_station_date")
        elif table in {"fact_fire_station_daily", "fact_landcover_station", "mart_station_daily"}:
            checks = tuple(key for key in fields if key.startswith("duplicate_"))
        else:
            checks = ()
        blocking.extend(f"{table}.{field}={fields[field]}" for field in checks if fields.get(field, 0))
    coverage = metrics.get("mart_weather_coverage", {})
    if coverage.get("weather_keys_missing_from_mart", 0) or coverage.get("mart_keys_without_weather", 0):
        blocking.append(f"mart_weather_coverage={coverage}")
    for child_name in ("fact_weather_daily", "fact_landcover_station", "fact_fire_station_daily", "mart_station_daily"):
        child = tables[child_name]
        kept, orphan = validate_foreign_key(child, "station_id", tables["dim_station"], "station_id")
        if len(orphan):
            blocking.append(f"{child_name}.orphan_station_id={len(orphan)}")
    if blocking:
        raise RuntimeError("Silver quality gate failed: " + "; ".join(blocking))
    return {"status": "quality_pass", "input_versions": versions, "metrics": metrics,
            "hms_unmatched_retained": metrics["fact_fire_detection"]["unmatched_station_id"]}
