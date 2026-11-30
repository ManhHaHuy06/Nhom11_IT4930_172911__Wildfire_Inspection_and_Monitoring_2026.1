"""Fixture-scoped Silver core build from explicit canonical source extracts."""
from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import Any, Mapping

import pandas as pd

from wildfire_lakehouse_v2.jobs.parquet_inputs import read_fixture_relations
from wildfire_lakehouse_v2.transformations.quality import validate_foreign_key
from wildfire_lakehouse_v2.transformations.s3_publish import S3FixturePublisher
from wildfire_lakehouse_v2.transformations.silver import (
    apply_weather_quality,
    build_dim_date,
    build_fire_station_daily,
    build_station_daily,
    convert_temperature,
    normalize_utc_naive,
)


REQUIRED_RELATIONS = {"dim_station", "fact_weather_daily_source", "fact_landcover_station", "fact_fire_detection"}


def run_silver_core_fixture(conf: Mapping[str, Any]) -> dict[str, Any]:
    relations, versions, uris = read_fixture_relations(conf, required=REQUIRED_RELATIONS)
    stations = relations["dim_station"]
    weather = relations["fact_weather_daily_source"]
    landcover = relations["fact_landcover_station"]
    detections = relations["fact_fire_detection"]
    if stations["station_id"].duplicated().any():
        raise ValueError("Silver fixture quality gate: dim_station.station_id is not unique")
    if stations["station_id"].isna().any() or weather["station_id"].isna().any():
        raise ValueError("Silver fixture quality gate: station_id must be non-null in station and weather inputs")
    if landcover["station_id"].duplicated().any():
        raise ValueError("Silver fixture quality gate: landcover must be one row per station")
    if "detection_id" not in detections or detections["detection_id"].duplicated().any():
        raise ValueError("Silver fixture quality gate: detection_id must be present and unique")
    for column in ("tmmx", "tmmn"):
        if column not in weather:
            raise ValueError(f"weather input missing required temperature field: {column}")
        attrs = conf.get("temperature_units", {}).get(column, {})
        weather[column], _ = convert_temperature(weather[column], attrs if isinstance(attrs, Mapping) else {"units": attrs})
    weather = normalize_utc_naive(weather)
    _kept_weather, orphan_weather = validate_foreign_key(weather, "station_id", stations, "station_id")
    if len(orphan_weather):
        raise ValueError(f"Silver fixture quality gate: {len(orphan_weather)} weather rows reference unknown stations")
    _kept_landcover, orphan_landcover = validate_foreign_key(landcover, "station_id", stations, "station_id")
    if len(orphan_landcover):
        raise ValueError(f"Silver fixture quality gate: {len(orphan_landcover)} landcover rows reference unknown stations")

    weather_qc = apply_weather_quality(weather)
    fire_daily = build_fire_station_daily(detections)
    mart = build_station_daily(stations, weather_qc.data, landcover, fire_daily)
    if mart.duplicated(["station_id", "date"]).any():
        raise ValueError("Silver fixture quality gate: station-date mart key is not unique")
    if len(mart) != len(weather_qc.data):
        raise ValueError("Silver fixture quality gate: weather-led left join changed weather row count")
    start = pd.to_datetime(weather_qc.data["date"]).min()
    end = pd.to_datetime(weather_qc.data["date"]).max()
    dim_date = build_dim_date(start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d"))
    outputs = {
        "dim_station": stations,
        "fact_landcover_station": landcover,
        "fact_weather_daily": weather_qc.data,
        "fact_fire_detection": detections,
        "fact_fire_station_daily": fire_daily,
        "mart_station_daily": mart,
        "dim_date": dim_date,
    }
    if not weather_qc.quarantine.empty:
        outputs["weather_quarantine"] = weather_qc.quarantine

    if conf["dry_run"]:
        with tempfile.TemporaryDirectory(prefix="wildfire_v2_silver_dryrun_") as state_dir:
            publisher = S3FixturePublisher(None, state_dir, bucket="wildfire-test-silver")
            return publisher.publish(
                outputs, run_id=str(conf["run_id"]), input_versions=versions,
                input_uris=uris, job_name="silver_core_fixture",
                job_version=str(conf.get("job_version", "1")),
                output_version=str(conf["output_version"]), dry_run=True,
            )
    endpoint = os.environ.get("V2_MINIO_ENDPOINT")
    access = os.environ.get("V2_MINIO_RUNTIME_ACCESS_KEY")
    secret = os.environ.get("V2_MINIO_RUNTIME_SECRET_KEY")
    if not all((endpoint, access, secret)):
        raise RuntimeError("fixture Silver publication requires configured V2 MinIO runtime credentials")
    import boto3
    client = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id=access,
                          aws_secret_access_key=secret, region_name=os.environ.get("V2_MINIO_REGION", "us-east-1"))
    publisher = S3FixturePublisher(
        client, Path(os.environ.get("V2_TRANSFORM_STATE_DIR", "/opt/airflow/logs/v2_transform_state")),
        bucket="wildfire-test-silver",
    )
    return publisher.publish(
        outputs, run_id=str(conf["run_id"]), input_versions=versions,
        input_uris=uris, job_name="silver_core_fixture",
        job_version=str(conf.get("job_version", "1")),
        output_version=str(conf["output_version"]), dry_run=False,
    )
