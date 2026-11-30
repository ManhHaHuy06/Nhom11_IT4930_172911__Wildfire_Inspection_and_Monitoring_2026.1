"""Bounded geographic Silver dashboard extension using verified V2 spatial rules."""
from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import Mapping

from wildfire_lakehouse_v2.jobs.parquet_inputs import read_fixture_relations
from wildfire_lakehouse_v2.transformations.spatial import assign_station_gacc, build_forest_gacc_bridge
from wildfire_lakehouse_v2.transformations.s3_publish import S3FixturePublisher


def _geo(frame):
    import geopandas as gpd
    from shapely import wkb, wkt

    frame = frame.copy()
    if "geometry" not in frame:
        raise ValueError("Geography input must contain WKB or WKT geometry column")
    if len(frame) and isinstance(frame.geometry.iloc[0], (bytes, memoryview)):
        frame["geometry"] = frame.geometry.apply(lambda v: wkb.loads(bytes(v)) if v is not None else None)
    elif len(frame) and isinstance(frame.geometry.iloc[0], str):
        frame["geometry"] = frame.geometry.map(lambda v: wkt.loads(v) if v else None)
    result = gpd.GeoDataFrame(frame, geometry="geometry", crs="EPSG:4326")
    if not result.geometry.is_valid.all() or result.geometry.isna().any():
        raise ValueError("Silver extension requires prevalidated non-null polygon geometries")
    return result


def run_silver_extension(conf: Mapping) -> dict:
    required = {"dim_station", "dim_forest", "dim_gacc"}
    relations, versions, uris = read_fixture_relations(conf, required=required)
    stations = relations["dim_station"]
    forests = _geo(relations["dim_forest"])
    regions = _geo(relations["dim_gacc"])
    for table, key, frame in (("dim_station", "station_id", stations), ("dim_forest", "forest_id", forests), ("dim_gacc", "gacc_id", regions)):
        if key not in frame or frame[key].isna().any() or frame[key].duplicated().any():
            raise ValueError(f"Invalid Silver extension dimension {table}")
    bridge = build_forest_gacc_bridge(forests, regions)
    station_map = assign_station_gacc(stations, forests, regions)
    if len(station_map) != len(stations):
        raise ValueError("Station region mapping changed station cardinality")
    outputs = {
        "dim_station_region_map": station_map,
        "bridge_forest_gacc": bridge,
        "dim_region": regions.drop(columns="geometry"),
        "dim_forest": forests.drop(columns="geometry"),
    }
    if conf["dry_run"]:
        with tempfile.TemporaryDirectory(prefix="v2_silver_ext_") as tmp:
            return S3FixturePublisher(None, tmp, bucket="wildfire-test-silver").publish(
                outputs, run_id=str(conf["run_id"]), input_versions=versions,
                input_uris=uris, job_name="silver_dashboard_extension",
                job_version=str(conf.get("job_version", "1")),
                output_version=str(conf["output_version"]), dry_run=True)
    import boto3
    endpoint = os.environ["V2_MINIO_ENDPOINT"]
    client = boto3.client("s3", endpoint_url=endpoint,
                          aws_access_key_id=os.environ["V2_MINIO_RUNTIME_ACCESS_KEY"],
                          aws_secret_access_key=os.environ["V2_MINIO_RUNTIME_SECRET_KEY"],
                          region_name=os.getenv("V2_MINIO_REGION", "us-east-1"))
    return S3FixturePublisher(client, Path(os.getenv("V2_TRANSFORM_STATE_DIR", "/opt/airflow/logs/v2_transform_state")), bucket="wildfire-test-silver").publish(
        outputs, run_id=str(conf["run_id"]), input_versions=versions,
        input_uris=uris, job_name="silver_dashboard_extension",
        job_version=str(conf.get("job_version", "1")),
        output_version=str(conf["output_version"]), dry_run=False)
