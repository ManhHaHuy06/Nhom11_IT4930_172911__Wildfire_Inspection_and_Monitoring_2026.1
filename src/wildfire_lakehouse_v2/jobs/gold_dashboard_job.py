"""Bounded fixture-only Gold serving build and immutable publication."""
from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import Any, Mapping

from wildfire_lakehouse_v2.jobs.parquet_inputs import read_fixture_relations
from wildfire_lakehouse_v2.transformations.gold import build_serving_frames


REQUIRED_RELATIONS = {
    "mart_station_daily", "fact_fire_detection", "dim_date", "dim_region",
    "dim_forest", "dim_station_region_map", "bridge_forest_gacc",
}


def run_gold_dashboard_job(conf: Mapping[str, Any]) -> dict[str, Any]:
    relations, versions, uris = read_fixture_relations(conf, required=REQUIRED_RELATIONS, optional={"predictions"})
    outputs = build_serving_frames(relations)
    key_by_table = {
        "gold_region_daily": ("gacc_id", "date"),
        "gold_forest_daily": ("forest_id", "date"),
        "gold_station_latest": ("station_id",),
        "gold_region_overview": ("gacc_id",),
        "gold_forest_overview": ("forest_id",),
        "gold_region_monthly": ("gacc_id", "year", "month"),
    }
    for table, keys in key_by_table.items():
        frame = outputs.get(table)
        if frame is None or frame.duplicated(list(keys)).any():
            raise ValueError(f"Gold Dashboard quality gate failed for {table} candidate key {keys}")
    if len(outputs.get("gold_system_overview", ())) != 1:
        raise ValueError("gold_system_overview must contain one system-level row")

    from wildfire_lakehouse_v2.transformations.s3_publish import S3FixturePublisher

    client = None
    if not conf["dry_run"]:
        endpoint = os.environ.get("V2_MINIO_ENDPOINT")
        access = os.environ.get("V2_MINIO_RUNTIME_ACCESS_KEY")
        secret = os.environ.get("V2_MINIO_RUNTIME_SECRET_KEY")
        if not all((endpoint, access, secret)):
            raise RuntimeError("fixture Gold publication requires configured V2 MinIO runtime credentials")
        import boto3
        client = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id=access,
                              aws_secret_access_key=secret, region_name=os.environ.get("V2_MINIO_REGION", "us-east-1"))
    if conf["dry_run"]:
        with tempfile.TemporaryDirectory(prefix="wildfire_v2_gold_serving_dryrun_") as state_dir:
            publisher = S3FixturePublisher(client, state_dir, bucket="wildfire-test-gold")
            return publisher.publish(
                outputs, run_id=str(conf["run_id"]), input_versions=versions,
                input_uris=uris, job_name="gold_dashboard_serving",
                job_version=str(conf.get("job_version", "1")),
                output_version=str(conf["output_version"]), dry_run=True,
            )
    publisher = S3FixturePublisher(
        client, Path(os.environ.get("V2_TRANSFORM_STATE_DIR", "/opt/airflow/logs/v2_transform_state")),
        bucket="wildfire-test-gold",
    )
    return publisher.publish(
        outputs, run_id=str(conf["run_id"]), input_versions=versions,
        input_uris=uris, job_name="gold_dashboard_serving",
        job_version=str(conf.get("job_version", "1")),
        output_version=str(conf["output_version"]), dry_run=False,
    )
