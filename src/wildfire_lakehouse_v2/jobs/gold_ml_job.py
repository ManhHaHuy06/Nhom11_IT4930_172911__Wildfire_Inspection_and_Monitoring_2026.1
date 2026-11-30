"""Executable bounded Gold ML station-partition job for fixture snapshots."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Mapping

from wildfire_lakehouse_v2.jobs.arrow_partition_reader import ArrowStationPartitionReader
from wildfire_lakehouse_v2.jobs.fixture_smoke import load_feature_allowlist
from wildfire_lakehouse_v2.jobs.gold_ml import transform_gold_ml_station_partition
from wildfire_lakehouse_v2.jobs.partition_runner import PartitionJobSpec, PartitionOutput, execute_arrow_station_partitions
from wildfire_lakehouse_v2.storage.uri import ObjectURI


class _DryRunCommitter:
    def __init__(self, input_uris, input_versions):
        self.input_uris = dict(input_uris)
        self.input_versions = dict(input_versions)

    def stage_partition(self, *_args, **_kwargs):
        raise RuntimeError("dry-run committer cannot stage output")

    def commit_manifest(self, *_args, **_kwargs):
        raise RuntimeError("dry-run committer cannot publish a manifest")


def run_gold_ml_partition_job(conf: Mapping[str, Any]) -> dict[str, Any]:
    required = {"input_uris", "input_versions", "complete_snapshot_dependencies", "partition_count", "max_partition_rows"}
    missing = required - set(conf)
    if missing:
        raise ValueError(f"gold_ml requires explicit configuration: {sorted(missing)}")
    input_uris = dict(conf["input_uris"])
    input_versions = dict(conf["input_versions"])
    if set(input_uris) != {"mart_station_daily"}:
        raise ValueError("station-hash Gold ML job currently accepts only the mart_station_daily snapshot")
    if set(input_versions) != set(input_uris):
        raise ValueError("every Gold ML input URI requires an explicit snapshot version")
    for uri in input_uris.values():
        if str(uri).startswith("s3://"):
            address = ObjectURI.parse(str(uri))
            if not address.bucket.startswith("wildfire-test-") or not address.key.startswith("test_fixture/"):
                raise ValueError("fixture Gold ML input must use a wildfire-test-* bucket and test_fixture/ prefix")
    partition_count = int(conf["partition_count"])
    max_rows = int(conf["max_partition_rows"])
    if max_rows < 1:
        raise ValueError("max_partition_rows must be positive")
    reader = ArrowStationPartitionReader(
        input_uris=input_uris,
        input_versions=input_versions,
        complete_snapshot_dependencies=frozenset(conf["complete_snapshot_dependencies"]),
        partition_count=partition_count,
        s3_options={
            "endpoint_url": os.environ.get("V2_MINIO_ENDPOINT"),
            "access_key": os.environ.get("V2_MINIO_RUNTIME_ACCESS_KEY"),
            "secret_key": os.environ.get("V2_MINIO_RUNTIME_SECRET_KEY"),
            "region": os.environ.get("V2_MINIO_REGION", "us-east-1"),
            "scheme": "https" if str(os.environ.get("V2_MINIO_ENDPOINT", "")).startswith("https://") else "http",
        },
        batch_size=int(conf.get("arrow_batch_size", 32768)),
    )
    selected = conf.get("selected_partitions", list(range(partition_count)))
    selected = tuple(sorted({int(item) for item in selected}))
    if not selected or any(item < 0 or item >= partition_count for item in selected):
        raise ValueError("selected_partitions must contain valid partition indices")
    feature_allowlist = load_feature_allowlist()
    spec = PartitionJobSpec(
        job_name="gold_ml_station_day",
        job_version=str(conf.get("job_version", "1")),
        run_id=str(conf["run_id"]),
        output_version=str(conf["output_version"]),
        dependencies=("mart_station_daily",),
        order_by=("station_id", "date"),
        max_partition_rows=max_rows,
        partition_strategy="station_hash",
        partition_key=("station_id",),
        partition_count=partition_count,
        input_order_by=(("mart_station_daily", ("station_id", "date")),),
        row_window_preceding=6,
        row_window_following=7,
    )

    def transform(inputs, partition_id):
        return transform_gold_ml_station_partition(inputs, partition_id, feature_allowlist=feature_allowlist)

    def quality(output: PartitionOutput, _partition_id: int):
        if output.frame.duplicated(["station_id", "date"]).any():
            raise ValueError("Gold ML quality gate: duplicate station-date feature key")
        if len(output.frame) != len(output.artifacts.get("gold_ml_label_index", ())):
            raise ValueError("Gold ML quality gate: feature/label row count differs")
        missing_features = [column for column in feature_allowlist if column not in output.frame.columns]
        if missing_features:
            raise ValueError(f"Gold ML quality gate: missing allowlisted features: {missing_features}")

    dry_run = bool(conf["dry_run"])
    if dry_run:
        committer = _DryRunCommitter(input_uris, input_versions)
    else:
        endpoint = os.environ.get("V2_MINIO_ENDPOINT")
        access = os.environ.get("V2_MINIO_RUNTIME_ACCESS_KEY")
        secret = os.environ.get("V2_MINIO_RUNTIME_SECRET_KEY")
        if not all((endpoint, access, secret)):
            raise RuntimeError("test fixture publication requires configured V2 MinIO runtime credentials")
        import boto3
        from wildfire_lakehouse_v2.transformations.s3_publish import S3PartitionCommitter

        client = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id=access,
                              aws_secret_access_key=secret, region_name=os.environ.get("V2_MINIO_REGION", "us-east-1"))
        committer = S3PartitionCommitter(
            client,
            Path(os.environ.get("V2_TRANSFORM_STATE_DIR", "/opt/airflow/logs/v2_transform_state")),
            bucket="wildfire-test-gold", run_id=str(conf["run_id"]),
            output_version=str(conf["output_version"]), job_name=spec.job_name,
            job_version=spec.job_version, input_versions=input_versions,
            input_uris=input_uris,
        )
    return execute_arrow_station_partitions(
        spec=spec,
        selected_partitions=selected,
        reader=reader,
        committer=committer,
        table_name="gold_ml_station_day_features",
        transform=transform,
        quality_gates=(quality,),
        dry_run=dry_run,
    )
