"""Run bounded inference on a real, small sample of migrated legacy Gold."""
from __future__ import annotations

import os
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
from dotenv import load_dotenv
from pyarrow.fs import S3FileSystem

from wildfire_lakehouse_v2.jobs.fixture_smoke import load_feature_allowlist
from wildfire_lakehouse_v2.transformations.s3_publish import S3FixturePublisher

ROOT = Path(__file__).resolve().parents[1]
PROJECT = ROOT.parent
FEATURE_URI = "s3://wildfire-gold/legacy_import/import_id=audit-initial/gold/ml/gold_ml_station_day_features.parquet"
STATION_URI = "s3://wildfire-gold/legacy_import/import_id=audit-initial/gold/serving_v2/gold_station_latest.parquet"
MAX_SAMPLE_ROWS = 10


def _s3_filesystem() -> S3FileSystem:
    endpoint = os.environ.get("V2_MINIO_ENDPOINT", "http://127.0.0.1:9000")
    return S3FileSystem(
        access_key=os.environ["V2_MINIO_BOOTSTRAP_ACCESS_KEY"],
        secret_key=os.environ["V2_MINIO_BOOTSTRAP_SECRET_KEY"],
        endpoint_override=endpoint.removeprefix("http://").removeprefix("https://"),
        scheme="https" if endpoint.startswith("https://") else "http",
        region=os.environ.get("V2_MINIO_REGION", "us-east-1"),
        force_virtual_addressing=False,
    )


def _sample_features(filesystem: S3FileSystem, allowed_station_ids: set[str]) -> pd.DataFrame:
    allowlist = load_feature_allowlist()
    if len(allowlist) != 207 or len(set(allowlist)) != 207:
        raise ValueError("ordered feature schema must contain exactly 207 unique features")
    required = ["station_id", "date", "forest_id", "latitude", "longitude", *allowlist]
    parquet_path = FEATURE_URI.removeprefix("s3://")
    parquet = pq.ParquetFile(filesystem.open_input_file(parquet_path))
    missing = sorted(set(required) - set(parquet.schema_arrow.names))
    if missing:
        raise ValueError(f"migrated legacy Gold feature table is missing fields: {missing}")

    selected = []
    # Read at most one bounded row group, in small batches and only the columns
    # needed by the legacy inference contract. This never scans the full table.
    for batch in parquet.iter_batches(row_groups=[0], columns=required, batch_size=256, use_threads=False):
        frame = batch.to_pandas()
        dates = pd.to_datetime(frame["date"], errors="coerce")
        mask = dates.ge(pd.Timestamp("2024-01-07")) & frame["station_id"].astype(str).isin(allowed_station_ids)
        matches = frame.loc[mask].copy()
        if not matches.empty:
            selected.append(matches)
            if sum(len(part) for part in selected) >= MAX_SAMPLE_ROWS:
                break
    if not selected:
        raise RuntimeError("no assigned station-day rows after the legacy inference start date in first row group")
    features = pd.concat(selected, ignore_index=True).head(MAX_SAMPLE_ROWS)
    features["date"] = pd.to_datetime(features["date"], errors="raise")
    features = features.sort_values(["station_id", "date"], kind="stable").reset_index(drop=True)
    if features.duplicated(["station_id", "date"]).any():
        raise ValueError("sampled real Gold violates station-date grain")
    return features


def main() -> int:
    load_dotenv(ROOT / ".env", override=False)
    endpoint = os.environ.get("V2_MINIO_ENDPOINT", "http://127.0.0.1:9000")
    os.environ.setdefault("MLFLOW_TRACKING_URI", "http://127.0.0.1:5001")
    os.environ.setdefault("MLFLOW_S3_ENDPOINT_URL", endpoint)
    os.environ.setdefault("AWS_ACCESS_KEY_ID", os.environ["V2_MINIO_RUNTIME_ACCESS_KEY"])
    os.environ.setdefault("AWS_SECRET_ACCESS_KEY", os.environ["V2_MINIO_RUNTIME_SECRET_KEY"])
    os.environ.setdefault("AWS_DEFAULT_REGION", os.environ.get("V2_MINIO_REGION", "us-east-1"))
    filesystem = _s3_filesystem()
    station_path = STATION_URI.removeprefix("s3://")
    station_parquet = pq.ParquetFile(filesystem.open_input_file(station_path))
    station_columns = set(station_parquet.schema_arrow.names)
    required_map = {"station_id", "gacc_id", "gacc_name"}
    if not required_map.issubset(station_columns):
        raise ValueError(f"migrated serving station table lacks {sorted(required_map - station_columns)}")
    station_map = station_parquet.read(columns=sorted(required_map)).to_pandas()
    station_map = station_map.loc[station_map["gacc_id"].notna()].copy()
    station_map["station_id"] = station_map["station_id"].astype(str)
    if station_map["station_id"].duplicated().any():
        raise ValueError("migrated station dimension is not unique by station_id")
    feature_frame = _sample_features(filesystem, set(station_map["station_id"]))
    station_map = station_map.loc[station_map["station_id"].isin(feature_frame["station_id"].astype(str))].copy()

    import boto3
    client = boto3.client(
        "s3", endpoint_url=os.environ.get("V2_MINIO_ENDPOINT", "http://127.0.0.1:9000"),
        aws_access_key_id=os.environ["V2_MINIO_RUNTIME_ACCESS_KEY"],
        aws_secret_access_key=os.environ["V2_MINIO_RUNTIME_SECRET_KEY"],
        region_name=os.environ.get("V2_MINIO_REGION", "us-east-1"),
    )
    publisher = S3FixturePublisher(client, ROOT / "outputs" / "real_sample_inference_state", bucket="wildfire-test-gold")
    source = publisher.publish(
        {"gold_ml_station_day_features": feature_frame, "dim_station_region_map": station_map},
        run_id="migrated-gold-sample-input-v1", output_version="v1",
        input_versions={"gold_ml_station_day_features": "legacy_import-audit-initial", "gold_station_latest": "legacy_import-audit-initial"},
        input_uris={"gold_ml_station_day_features": FEATURE_URI, "gold_station_latest": STATION_URI},
        job_name="sample_legacy_gold_copy", job_version="1", dry_run=False,
    )
    input_prefix = "test_fixture/run_id=migrated-gold-sample-input-v1/version=v1/staged"
    print(
        "REAL_LEGACY_GOLD_SAMPLE_STAGED "
        f"rows={len(feature_frame)} features=207 "
        f"source_manifest={source['manifest_uri']} "
        "namespace=test_fixture"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

