"""Bounded fixture-only batch inference using a verified existing XGBoost model."""
from __future__ import annotations

import json
import os
import tempfile
from datetime import date
from pathlib import Path
from typing import Any, Mapping

import pandas as pd

from wildfire_lakehouse_v2.jobs.fixture_smoke import load_feature_allowlist
from wildfire_lakehouse_v2.jobs.parquet_inputs import read_bounded_fixture_parquet
from wildfire_lakehouse_v2.ml.legacy_model import load_legacy_model, predict_features
from wildfire_lakehouse_v2.ml.registered_model import load_registered_xgboost_model
from wildfire_lakehouse_v2.transformations.s3_publish import S3FixturePublisher

_INPUTS = {"gold_ml_station_day_features", "dim_station_region_map"}
_METADATA = ["station_id", "date", "forest_id", "latitude", "longitude"]


def _require_fixture_source(uri: str, v2_root: Path) -> None:
    if uri.startswith("s3://"):
        from wildfire_lakehouse_v2.storage.uri import ObjectURI
        address = ObjectURI.parse(uri)
        if not address.bucket.startswith("wildfire-test-") or not address.key.startswith("test_fixture/"):
            raise ValueError("fixture inference accepts only wildfire-test-* / test_fixture/ S3 inputs")
        return
    path = Path(uri).expanduser().resolve(strict=True)
    roots = ((v2_root / "tests" / "fixtures").resolve(), (v2_root / "tmp" / "test_fixtures").resolve())
    if not path.is_file() or not any(path == root or root in path.parents for root in roots):
        raise ValueError("local inference inputs must be inside V2 tests/fixtures or tmp/test_fixtures")


def _read(uri: str, *, row_cap: int, byte_cap: int):
    return read_bounded_fixture_parquet(uri, max_rows=row_cap, max_uncompressed_bytes=byte_cap)


def run_batch_inference_fixture(conf: Mapping[str, Any]) -> dict[str, Any]:
    uris = dict(conf.get("input_uris", {}))
    versions = dict(conf.get("input_versions", {}))
    if set(uris) != _INPUTS or set(versions) != _INPUTS:
        raise ValueError(f"inference requires explicit URIs and versions for {sorted(_INPUTS)}")
    v2_root = Path(__file__).resolve().parents[3]
    for uri in uris.values():
        _require_fixture_source(str(uri), v2_root)

    row_cap = int(conf.get("max_input_rows", 10_000))
    byte_cap = int(conf.get("max_uncompressed_bytes", 128 * 1024 * 1024))
    if not 1 <= row_cap <= 10_000 or not 1 <= byte_cap <= 128 * 1024 * 1024:
        raise ValueError("fixture inference limits may not exceed 10,000 rows or 128 MiB per input")
    features = _read(str(uris["gold_ml_station_day_features"]), row_cap=row_cap, byte_cap=byte_cap)
    station_map = _read(str(uris["dim_station_region_map"]), row_cap=row_cap, byte_cap=byte_cap)
    allowlist = load_feature_allowlist()
    if len(allowlist) != 207 or len(allowlist) != len(set(allowlist)):
        raise ValueError("V2 ordered feature allowlist is invalid")
    missing = [column for column in [*_METADATA, *allowlist] if column not in features]
    if missing:
        raise ValueError(f"Gold ML input is missing required metadata/features: {missing}")
    map_columns = ["station_id", "gacc_id", "gacc_name"]
    if any(column not in station_map for column in map_columns):
        raise ValueError(f"station region mapping must contain {map_columns}")
    if station_map["station_id"].isna().any() or station_map["station_id"].duplicated().any():
        raise ValueError("station region mapping must have unique non-null station_id")
    if station_map["gacc_id"].isna().any():
        raise ValueError("station region mapping contains unassigned GACC")
    if features.duplicated(["station_id", "date"]).any():
        raise ValueError("Gold ML feature input is not unique at station-date grain")

    features = features.copy()
    parsed_date = pd.to_datetime(features["date"], errors="coerce")
    invalid_dates = int(parsed_date.isna().sum())
    start_date = pd.Timestamp(date.fromisoformat(str(conf.get("start_date", "2024-01-07"))))
    features["date"] = parsed_date
    features = features.loc[features["date"].notna() & (features["date"] >= start_date)].copy()
    if features.empty:
        raise ValueError("no fixture input rows remain after the legacy inference start-date filter")
    metadata = features[_METADATA].merge(
        station_map[map_columns], on="station_id", how="left", sort=False, validate="many_to_one"
    )
    if metadata["gacc_id"].isna().any():
        raise ValueError("legacy inference rule: every prediction row must map to a GACC")
    model_uri = conf.get("model_uri")
    if model_uri:
        model = load_registered_xgboost_model(str(model_uri), allowlist)
        model_source = str(model_uri)
    else:
        model_dir = Path(str(conf.get("model_dir", ""))).expanduser().resolve(strict=True)
        model = load_legacy_model(model_dir)
        model_source = model_dir.joinpath("wildfire_xgb.json").resolve().as_uri()
    if list(model.feature_columns) != allowlist:
        raise ValueError("existing model feature order differs from V2's ordered 207-feature allowlist")
    scores, bands = predict_features(model, features)
    metadata["prediction_run_id"] = str(conf["run_id"])
    metadata["prediction_as_of_date"] = metadata["date"].dt.strftime("%Y-%m-%d")
    metadata["prediction_horizon_days"] = 7
    metadata["model_version"] = model.model_version
    metadata["risk_score"] = scores
    metadata["threshold"] = model.threshold
    metadata["risk_flag_at_validation_threshold"] = scores >= model.threshold
    metadata["risk_level_display_band"] = bands
    if metadata.duplicated(["station_id", "date"]).any() or len(metadata) != len(scores):
        raise ValueError("inference output violated station-date grain or score row alignment")
    metadata = metadata.sort_values(["station_id", "date"], kind="stable").reset_index(drop=True)

    lineage_uris = {**{key: str(value) for key, value in uris.items()}, "legacy_model": model_source}
    lineage_versions = {**{key: str(value) for key, value in versions.items()}, "legacy_model": model.model_sha256}
    output = {"gold_prediction_station_historical": metadata}
    if bool(conf["dry_run"]):
        with tempfile.TemporaryDirectory(prefix="wildfire_v2_inference_dryrun_") as state_dir:
            publisher = S3FixturePublisher(None, state_dir, bucket="wildfire-test-gold")
            publication = publisher.publish(
                output, run_id=str(conf["run_id"]), input_versions=lineage_versions,
                input_uris=lineage_uris, job_name="batch_inference_fixture", job_version="1",
                output_version=str(conf["output_version"]), dry_run=True,
            )
    else:
        endpoint = os.environ.get("V2_MINIO_ENDPOINT")
        access = os.environ.get("V2_MINIO_RUNTIME_ACCESS_KEY")
        secret = os.environ.get("V2_MINIO_RUNTIME_SECRET_KEY")
        if not all((endpoint, access, secret)):
            raise RuntimeError("fixture inference publication requires V2 MinIO runtime credentials")
        import boto3
        client = boto3.client(
            "s3", endpoint_url=endpoint, aws_access_key_id=access,
            aws_secret_access_key=secret, region_name=os.environ.get("V2_MINIO_REGION", "us-east-1"),
        )
        default_state = (
            Path(os.environ["AIRFLOW_HOME"]) / "logs" / "v2_transform_state"
            if os.environ.get("AIRFLOW_HOME")
            else v2_root / "outputs" / "inference_state"
        )
        state_dir = Path(os.environ.get("V2_TRANSFORM_STATE_DIR", str(default_state)))
        publisher = S3FixturePublisher(client, state_dir, bucket="wildfire-test-gold")
        publication = publisher.publish(
            output, run_id=str(conf["run_id"]), input_versions=lineage_versions,
            input_uris=lineage_uris, job_name="batch_inference_fixture", job_version="1",
            output_version=str(conf["output_version"]), dry_run=False,
        )
    return {
        "status": publication["status"], "rows": len(metadata), "invalid_date_rows": invalid_dates,
        "feature_count": len(allowlist), "model_sha256": model.model_sha256,
        "threshold": model.threshold, "score_is_calibrated_probability": False,
        "publication": publication,
    }
