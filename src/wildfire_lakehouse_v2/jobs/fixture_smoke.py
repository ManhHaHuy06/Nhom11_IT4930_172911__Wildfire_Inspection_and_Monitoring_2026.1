"""Deterministic, synthetic Gold and serving smoke path for Airflow/tests."""
from __future__ import annotations

import json
import os
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Mapping

import pandas as pd

from wildfire_lakehouse_v2.transformations.gold import WEATHER_COLUMNS, build_gold_frames, build_serving_frames


def load_feature_allowlist() -> list[str]:
    configured = os.environ.get("WILDFIRE_V2_CONFIG_DIR")
    contract_path = (Path(configured) / "feature_columns.json") if configured else None
    if contract_path is not None and not contract_path.is_file():
        raise FileNotFoundError(f"configured V2 feature contract not found: {contract_path}")
    contract_path = contract_path or next(
        (parent / "config" / "feature_columns.json" for parent in Path(__file__).resolve().parents if (parent / "config" / "feature_columns.json").is_file()),
        None,
    )
    if contract_path is None:
        raise FileNotFoundError("V2 config/feature_columns.json is not available in this runtime")
    features = json.loads(contract_path.read_text(encoding="utf-8"))
    if len(features) != 207 or len(features) != len(set(features)):
        raise ValueError("packaged feature contract must contain 207 unique ordered columns")
    return features


def fixture_relations() -> tuple[dict[str, pd.DataFrame], list[str]]:
    features = load_feature_allowlist()

    start = date(2024, 1, 1)
    mart_rows = []
    for offset in range(20):
        current = start + timedelta(days=offset)
        row: dict[str, Any] = {
            "station_id": "fixture-station-1",
            "date": current,
            "forest_id": "fixture-forest-1",
            "latitude": 40.0,
            "longitude": -120.0,
            "landfire_value": 130,
            "tree_cover_pct": 30.0,
            "landfire_year": 2024,
            "weather_complete": True,
            "weather_missing_count": 0,
            "weather_qc_flag_count": 0,
            "hms_detection_count": 1 if offset == 10 else 0,
            "hms_total_frp": 7.0 if offset == 10 else None,
        }
        row.update({column: float(10 + offset) for column in WEATHER_COLUMNS})
        mart_rows.append(row)
    detection = {
        "detection_id": "fixture-detection-1",
        "datetime_utc": pd.Timestamp("2024-01-11T12:00:00Z"),
        "date": date(2024, 1, 11),
        "latitude": 40.0,
        "longitude": -120.0,
        "frp": 7.0,
        "station_id": "fixture-station-1",
        "distance_m": 0.0,
        "station_match_method": "nearest_station_within_2000m",
        "station_match_status": "matched",
        "forest_id": "fixture-forest-1",
        "gacc_id": "fixture-gacc-1",
        "source": "NOAA_HMS",
        "satellite": "fixture",
        "method": "fixture",
        "ecosystem": None,
        "source_year": 2024,
    }
    dates = [start + timedelta(days=offset) for offset in range(20)]
    relations: dict[str, pd.DataFrame] = {
        "mart_station_daily": pd.DataFrame(mart_rows),
        "fact_fire_detection": pd.DataFrame([detection]),
        "dim_date": pd.DataFrame({"date": dates}),
        "dim_region": pd.DataFrame({"gacc_id": ["fixture-gacc-1"], "gacc_name": ["Fixture GACC"]}),
        "dim_forest": pd.DataFrame({"forest_id": ["fixture-forest-1"], "forest_name": ["Fixture Forest"]}),
        "dim_station_region_map": pd.DataFrame({"station_id": ["fixture-station-1"], "gacc_id": ["fixture-gacc-1"], "gacc_name": ["Fixture GACC"]}),
        "bridge_forest_gacc": pd.DataFrame({"forest_id": ["fixture-forest-1"], "gacc_id": ["fixture-gacc-1"]}),
        "predictions": pd.DataFrame({
            "station_id": ["fixture-station-1"], "forest_id": ["fixture-forest-1"], "gacc_id": ["fixture-gacc-1"],
            "prediction_as_of_date": [date(2024, 1, 20)], "prediction_run_id": ["fixture-run"],
            "model_version": ["fixture-model"], "prediction_horizon_days": [7], "risk_score": [0.75],
            "risk_flag_at_validation_threshold": [True], "risk_level_display_band": ["High"],
        }),
    }
    return relations, features


def run_fixture_smoke(*, run_id: str, output_version: str, dry_run: bool = True) -> dict[str, Any]:
    """Build core Gold + serving from in-memory fixtures; optionally publish test bucket only."""
    if not run_id or not output_version or any(token in run_id + output_version for token in ("..", "/", "\\")):
        raise ValueError("run_id and output_version must be non-empty safe path segments")
    relations, feature_allowlist = fixture_relations()
    gold = build_gold_frames(relations, feature_allowlist)
    serving = build_serving_frames(relations)
    outputs = {**gold, **serving}

    mart = relations["mart_station_daily"]
    if mart.duplicated(["station_id", "date"]).any():
        raise AssertionError("fixture mart is not unique at station-date grain")
    matrix = gold["gold_ml_model_matrix"]
    if list(matrix.columns) != feature_allowlist or len(matrix.columns) != 207:
        raise AssertionError("fixture feature matrix differs from ordered 207-feature contract")
    if len(gold["gold_ml_station_day_features"]) != 7:
        raise AssertionError("fixture feature output count differs from expected complete history/future rows")
    if not (gold["gold_ml_label_index"]["y_fire_next_7d"] == 1).any():
        raise AssertionError("fixture T+1..T+7 label did not observe the planted future detection")
    region = serving["gold_region_daily"]
    if len(region) != len(relations["dim_date"]):
        raise AssertionError("region daily fixture spine produced unexpected row count")
    if serving["gold_prediction_region"].iloc[0]["stations_over_threshold"] != 1:
        raise AssertionError("fixture risk threshold aggregation mismatch")

    publication = {"status": "validated_only", "tables": sorted(outputs), "row_counts": {name: len(frame) for name, frame in sorted(outputs.items())}}
    if not dry_run:
        endpoint = os.environ.get("V2_MINIO_ENDPOINT")
        access = os.environ.get("V2_MINIO_RUNTIME_ACCESS_KEY")
        secret = os.environ.get("V2_MINIO_RUNTIME_SECRET_KEY")
        if not all((endpoint, access, secret)):
            raise RuntimeError("MinIO fixture publication requires V2_MINIO_ENDPOINT and runtime credentials")
        import boto3
        from wildfire_lakehouse_v2.transformations.s3_publish import S3FixturePublisher

        client = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id=access, aws_secret_access_key=secret, region_name=os.environ.get("V2_MINIO_REGION", "us-east-1"))
        state_dir = Path(os.environ.get("V2_TRANSFORM_STATE_DIR", "/opt/airflow/logs/v2_transform_state"))
        publisher = S3FixturePublisher(client, state_dir, bucket="wildfire-test-gold")
        publication = publisher.publish(
            outputs,
            run_id=run_id,
            input_versions={"fixture_silver": "synthetic-v1"},
            input_uris={"fixture_silver": f"fixture://synthetic/{run_id}/silver"},
            job_name="fixture_gold_smoke",
            job_version="1",
            output_version=output_version,
            dry_run=False,
        )
    return publication


def fixture_airflow_handler(conf: Mapping[str, Any]):
    if conf.get("provenance") != "test_fixture":
        raise ValueError("fixture smoke requires provenance=test_fixture")
    return run_fixture_smoke(run_id=conf["run_id"], output_version=conf["output_version"], dry_run=conf["dry_run"])
