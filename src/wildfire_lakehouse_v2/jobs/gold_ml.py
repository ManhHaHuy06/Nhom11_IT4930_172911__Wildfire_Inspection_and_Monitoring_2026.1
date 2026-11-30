"""Station-hash Gold ML partition transformation with complete ROWS context."""
from __future__ import annotations

from typing import Mapping, Sequence

import pandas as pd

from wildfire_lakehouse_v2.jobs.partition_runner import PartitionOutput
from wildfire_lakehouse_v2.transformations.gold import build_gold_frames


_DETECTION_COLUMNS = {
    "detection_id": "object",
    "datetime_utc": "datetime64[ns, UTC]",
    "date": "datetime64[ns]",
    "latitude": "float64",
    "longitude": "float64",
    "frp": "float64",
    "station_id": "object",
    "distance_m": "float64",
    "station_match_method": "object",
    "station_match_status": "object",
    "forest_id": "object",
    "gacc_id": "object",
    "source": "object",
    "satellite": "object",
    "method": "object",
    "ecosystem": "object",
    "source_year": "int32",
}


def transform_gold_ml_station_partition(
    inputs: Mapping[str, object],
    partition_id: int,
    *,
    feature_allowlist: Sequence[str],
) -> PartitionOutput:
    """Build feature and label outputs for complete station histories only.

    HMS detections are not joined here: the legacy feature computation derives
    fire history/targets from station-day HMS aggregates already in mart. The
    separate detection/global Gold job must retain unmatched HMS observations.
    """
    if partition_id < 0 or "mart_station_daily" not in inputs:
        raise ValueError("valid partition_id and mart_station_daily input are required")
    mart = inputs["mart_station_daily"]
    if mart.empty:
        empty = pd.DataFrame(columns=["station_id", "date", "forest_id", "y_fire_next_7d", "target_fire_days_7d", "target_hms_detection_count_7d", "history_days_available", "future_days_available"])
        features = pd.DataFrame(columns=["station_id", "date"])
        return PartitionOutput(features, key_complete=True, artifacts={"gold_ml_label_index": empty})
    if mart["station_id"].isna().any():
        raise ValueError("station-hash ML partition cannot contain null station_id")
    if mart.duplicated(["station_id", "date"]).any():
        raise ValueError("station partition violates station_id + date grain")
    empty_detection = pd.DataFrame({name: pd.Series(dtype=dtype) for name, dtype in _DETECTION_COLUMNS.items()})
    gold = build_gold_frames(
        {"mart_station_daily": mart, "fact_fire_detection": empty_detection},
        list(feature_allowlist),
    )
    features = gold["gold_ml_station_day_features"]
    labels = gold["gold_ml_label_index"]
    if features.duplicated(["station_id", "date"]).any() or labels.duplicated(["station_id", "date"]).any():
        raise AssertionError("Gold ML output is not unique at station-date grain")
    if len(features) != len(labels) or not features[["station_id", "date"]].reset_index(drop=True).equals(labels[["station_id", "date"]].reset_index(drop=True)):
        raise AssertionError("Gold ML feature and label keys differ")
    return PartitionOutput(features, key_complete=True, artifacts={"gold_ml_label_index": labels})
