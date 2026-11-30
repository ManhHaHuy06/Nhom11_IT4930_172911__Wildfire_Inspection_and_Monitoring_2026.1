"""Read-only quality gates for explicitly supplied Gold fixture outputs."""
from __future__ import annotations

from typing import Any, Mapping

from wildfire_lakehouse_v2.jobs.fixture_smoke import load_feature_allowlist
from wildfire_lakehouse_v2.jobs.parquet_inputs import read_fixture_relations


ML_REQUIRED = {"gold_ml_station_day_features", "gold_ml_label_index"}
ML_OPTIONAL = {"gold_ml_model_matrix"}
DASHBOARD_KEYS = {
    "gold_system_overview": (),
    "gold_region_daily": ("gacc_id", "date"),
    "gold_forest_daily": ("forest_id", "date"),
    "gold_station_latest": ("station_id",),
    "gold_region_overview": ("gacc_id",),
    "gold_forest_overview": ("forest_id",),
    "gold_region_monthly": ("gacc_id", "year", "month"),
}
DASHBOARD_OPTIONAL = {"gold_prediction_region", "gold_prediction_forest"}


def run_gold_quality_fixture(conf: Mapping[str, Any]) -> dict[str, Any]:
    target = conf.get("quality_target")
    if target == "inference":
        relations, versions, uris = read_fixture_relations(
            conf,
            required={"gold_ml_station_day_features"},
            optional={"dim_station_region_map"},
        )
        features = relations["gold_ml_station_day_features"]
        allowlist = load_feature_allowlist()
        missing = [column for column in ["station_id", "date", *allowlist] if column not in features]
        if missing:
            raise ValueError(f"Gold inference quality gate: missing required fields: {missing}")
        if features[["station_id", "date"]].isna().any().any():
            raise ValueError("Gold inference quality gate: station/date keys may not be null")
        duplicate_count = int(features.duplicated(["station_id", "date"]).sum())
        if duplicate_count:
            raise ValueError(f"Gold inference quality gate: duplicate station-date keys={duplicate_count}")
        unmatched_stations = None
        if "dim_station_region_map" in relations:
            mapping = relations["dim_station_region_map"]
            required_map = {"station_id", "gacc_id", "gacc_name"}
            if not required_map.issubset(mapping.columns):
                raise ValueError("Gold inference quality gate: station-region map schema is incomplete")
            if mapping["station_id"].isna().any() or mapping["station_id"].duplicated().any():
                raise ValueError("Gold inference quality gate: station-region map key is not unique")
            unmatched_stations = int(
                (~features["station_id"].astype(str).isin(mapping["station_id"].astype(str))).sum()
            )
            if unmatched_stations:
                raise ValueError(f"Gold inference quality gate: unmatched feature rows={unmatched_stations}")
            if mapping["gacc_id"].isna().any():
                raise ValueError("Gold inference quality gate: mapped station has null GACC")
        return {
            "status": "quality_pass", "quality_target": "inference",
            "rows": len(features), "features": len(allowlist),
            "duplicate_station_date_keys": duplicate_count,
            "unmatched_station_rows": unmatched_stations,
            "input_versions": versions, "input_uris": uris,
        }
    if target == "ml":
        relations, versions, uris = read_fixture_relations(
            conf, required=ML_REQUIRED, optional=ML_OPTIONAL
        )
        features = relations["gold_ml_station_day_features"]
        labels = relations["gold_ml_label_index"]
        allowlist = load_feature_allowlist()
        missing = [column for column in allowlist if column not in features.columns]
        if missing:
            raise ValueError(f"Gold ML quality gate: missing allowed features: {missing}")
        keys = ["station_id", "date"]
        if features.duplicated(keys).any() or labels.duplicated(keys).any():
            raise ValueError("Gold ML quality gate: duplicate station-date key")
        if set(map(tuple, features[keys].itertuples(index=False, name=None))) != set(
            map(tuple, labels[keys].itertuples(index=False, name=None))
        ):
            raise ValueError("Gold ML feature and label keys do not align")
        if "gold_ml_model_matrix" in relations:
            matrix = relations["gold_ml_model_matrix"]
            if list(matrix.columns) != allowlist:
                raise ValueError("Gold ML model matrix does not match the ordered 207-feature contract")
            forbidden = {"y_fire_next_7d", "target_fire_days_7d", "target_hms_detection_count_7d", "future_days_available"}
            if forbidden.intersection(matrix.columns):
                raise ValueError("Gold ML model matrix contains target/support columns")
        if not labels["y_fire_next_7d"].dropna().isin([0, 1]).all():
            raise ValueError("Gold ML labels must be binary when present")
        metrics = {
            "target": target,
            "feature_rows": len(features),
            "label_rows": len(labels),
            "feature_columns": len(allowlist),
            "class_counts": {str(k): int(v) for k, v in labels["y_fire_next_7d"].value_counts(dropna=False).items()},
        }
    elif target == "dashboard":
        relations, versions, uris = read_fixture_relations(
            conf, required=set(DASHBOARD_KEYS), optional=DASHBOARD_OPTIONAL
        )
        key_by_table = {
            **DASHBOARD_KEYS,
            "gold_prediction_region": ("gacc_id", "prediction_as_of_date", "prediction_run_id", "model_version", "prediction_horizon_days"),
            "gold_prediction_forest": ("forest_id", "prediction_as_of_date", "prediction_run_id", "model_version", "prediction_horizon_days"),
        }
        metrics = {"target": target, "tables": {}}
        for table, frame in relations.items():
            keys = key_by_table[table]
            if keys and frame.duplicated(list(keys)).any():
                raise ValueError(f"Gold Dashboard quality gate: duplicate key in {table}: {keys}")
            metrics["tables"][table] = {"rows": len(frame), "columns": len(frame.columns), "key": list(keys)}
        if len(relations["gold_system_overview"]) != 1:
            raise ValueError("gold_system_overview must have exactly one row")
    else:
        raise ValueError("quality_target must be 'ml' or 'dashboard'")

    return {"status": "quality_pass", "input_versions": versions, "input_uris": uris, "metrics": metrics}
