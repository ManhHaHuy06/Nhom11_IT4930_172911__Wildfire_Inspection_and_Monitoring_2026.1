"""Read-only validation and bounded fixture inference for a legacy XGBoost artifact."""
from __future__ import annotations

import hashlib
import json
import argparse
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

FORBIDDEN_FEATURES = {
    "station_id", "date", "forest_id", "gacc_id", "gacc_name",
    "target_fire_days_7d", "target_hms_detection_count_7d", "y_fire_next_7d",
    "_future_n", "future_days_available", "history_days_available", "_history_n",
    "prediction_run_id", "prediction_as_of_date", "prediction_horizon_days",
    "model_version", "risk_score", "threshold", "risk_flag_at_validation_threshold",
    "risk_level_display_band",
}


def sha256_file(path: Path, chunk_size: int = 8 * 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_ordered_feature_schema(path: Path) -> list[str]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(raw, dict):
        raw = next((raw[key] for key in ("feature_columns", "features", "columns") if key in raw), None)
    if not isinstance(raw, list) or len(raw) != 207:
        raise ValueError("feature schema must be an ordered list of exactly 207 columns")
    if any(not isinstance(name, str) or not name.strip() for name in raw):
        raise ValueError("feature schema contains an empty or non-string field")
    if len(raw) != len(set(raw)):
        raise ValueError("feature schema contains duplicate fields")
    forbidden = FORBIDDEN_FEATURES.intersection(raw)
    if forbidden:
        raise ValueError(f"feature schema contains forbidden target/identifier fields: {sorted(forbidden)}")
    return list(raw)


def load_validation_threshold(path: Path) -> float:
    payload = json.loads(path.read_text(encoding="utf-8"))
    value: Any = payload.get("selected_threshold_from_validation")
    if value is None:
        value = (payload.get("validation") or {}).get("threshold")
    threshold = float(value)
    if not np.isfinite(threshold) or not 0 <= threshold <= 1:
        raise ValueError("evaluation metadata has no valid validation threshold")
    return threshold


@dataclass(frozen=True)
class VerifiedLegacyModel:
    booster: Any
    feature_columns: tuple[str, ...]
    threshold: float
    model_version: str
    model_sha256: str


def load_legacy_model(model_dir: Path) -> VerifiedLegacyModel:
    """Load, but never alter, the existing model and its adjacent contracts."""
    model_path = model_dir / "wildfire_xgb.json"
    feature_path = model_dir / "feature_columns.json"
    metrics_path = model_dir / "evaluation_metrics.json"
    for path in (model_path, feature_path, metrics_path):
        if not path.is_file():
            raise FileNotFoundError(f"required legacy model asset is missing: {path}")

    features = load_ordered_feature_schema(feature_path)
    threshold = load_validation_threshold(metrics_path)
    try:
        import xgboost as xgb
    except ImportError as exc:
        raise RuntimeError("XGBoost is required to load the existing model") from exc
    booster = xgb.Booster()
    booster.load_model(str(model_path))
    count = int(booster.num_features())
    if count != len(features):
        raise ValueError(f"model has {count} inputs but feature schema has {len(features)}")
    stored_names = booster.feature_names
    if stored_names is not None and list(stored_names) != features:
        raise ValueError("stored model feature names/order do not match the feature schema")
    version = "wildfire_xgb_v1"
    return VerifiedLegacyModel(booster, tuple(features), threshold, version, sha256_file(model_path))


def predict_features(model: VerifiedLegacyModel, frame: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    """Predict from the exact ordered allowlist, preserving NULL/NaN semantics."""
    missing = [name for name in model.feature_columns if name not in frame.columns]
    if missing:
        raise ValueError(f"inference input is missing model features: {missing}")
    matrix = frame.loc[:, list(model.feature_columns)].replace([np.inf, -np.inf], np.nan).to_numpy(dtype=np.float32)
    import xgboost as xgb
    dmatrix = xgb.DMatrix(matrix, feature_names=list(model.feature_columns), missing=np.nan)
    scores = np.asarray(model.booster.predict(dmatrix), dtype=np.float32)
    if len(scores) != len(frame) or not np.isfinite(scores).all():
        raise ValueError("model produced non-finite scores or an unexpected number of predictions")
    bands = np.select([scores < .20, scores < .40, scores < .70], ["Low", "Moderate", "High"], default="Very High")
    return scores, bands


def run_synthetic_fixture(model_dir: Path, rows: int = 2, expected_feature_path: Path | None = None) -> dict[str, Any]:
    if not 1 <= rows <= 10:
        raise ValueError("fixture inference is limited to 1..10 synthetic rows")
    model = load_legacy_model(model_dir)
    if expected_feature_path is not None:
        expected = load_ordered_feature_schema(expected_feature_path)
        if list(model.feature_columns) != expected:
            raise ValueError("legacy model feature schema/order differs from the V2 feature contract")
    values = np.zeros((rows, len(model.feature_columns)), dtype=np.float32)
    if rows > 1:
        values[1, 0] = np.nan
    frame = pd.DataFrame(values, columns=model.feature_columns)
    scores, bands = predict_features(model, frame)
    return {
        "status": "fixture_inference_validated",
        "rows": len(scores),
        "feature_count": len(model.feature_columns),
        "model_version": model.model_version,
        "model_sha256": model.model_sha256,
        "threshold_source": "selected_threshold_from_validation",
        "threshold": model.threshold,
        "score_is_calibrated_probability": False,
        "bands": bands.tolist(),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read-only legacy model integrity and synthetic inference check")
    parser.add_argument("--model-dir", type=Path, required=True)
    parser.add_argument("--feature-contract", type=Path, default=Path("config/feature_columns.json"))
    parser.add_argument("--fixture-rows", type=int, default=2)
    args = parser.parse_args(argv)
    result = run_synthetic_fixture(args.model_dir, args.fixture_rows, args.feature_contract)
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
