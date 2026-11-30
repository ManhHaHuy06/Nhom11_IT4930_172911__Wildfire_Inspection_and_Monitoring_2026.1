
"""Wildfire Lakehouse V3 - Forest FRP XGBoost Classification.

Target:
    y_fire_next_7d = 1 if at least one forest-day in t+1..t+7
    has observed valid HMS FRP >= FOREST_FRP_THRESHOLD_MW.

Important:
    This is an observed forest-level FRP activity proxy,
    not independently verified wildfire occurrence.

Input:
    Gold ml/gold_ml_station_day_features
    Exactly 207 features from feature_columns.json.

Output:
    models/fire_classifier.json
    models/feature_columns.json
    models/model_metrics.json
    models/calibration.json
    Gold predictions/station_daily

No recrawling, no Silver rebuild, no additional ML models.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import shutil

from pathlib import Path

LOG = logging.getLogger(__name__)

VERSION = "forest_frp_xgb_v3_1"

TARGET = "y_fire_next_7d"

BANNED = {
    TARGET,
    "target_fire_days_7d",
    "target_hms_detection_count_7d",
    "future_days_available",
    "future_label_known_days",
    "forest_fire_label",
    "forest_total_frp",
    "forest_frp_threshold_mw",
}

# The 7-day label ends at t+7.
# Boundaries leave an embargo to avoid cross-split target overlap.
SPLITS = {
    "train": ("2023-01-01", "2023-12-24"),
    "calibration": ("2024-01-08", "2024-03-31"),
    "threshold": ("2024-04-08", "2024-06-22"),
    "test": ("2024-07-08", "2024-12-24"),
}


def _features(path):
    names = json.loads(
        Path(path).read_text(encoding="utf-8")
    )

    if (
        not isinstance(names, list)
        or len(names) != 207
        or len(set(names)) != 207
    ):
        raise ValueError(
            "Model requires exactly 207 unique feature names"
        )

    if not all(isinstance(x, str) for x in names):
        raise ValueError("Feature names must be strings")

    unsafe = [
        x for x in names
        if x in BANNED
        or x.startswith(("future_", "target_", "y_"))
    ]

    if unsafe:
        raise ValueError(
            "Possible target leakage: " + str(unsafe)
        )

    return names


def _hash_features(names):
    payload = json.dumps(
        names,
        ensure_ascii=False,
        separators=(",", ":"),
    )

    return hashlib.sha256(
        payload.encode("utf-8")
    ).hexdigest()


def _numeric(df, features):
    import numpy as np
    import pandas as pd

    x = df.loc[:, features].apply(
        pd.to_numeric, errors="coerce"
    )

    x = x.replace(
        [np.inf, -np.inf], np.nan
    ).astype("float32")

    return x


def _group_weights(df):
    """Give sampled forest-days approximately equal total weight."""
    import numpy as np

    group_count = (
        df.groupby(
            ["forest_id", "date"],
            dropna=False,
        )["station_id"]
        .transform("size")
        .to_numpy(dtype="float64")
    )

    weight = 1.0 / np.maximum(group_count, 1.0)

    # Keep average weight close to 1 for stable model training.
    weight /= weight.mean()

    return weight.astype("float32")


def _collect_samples(root, features, limits):
    """Deterministic streaming top-hash sample.

    Unlike taking the first N records, this samples across all
    Parquet files. Intermediate memory is bounded by each split cap.
    """
    import numpy as np
    import pandas as pd
    import pyarrow.dataset as ds

    source = (
        root / "data" / "gold"
        / "ml" / "gold_ml_station_day_features"
    )

    dataset = ds.dataset(
        str(source),
        format="parquet",
        partitioning="hive",
    )

    required = [
        "station_id",
        "forest_id",
        "date",
        TARGET,
        *features,
    ]

    missing = set(required) - set(dataset.schema.names)

    if missing:
        raise ValueError(
            f"Gold training dataset missing: {sorted(missing)}"
        )

    # A deterministic 5% candidate rate reduces memory pressure.
    # The smallest hashes are retained globally for each split.
    hash_limit = np.uint64(
        (2**64 - 1) // 20
    )

    pools = {
        key: pd.DataFrame()
        for key in limits
    }

    pending = {
        key: []
        for key in limits
    }

    pending_sizes = {
        key: 0
        for key in limits
    }

    scanned = 0
    candidates = {key: 0 for key in limits}

    def flush(name):
        pieces = []

        if not pools[name].empty:
            pieces.append(pools[name])

        pieces.extend(pending[name])

        if not pieces:
            return

        combined = pd.concat(
            pieces,
            ignore_index=True,
        )

        cap = limits[name]

        if len(combined) > cap:
            combined = combined.nsmallest(
                cap, "_priority", keep="first"
            )

        pools[name] = combined.reset_index(drop=True)
        pending[name] = []
        pending_sizes[name] = 0

    scanner = dataset.scanner(
        columns=required,
        batch_size=8192,
        use_threads=True,
    )

    for record_batch in scanner.to_batches():
        df = record_batch.to_pandas()
        scanned += len(df)

        if df.empty:
            continue

        df["date"] = pd.to_datetime(
            df["date"], errors="coerce"
        )

        df[TARGET] = pd.to_numeric(
            df[TARGET], errors="coerce"
        )

        df = df.loc[
            df["date"].notna()
            & df["station_id"].notna()
            & df["forest_id"].notna()
            & df[TARGET].isin([0, 1])
        ]

        if df.empty:
            continue

        # Stable hash from the logical station-day key.
        priority = pd.util.hash_pandas_object(
            df[["station_id", "date"]],
            index=False,
        ).to_numpy(dtype="uint64")

        keep = priority <= hash_limit

        if not keep.any():
            continue

        df = df.iloc[np.flatnonzero(keep)].copy()
        df["_priority"] = priority[keep]

        for name, (begin, finish) in SPLITS.items():
            subset = df.loc[
                (df["date"] >= pd.Timestamp(begin))
                & (df["date"] <= pd.Timestamp(finish))
            ]

            if subset.empty:
                continue

            # Reduce pandas memory before placing into pools.
            subset = subset.copy()

            for feature in features:
                subset[feature] = pd.to_numeric(
                    subset[feature], errors="coerce"
                ).astype("float32")

            candidates[name] += len(subset)
            pending[name].append(subset)
            pending_sizes[name] += len(subset)

            if pending_sizes[name] >= 16000:
                flush(name)

        if scanned % 1000000 < 8192:
            LOG.info(
                "Scanned approximately %,d Gold rows",
                scanned,
            )

    for name in limits:
        flush(name)

    result = {}

    for name, pool in pools.items():
        if pool.empty:
            raise RuntimeError(
                f"No samples in time split {name}"
            )

        pool = (
            pool.sort_values("_priority")
            .drop(columns=["_priority"])
            .reset_index(drop=True)
        )

        if len(pool) < 100:
            raise RuntimeError(
                f"Not enough observations for {name}"
            )

        if pool[TARGET].nunique() != 2:
            raise RuntimeError(
                f"Split {name} contains only one target class"
            )

        duplicate = pool.duplicated(
            ["station_id", "date"]
        ).any()

        if duplicate:
            raise RuntimeError(
                f"Duplicate station-day keys in split {name}"
            )

        LOG.info(
            "%s: %,d sampled rows, %,d candidate rows",
            name,
            len(pool),
            candidates[name],
        )

        result[name] = pool

    LOG.info("Total scanned Gold rows: %,d", scanned)

    return result, {
        "scanned_rows": scanned,
        "candidate_rows": candidates,
        "sample_rows": {
            k: len(v) for k, v in result.items()
        },
    }


def _calibrated_probability(raw_probability, calibration):
    """Sigmoid calibration on the model log-odds."""
    import numpy as np

    p = np.clip(
        np.asarray(raw_probability, dtype="float64"),
        1e-6,
        1 - 1e-6,
    )

    logit = np.log(p / (1.0 - p))

    z = (
        calibration["coefficient"] * logit
        + calibration["intercept"]
    )

    z = np.clip(z, -60.0, 60.0)

    return 1.0 / (1.0 + np.exp(-z))


def _binary_metrics(y, scores, threshold, weights=None):
    from sklearn.metrics import (
        average_precision_score,
        brier_score_loss,
        confusion_matrix,
        f1_score,
        precision_score,
        recall_score,
        roc_auc_score,
    )

    predictions = (
        scores >= threshold
    ).astype("int32")

    tn, fp, fn, tp = confusion_matrix(
        y,
        predictions,
        labels=[0, 1],
        sample_weight=weights,
    ).ravel()

    precision = precision_score(
        y, predictions,
        sample_weight=weights,
        zero_division=0,
    )

    recall = recall_score(
        y, predictions,
        sample_weight=weights,
        zero_division=0,
    )

    denominator = 4 * precision + recall

    f2 = (
        5 * precision * recall / denominator
        if denominator else 0.0
    )

    return {
        "precision": float(precision),
        "recall": float(recall),
        "f1": float(f1_score(
            y, predictions,
            sample_weight=weights,
            zero_division=0,
        )),
        "f2": float(f2),
        "roc_auc": float(roc_auc_score(
            y, scores,
            sample_weight=weights,
        )),
        "pr_auc": float(average_precision_score(
            y, scores,
            sample_weight=weights,
        )),
        "brier": float(brier_score_loss(
            y, scores,
            sample_weight=weights,
        )),
        "tn": float(tn),
        "fp": float(fp),
        "fn": float(fn),
        "tp": float(tp),
    }


def _atomic_json(path, content):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)

    temp = path.with_suffix(path.suffix + ".tmp")

    temp.write_text(
        json.dumps(
            content,
            ensure_ascii=False,
            indent=2,
            allow_nan=False,
        ),
        encoding="utf-8",
    )

    temp.replace(path)


def train(root: Path, features_path: Path):
    import numpy as np
    import xgboost as xgb

    from sklearn.linear_model import LogisticRegression

    logging.basicConfig(level=logging.INFO)

    root = Path(root)
    features = _features(features_path)

    max_train = int(
        os.getenv("MAX_TRAIN_ROWS", "200000")
    )
    max_valid = int(
        os.getenv("MAX_VALID_ROWS", "80000")
    )
    max_test = int(
        os.getenv("MAX_TEST_ROWS", "80000")
    )

    limits = {
        "train": max_train,
        "calibration": max_valid // 2,
        "threshold": max_valid - max_valid // 2,
        "test": max_test,
    }

    if min(limits.values()) < 100:
        raise ValueError("Sample limits are too small")

    data, sampling = _collect_samples(
        root,
        features,
        limits,
    )

    x = {
        name: _numeric(frame, features)
        for name, frame in data.items()
    }

    y = {
        name: frame[TARGET].astype("int32").to_numpy()
        for name, frame in data.items()
    }

    weights = {
        name: _group_weights(frame)
        for name, frame in data.items()
    }

    train_positive = float(
        weights["train"][y["train"] == 1].sum()
    )

    train_negative = float(
        weights["train"][y["train"] == 0].sum()
    )

    if train_positive <= 0 or train_negative <= 0:
        raise RuntimeError("Invalid training class balance")

    class_ratio = train_negative / train_positive

    LOG.info(
        "Training with %d rows, %d features",
        len(data["train"]),
        len(features),
    )

    model = xgb.XGBClassifier(
        n_estimators=220,
        max_depth=5,
        learning_rate=0.05,
        subsample=0.85,
        colsample_bytree=0.85,
        min_child_weight=5,
        reg_lambda=2.0,
        reg_alpha=0.0,
        max_bin=256,
        objective="binary:logistic",
        eval_metric="logloss",
        tree_method="hist",
        n_jobs=2,
        random_state=42,
        scale_pos_weight=float(class_ratio),
        missing=np.nan,
    )

    model.fit(
        x["train"],
        y["train"],
        sample_weight=weights["train"],
        verbose=False,
    )

    # Calibrate on an independent chronological validation period.
    raw_cal = model.predict_proba(
        x["calibration"]
    )[:, 1]

    raw_cal = np.clip(raw_cal, 1e-6, 1 - 1e-6)

    logit_cal = np.log(
        raw_cal / (1.0 - raw_cal)
    ).reshape(-1, 1)

    calibrator = LogisticRegression(
        max_iter=1000,
        solver="lbfgs",
        random_state=42,
    )

    calibrator.fit(
        logit_cal,
        y["calibration"],
        sample_weight=weights["calibration"],
    )

    calibration = {
        "method": "sigmoid_logit",
        "coefficient": float(calibrator.coef_[0, 0]),
        "intercept": float(calibrator.intercept_[0]),
    }

    # Choose classification threshold on a different validation period.
    raw_threshold = model.predict_proba(
        x["threshold"]
    )[:, 1]

    scores_threshold = _calibrated_probability(
        raw_threshold,
        calibration,
    )

    thresholds = np.linspace(
        0.05, 0.95, 91
    )

    best_threshold = 0.5
    best_f2 = -1.0

    for candidate in thresholds:
        report = _binary_metrics(
            y["threshold"],
            scores_threshold,
            float(candidate),
            weights["threshold"],
        )

        if report["f2"] > best_f2:
            best_f2 = report["f2"]
            best_threshold = float(candidate)

    # The test split is used only once after model,
    # calibration and threshold have been fixed.
    raw_test = model.predict_proba(
        x["test"]
    )[:, 1]

    scores_test = _calibrated_probability(
        raw_test,
        calibration,
    )

    validation_metrics = _binary_metrics(
        y["threshold"],
        scores_threshold,
        best_threshold,
        weights["threshold"],
    )

    test_metrics = _binary_metrics(
        y["test"],
        scores_test,
        best_threshold,
        weights["test"],
    )

    # Also record station-row metrics for comparison.
    station_test_metrics = _binary_metrics(
        y["test"],
        scores_test,
        best_threshold,
    )

    forest_threshold = float(
        os.getenv("FOREST_FRP_THRESHOLD_MW", "100.0")
    )

    metrics = {
        "version": VERSION,
        "model_type": "XGBoostClassifier",
        "feature_count": len(features),
        "feature_sha256": _hash_features(features),
        "label_semantics": (
            "forest_has_observed_HMS_FRP_at_or_above_threshold_"
            "in_any_of_next_7_calendar_days"
        ),
        "frp_threshold_mw": forest_threshold,
        "prediction_horizon_days": 7,
        "prediction_cutoff": "end_of_day_t",
        "train_rows": len(data["train"]),
        "validation_rows": (
            len(data["calibration"])
            + len(data["threshold"])
        ),
        "test_rows": len(data["test"]),
        "calibration_rows": len(data["calibration"]),
        "threshold_selection_rows": len(data["threshold"]),
        "scale_pos_weight": float(class_ratio),
        "threshold": best_threshold,
        "splits": SPLITS,
        "sampling": sampling,
        "validation": validation_metrics,
        "test": test_metrics,
        "test_station_weighted_by_rows": station_test_metrics,
        "interpretation": (
            "Observed forest FRP activity proxy; "
            "not verified wildfire probability."
        ),
    }

    output = root / "models"
    output.mkdir(parents=True, exist_ok=True)

    model_path = output / "fire_classifier.json"
    model.save_model(str(model_path))

    _atomic_json(
        output / "feature_columns.json",
        features,
    )

    _atomic_json(
        output / "calibration.json",
        calibration,
    )

    _atomic_json(
        output / "model_metrics.json",
        metrics,
    )

    LOG.info(
        "TEST F2=%.4f, PR-AUC=%.4f, ROC-AUC=%.4f",
        test_metrics["f2"],
        test_metrics["pr_auc"],
        test_metrics["roc_auc"],
    )

    # MLflow is the experiment registry; model files are also
    # persisted locally for the Airflow inference step.
    try:
        import mlflow

        mlflow.set_tracking_uri(
            os.getenv(
                "MLFLOW_TRACKING_URI",
                "http://mlflow:5000",
            )
        )

        mlflow.set_experiment(
            "wildfire_fresh_rebuild"
        )

        with mlflow.start_run(
            run_name=VERSION
        ):
            mlflow.log_params({
                "model_type": "XGBoostClassifier",
                "n_estimators": 220,
                "max_depth": 5,
                "learning_rate": 0.05,
                "feature_count": 207,
                "frp_threshold_mw": forest_threshold,
                "train_rows": len(data["train"]),
                "test_rows": len(data["test"]),
                "threshold": best_threshold,
            })

            mlflow.log_metrics({
                "test_f2": test_metrics["f2"],
                "test_f1": test_metrics["f1"],
                "test_precision": test_metrics["precision"],
                "test_recall": test_metrics["recall"],
                "test_pr_auc": test_metrics["pr_auc"],
                "test_roc_auc": test_metrics["roc_auc"],
                "test_brier": test_metrics["brier"],
            })

            mlflow.log_artifacts(
                str(output),
                artifact_path="model_bundle",
            )

            mlflow.xgboost.log_model(
                model,
                artifact_path="xgboost_model",
                registered_model_name="wildfire_rebuild_xgb",
            )

        LOG.info("MLflow tracking completed")

    except Exception:
        LOG.exception("MLflow tracking failed")

        if os.getenv("MLFLOW_REQUIRED", "0") == "1":
            raise

    return metrics


def inference(root: Path):
    """Score the latest station-day using the trained forest model."""
    import numpy as np
    import pandas as pd
    import pyarrow as pa
    import pyarrow.parquet as pq
    import pyarrow.dataset as ds
    import xgboost as xgb

    root = Path(root)

    model_dir = root / "models"

    features = _features(
        model_dir / "feature_columns.json"
    )

    metrics = json.loads(
        (model_dir / "model_metrics.json").read_text(
            encoding="utf-8"
        )
    )

    calibration = json.loads(
        (model_dir / "calibration.json").read_text(
            encoding="utf-8"
        )
    )

    if metrics["feature_sha256"] != _hash_features(features):
        raise RuntimeError(
            "Feature contract differs from trained model"
        )

    model = xgb.XGBClassifier()
    model.load_model(
        str(model_dir / "fire_classifier.json")
    )

    source = (
        root / "data" / "gold"
        / "ml" / "gold_ml_station_day_inference"
    )

    dataset = ds.dataset(
        str(source),
        format="parquet",
    )

    expected = [
        "station_id",
        "forest_id",
        "date",
        *features,
    ]

    missing = set(expected) - set(dataset.schema.names)

    if missing:
        raise RuntimeError(
            f"Inference input missing columns: {sorted(missing)}"
        )

    output = (
        root / "data" / "gold"
        / "predictions" / "station_daily"
    )

    # An existing completed output must not be silently replaced.
    if (output / "_SUCCESS").exists():
        files = sorted(output.glob("*.parquet"))

        return sum(
            pq.ParquetFile(p).metadata.num_rows
            for p in files
        )

    if output.exists():
        raise RuntimeError(
            "Incomplete predictions output exists. "
            "Inspect it before retrying: " + str(output)
        )

    staging = (
        root / "data" / "_prediction_work"
        / "station_daily_staging"
    )

    if staging.exists():
        shutil.rmtree(staging)

    staging.mkdir(parents=True, exist_ok=True)

    writer = None
    count = 0

    try:
        for batch in dataset.to_batches(
            columns=expected,
            batch_size=8192,
        ):
            df = batch.to_pandas()

            if df.empty:
                continue

            x = _numeric(df, features)

            raw = model.predict_proba(x)[:, 1]

            scores = _calibrated_probability(
                raw, calibration
            )

            threshold = float(metrics["threshold"])

            ans = df[
                ["station_id", "forest_id", "date"]
            ].copy()

            ans["latitude"] = pd.to_numeric(
                df["latitude"], errors="coerce"
            )

            ans["longitude"] = pd.to_numeric(
                df["longitude"], errors="coerce"
            )

            ans["prediction_as_of_date"] = ans["date"]

            ans["prediction_run_id"] = VERSION
            ans["model_version"] = VERSION

            ans["threshold"] = threshold
            ans["risk_threshold"] = threshold
            ans["risk_score"] = scores.astype("float32")

            ans["risk_flag_at_validation_threshold"] = (
                scores >= threshold
            )

            ans["prediction_horizon_days"] = 7

            ans["risk_level_display_band"] = pd.cut(
                scores,
                bins=[-0.001, 0.20, 0.40, 0.70, 1.001],
                labels=[
                    "Low",
                    "Moderate",
                    "High",
                    "Very High",
                ],
            ).astype(str)

            ans["score_semantics"] = (
                "forest_observed_frp_activity_next_7d"
            )

            table = pa.Table.from_pandas(
                ans,
                preserve_index=False,
            )

            if writer is None:
                writer = pq.ParquetWriter(
                    str(staging / "part-00000.parquet"),
                    table.schema,
                )

            writer.write_table(table)
            count += len(ans)

    finally:
        if writer is not None:
            writer.close()

    if count == 0:
        raise RuntimeError("Inference produced no rows")

    (staging / "_SUCCESS").write_text(
        "",
        encoding="utf-8",
    )

    output.parent.mkdir(parents=True, exist_ok=True)
    staging.rename(output)

    LOG.info("Inference completed: %,d stations", count)

    return count
