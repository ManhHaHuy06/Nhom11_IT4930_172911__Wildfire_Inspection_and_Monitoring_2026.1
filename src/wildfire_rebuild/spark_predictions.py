
"""Wildfire Lakehouse V3 - Spark Prediction Serving.

Convert station-level XGBoost inference results into:
  - Station prediction serving
  - GACC prediction aggregates
  - Forest prediction aggregates

The model predicts observed forest HMS-FRP activity above
the configured threshold during t+1 ... t+7.

IMPORTANT:
- These are model scores, not confirmed wildfire probabilities.
- Do not sum station probabilities.
- Do not multiply stations through forest/GACC overlap joins.
- Preserve the existing V2 serving table names.
- Reuse the existing trained model and inference outputs.
"""

from __future__ import annotations

import json
import logging
import math
import shutil

from pathlib import Path

from .spark_gold import session

LOG = logging.getLogger(__name__)

VERSION = "spark_predictions_v3_1"

STATION_TABLE = (
    "prediction/gold_prediction_station_historical"
)

REGION_TABLE = "gold_prediction_region"
FOREST_TABLE = "gold_prediction_forest"


def _required(df, columns, name):
    missing = sorted(set(columns) - set(df.columns))

    if missing:
        raise ValueError(
            f"{name} is missing columns: {missing}"
        )


def _assert_unique(df, columns, name):
    from pyspark.sql import functions as F

    duplicated = (
        df.groupBy(*columns)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicated:
        raise RuntimeError(
            f"{name} contains duplicated keys: {columns}"
        )


def _write_completed(df, target, required_columns):
    """Publish one table using staging and a Spark success marker."""
    target = Path(target)

    if (target / "_SUCCESS").exists():
        # Do not silently reuse a legacy output with an old schema.
        existing = df.sparkSession.read.parquet(str(target))

        _required(
            existing,
            required_columns,
            str(target),
        )

        LOG.info("SKIP completed prediction table: %s", target)
        return

    staging = target.parent / (
        "_staging_" + target.name
    )

    if staging.exists():
        shutil.rmtree(staging)

    staging.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    # 36,276 station predictions and small grouped products:
    # two output partitions are sufficient for the current baseline.
    df.coalesce(2).write.mode(
        "errorifexists"
    ).parquet(str(staging))

    if not (staging / "_SUCCESS").exists():
        raise RuntimeError(
            f"Incomplete prediction write: {staging}"
        )

    if target.exists():
        # Only a target without _SUCCESS reaches this branch.
        shutil.rmtree(target)

    staging.rename(target)

    LOG.info("COMPLETE: %s", target)


def _validate_predictions(pred):
    from pyspark.sql import functions as F

    required = [
        "station_id",
        "forest_id",
        "date",
        "prediction_as_of_date",
        "prediction_run_id",
        "model_version",
        "prediction_horizon_days",
        "risk_score",
        "risk_threshold",
        "risk_flag_at_validation_threshold",
        "risk_level_display_band",
        "latitude",
        "longitude",
    ]

    _required(pred, required, "Station inference")

    pred = (
        pred.withColumn(
            "prediction_as_of_date",
            F.to_date("prediction_as_of_date"),
        )
        .withColumn(
            "date",
            F.to_date("date"),
        )
        .withColumn(
            "risk_score",
            F.col("risk_score").cast("double"),
        )
        .withColumn(
            "risk_threshold",
            F.col("risk_threshold").cast("double"),
        )
        .withColumn(
            "prediction_horizon_days",
            F.col("prediction_horizon_days").cast("int"),
        )
    )

    _assert_unique(
        pred,
        [
            "station_id",
            "prediction_as_of_date",
            "prediction_run_id",
            "model_version",
        ],
        "Station predictions",
    )

    invalid = pred.filter(
        F.col("station_id").isNull()
        | F.col("forest_id").isNull()
        | F.col("prediction_as_of_date").isNull()
        | F.col("date").isNull()
        | (
            F.col("date")
            != F.col("prediction_as_of_date")
        )
        | F.col("prediction_run_id").isNull()
        | F.col("model_version").isNull()
        | F.col("risk_score").isNull()
        | F.isnan("risk_score")
        | (F.col("risk_score") < 0)
        | (F.col("risk_score") > 1)
        | F.col("risk_threshold").isNull()
        | F.isnan("risk_threshold")
        | (F.col("risk_threshold") < 0)
        | (F.col("risk_threshold") > 1)
        | F.col("prediction_horizon_days").isNull()
        | (F.col("prediction_horizon_days") != 7)
        | F.col("risk_flag_at_validation_threshold").isNull()
        | (
            F.col("risk_flag_at_validation_threshold").cast("boolean")
            != (
                F.col("risk_score")
                >= F.col("risk_threshold")
            )
        )
    )

    if invalid.limit(1).count():
        raise RuntimeError(
            "Invalid station prediction data. "
            "Check dates, scores, thresholds and model metadata."
        )

    pred = (
        pred.withColumn(
            "forecast_start_date",
            F.date_add(
                F.col("prediction_as_of_date"), 1
            ),
        )
        .withColumn(
            "forecast_end_date",
            F.date_add(
                F.col("prediction_as_of_date"),
                F.col("prediction_horizon_days"),
            ),
        )
        .withColumn(
            "forecast_window_label",
            F.concat(
                F.date_format(
                    "forecast_start_date",
                    "yyyy-MM-dd",
                ),
                F.lit(" / "),
                F.date_format(
                    "forecast_end_date",
                    "yyyy-MM-dd",
                ),
            ),
        )
        .withColumn(
            "prediction_target",
            F.lit(
                "forest_observed_HMS_FRP_activity_next_7d"
            ),
        )
    )

    return pred


def _station_region_mapping(spark, silver):
    from pyspark.sql import functions as F

    source = (
        silver
        / "dashboard_v2"
        / "dim_station_region_map.parquet"
    )

    mapping = spark.read.parquet(str(source))

    _required(
        mapping,
        ["station_id", "gacc_id", "gacc_name"],
        "Station GACC mapping",
    )

    mapping = mapping.select(
        "station_id",
        "gacc_id",
        "gacc_name",
    ).distinct()

    # A station should not turn into multiple predictions
    # just because its forest intersects multiple GACCs.
    _assert_unique(
        mapping,
        ["station_id"],
        "Station GACC mapping",
    )

    return F.broadcast(mapping)


def _aggregated_predictions(pred, key):
    from pyspark.sql import functions as F

    grouping = [
        key,
        "prediction_as_of_date",
        "prediction_run_id",
        "model_version",
        "prediction_horizon_days",
        "forecast_start_date",
        "forecast_end_date",
    ]

    if key == "gacc_id":
        grouping.insert(1, "gacc_name")

    data = pred.filter(
        F.col(key).isNotNull()
    )

    result = data.groupBy(*grouping).agg(
        F.count("*").alias("station_count"),

        F.countDistinct("station_id").alias(
            "unique_station_count"
        ),

        F.avg("risk_score").alias(
            "mean_risk_score"
        ),

        F.expr(
            "percentile_approx("
            "risk_score, 0.50, 10000)"
        ).alias("median_risk_score"),

        F.expr(
            "percentile_approx("
            "risk_score, 0.90, 10000)"
        ).alias("p90_risk_score"),

        F.expr(
            "percentile_approx("
            "risk_score, 0.95, 10000)"
        ).alias("p95_risk_score"),

        F.min("risk_score").alias(
            "min_risk_score"
        ),

        F.max("risk_score").alias(
            "max_risk_score"
        ),

        F.stddev_pop("risk_score").alias(
            "std_risk_score"
        ),

        F.sum(
            F.when(
                F.col(
                    "risk_flag_at_validation_threshold"
                ).cast("boolean"),
                1,
            ).otherwise(0)
        ).alias("stations_over_threshold"),

        F.sum(
            F.when(
                F.col("risk_level_display_band")
                == "Low",
                1,
            ).otherwise(0)
        ).alias("low_station_count"),

        F.sum(
            F.when(
                F.col("risk_level_display_band")
                == "Moderate",
                1,
            ).otherwise(0)
        ).alias("moderate_station_count"),

        F.sum(
            F.when(
                F.col("risk_level_display_band")
                == "High",
                1,
            ).otherwise(0)
        ).alias("high_station_count"),

        F.sum(
            F.when(
                F.col("risk_level_display_band")
                == "Very High",
                1,
            ).otherwise(0)
        ).alias("very_high_station_count"),

        F.min("risk_threshold").alias(
            "_min_threshold"
        ),

        F.max("risk_threshold").alias(
            "_max_threshold"
        ),
    )

    # All stations within the same prediction window should
    # use the same model decision threshold.
    inconsistent_threshold = (
        result.filter(
            F.abs(
                F.col("_min_threshold")
                - F.col("_max_threshold")
            ) > 1e-9
        )
        .limit(1)
        .count()
    )

    if inconsistent_threshold:
        raise RuntimeError(
            "Different risk thresholds within the same "
            f"{key} prediction group"
        )

    result = (
        result.withColumn(
            "risk_threshold",
            F.col("_min_threshold"),
        )
        .withColumn(
            "stations_below_threshold",
            F.col("station_count")
            - F.col("stations_over_threshold"),
        )
        .withColumn(
            "over_threshold_ratio",
            F.when(
                F.col("station_count") > 0,
                F.col("stations_over_threshold")
                / F.col("station_count"),
            ),
        )
        .withColumn(
            "forecast_window_label",
            F.concat(
                F.date_format(
                    "forecast_start_date",
                    "yyyy-MM-dd",
                ),
                F.lit(" / "),
                F.date_format(
                    "forecast_end_date",
                    "yyyy-MM-dd",
                ),
            ),
        )
        .withColumn(
            "prediction_target",
            F.lit(
                "forest_observed_HMS_FRP_activity_next_7d"
            ),
        )
        .drop(
            "_min_threshold",
            "_max_threshold",
        )
    )

    return result


def _validate_aggregate(df, name):
    from pyspark.sql import functions as F

    invalid = df.filter(
        (F.col("station_count") <= 0)
        | (
            F.col("station_count")
            != F.col("unique_station_count")
        )
        | (
            F.col("stations_over_threshold") < 0
        )
        | (
            F.col("stations_over_threshold")
            > F.col("station_count")
        )
        | (
            F.col("over_threshold_ratio") < 0
        )
        | (
            F.col("over_threshold_ratio") > 1
        )
        | (
            F.col("min_risk_score")
            > F.col("mean_risk_score")
        )
        | (
            F.col("mean_risk_score")
            > F.col("max_risk_score")
        )
        | (
            F.col("low_station_count")
            + F.col("moderate_station_count")
            + F.col("high_station_count")
            + F.col("very_high_station_count")
            != F.col("station_count")
        )
    )

    if invalid.limit(1).count():
        raise RuntimeError(
            f"Invalid aggregated prediction table: {name}"
        )


def run(root: Path):
    from pyspark.sql import functions as F

    logging.basicConfig(level=logging.INFO)

    root = Path(root)

    silver = root / "data" / "silver"

    gold = root / "data" / "gold"

    serving = gold / "serving_v2"

    inference_path = (
        gold / "predictions" / "station_daily"
    )

    if not (inference_path / "_SUCCESS").exists():
        raise RuntimeError(
            "Inference output is missing or incomplete"
        )

    spark = session()

    try:
        raw = spark.read.parquet(
            str(inference_path)
        )

        pred = _validate_predictions(raw)

        original_count = pred.count()

        if original_count == 0:
            raise RuntimeError(
                "No station predictions available"
            )

        LOG.info(
            "Read %,d station predictions",
            original_count,
        )

        mapping = _station_region_mapping(
            spark, silver
        )

        pred = pred.join(
            mapping,
            "station_id",
            "left",
        )

        joined_count = pred.count()

        if joined_count != original_count:
            raise RuntimeError(
                "GACC join changed station prediction count: "
                f"{original_count} -> {joined_count}"
            )

        missing_gacc = pred.filter(
            F.col("gacc_id").isNull()
        ).count()

        LOG.info(
            "Predicted stations without GACC: %,d",
            missing_gacc,
        )

        # The region table excludes stations without GACC,
        # but the station/forest serving tables keep them.
        # Such stations must never disappear from system totals.

        region = _aggregated_predictions(
            pred, "gacc_id"
        )

        forest = _aggregated_predictions(
            pred, "forest_id"
        )

        _validate_aggregate(
            region, "GACC predictions"
        )

        _validate_aggregate(
            forest, "Forest predictions"
        )

        # Forest aggregation must preserve all station predictions.
        forest_total = forest.agg(
            F.sum("station_count").alias("n")
        ).first()["n"]

        if int(forest_total or 0) != original_count:
            raise RuntimeError(
                "Forest aggregation did not preserve "
                "all station predictions"
            )

        # Region aggregation may be smaller if GACC is missing.
        region_total = region.agg(
            F.sum("station_count").alias("n")
        ).first()["n"]

        if int(region_total or 0) + missing_gacc != original_count:
            raise RuntimeError(
                "Region aggregation and missing-GACC counts "
                "do not reconcile with station predictions"
            )

        LOG.info(
            "Aggregated predictions: forest=%d, "
            "region=%d, missing_gacc=%d",
            int(forest_total or 0),
            int(region_total or 0),
            missing_gacc,
        )

        _write_completed(
            pred,
            serving / STATION_TABLE,
            [
                "station_id",
                "forest_id",
                "gacc_id",
                "risk_score",
                "forecast_start_date",
                "forecast_end_date",
            ],
        )

        _write_completed(
            region,
            serving / REGION_TABLE,
            [
                "gacc_id",
                "station_count",
                "mean_risk_score",
                "p90_risk_score",
                "max_risk_score",
                "stations_over_threshold",
                "over_threshold_ratio",
                "forecast_start_date",
                "forecast_end_date",
            ],
        )

        _write_completed(
            forest,
            serving / FOREST_TABLE,
            [
                "forest_id",
                "station_count",
                "mean_risk_score",
                "p90_risk_score",
                "max_risk_score",
                "stations_over_threshold",
                "over_threshold_ratio",
                "forecast_start_date",
                "forecast_end_date",
            ],
        )

        LOG.info(
            "SPARK PREDICTIONS COMPLETED"
        )

    finally:
        spark.stop()
