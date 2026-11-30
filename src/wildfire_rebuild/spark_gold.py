
"""Wildfire Lakehouse V3 - Spark Silver -> Gold.

Business rules:
- HMS detections outside USFS forests are excluded upstream.
- Keep ALL detections inside forests, including unmatched stations.
- Forest-day labels use total valid FRP, threshold in MW.
- Unknown FRP must not silently become a negative label.
- One XGBoost classification target: y_fire_next_7d.
- Exactly 207 model input features, loaded from feature_columns.json.
- Model inputs use information available through prediction date t only.
- Model targets describe days t+1 through t+7.
- Preserve existing Gold dataset names for downstream compatibility.
- Process station data in small batches with 6-day history and 7-day
  future overlap. Completed batches are recoverable.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import shutil
from datetime import date, timedelta
from pathlib import Path

LOGGER = logging.getLogger(__name__)

WEATHER = (
    "tmmx", "tmmn", "pr", "rmax", "rmin",
    "sph", "srad", "vs", "bi", "fm100",
    "fm1000", "erc", "etr", "pet", "vpd",
)

VERSION = "forest_frp_classification_v3_1"

ML_FEATURES = "ml/gold_ml_station_day_features"
ML_LABELS = "ml/gold_ml_label_index"
ML_INFERENCE = "ml/gold_ml_station_day_inference"

FORBIDDEN_FEATURES = {
    "y_fire_next_7d",
    "target_fire_days_7d",
    "target_hms_detection_count_7d",
    "future_days_available",
    "future_label_known_days",
    "forest_fire_label",
    "forest_total_frp",
    "forest_frp_threshold_mw",
    "_future_n",
    "_future_span_days",
}


def session():
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder
        .appName("wildfire-v3-spark-gold")
        .master("local[2]")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.default.parallelism", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.files.maxPartitionBytes", "67108864")
        .config("spark.serializer",
                "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )


def _dates(start: date, end: date, step: int = 1):
    current = start

    while current <= end:
        last = min(
            current + timedelta(days=step - 1),
            end,
        )
        yield current, last
        current = last + timedelta(days=1)


def _month_paths(root: Path, start: date, end: date):
    """Find monthly Silver partitions overlapping a date interval."""
    paths = []

    year = start.year
    month = start.month

    while (year, month) <= (end.year, end.month):
        path = root / f"year={year}" / f"month={month}"

        if path.exists():
            paths.append(str(path))
        else:
            raise FileNotFoundError(
                f"Missing Silver monthly partition: {path}"
            )

        if month == 12:
            year += 1
            month = 1
        else:
            month += 1

    return paths



def _attach_forest_id(df, silver):
    """Attach the forest dimension to station-day facts."""
    from pyspark.sql import functions as F

    if "forest_id" in df.columns:
        return df

    if "station_id" not in df.columns:
        raise ValueError("Station fact is missing station_id")

    station_dim = df.sparkSession.read.parquet(
        str(silver / "dimensions" / "dim_station.parquet")
    )

    required = {"station_id", "forest_id"}

    if not required.issubset(station_dim.columns):
        raise ValueError(
            "dim_station must contain station_id and forest_id"
        )

    mapping = station_dim.select(
        "station_id", "forest_id"
    )

    # A many-to-many join would multiply station-day rows.
    duplicated = (
        mapping.groupBy("station_id")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicated:
        raise RuntimeError(
            "Duplicate station_id in dim_station: unsafe join"
        )

    return df.join(
        F.broadcast(mapping),
        "station_id",
        "left"
    )

def _read_station_period(spark, silver, start, end):
    from pyspark.sql import functions as F

    source = silver / "integrated" / "mart_station_daily"
    paths = _month_paths(source, start, end)

    df = spark.read.parquet(*paths)
    df = _attach_forest_id(df, silver)

    return (
        df.withColumn("date", F.to_date("date"))
        .filter(
            (F.col("date") >= F.lit(start.isoformat()))
            & (F.col("date") <= F.lit(end.isoformat()))
        )
    )


def _validate_features(feature_path: Path):
    ordered = json.loads(feature_path.read_text(encoding="utf-8"))

    if not isinstance(ordered, list):
        raise ValueError("feature_columns.json must contain a list")

    if len(ordered) != 207:
        raise ValueError(
            f"Expected 207 ML features, received {len(ordered)}"
        )

    if len(set(ordered)) != len(ordered):
        raise ValueError("Duplicate names in feature_columns.json")

    leaked = set(ordered) & FORBIDDEN_FEATURES

    suspicious = [
        name for name in ordered
        if name.startswith(("future_", "target_", "y_"))
    ]

    if leaked or suspicious:
        raise ValueError(
            f"Future leakage in feature contract: "
            f"{sorted(leaked | set(suspicious))}"
        )

    return ordered


def _contract(gold, work, threshold, ordered, start, end):
    """Prevent accidental reuse of outputs from a different label policy."""
    payload = {
        "version": VERSION,
        "threshold_mw": threshold,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "features_sha256": hashlib.sha256(
            json.dumps(ordered, ensure_ascii=False).encode("utf-8")
        ).hexdigest(),
    }

    contract_file = work / "contract.json"
    gold_contract = gold / "_gold_build_contract.json"

    for path in (contract_file, gold_contract):
        if path.exists():
            previous = json.loads(path.read_text(encoding="utf-8"))

            if previous != payload:
                raise RuntimeError(
                    f"Existing Gold build uses a different contract: {path}. "
                    "Do not mix outputs from different label definitions."
                )

    for path in (contract_file, gold_contract):
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(
                json.dumps(payload, indent=2),
                encoding="utf-8",
            )


def _write_table(df, gold, relative, partition_year=True):
    """Write a whole small/medium table; skip completed outputs."""
    from pyspark.sql import functions as F

    target = gold / relative
    success = target / "_SUCCESS"

    if success.exists():
        LOGGER.info("SKIP completed table %s", relative)
        return

    if target.exists():
        LOGGER.warning("Removing incomplete Gold table: %s", target)
        shutil.rmtree(target)

    target.parent.mkdir(parents=True, exist_ok=True)

    if partition_year and "date" in df.columns:
        data = df.withColumn("year", F.year("date"))
        data.write.mode("errorifexists").partitionBy("year").parquet(
            str(target)
        )
    else:
        df.write.mode("errorifexists").parquet(str(target))

    if not success.exists():
        raise RuntimeError(f"Missing Spark success marker: {relative}")

    LOGGER.info("Completed Gold table: %s", relative)


def _write_batch(df, gold, work, relative, batch_id, month_date):
    """Stage a batch and atomically move its Parquet files locally.

    Output partition layout remains:
      dataset/year=YYYY/month=M/batch_..._part-....parquet

    A completed checkpoint is written only after all products for the
    batch have been committed.
    """
    target = (
        gold / relative
        / f"year={month_date.year}"
        / f"month={month_date.month}"
    )

    stage = (
        work / "staging"
        / relative.replace("/", "__")
        / batch_id
    )

    if stage.exists():
        shutil.rmtree(stage)

    stage.parent.mkdir(parents=True, exist_ok=True)

    df.coalesce(2).write.mode("errorifexists").parquet(str(stage))

    parts = sorted(stage.glob("*.parquet"))

    if not parts:
        raise RuntimeError(
            f"Spark created no Parquet parts for {relative}/{batch_id}"
        )

    target.mkdir(parents=True, exist_ok=True)

    # Safe retry: remove only files belonging to this batch.
    for old in target.glob(f"{batch_id}_*.parquet"):
        old.unlink()

    for part in parts:
        destination = target / f"{batch_id}_{part.name}"
        part.replace(destination)

    shutil.rmtree(stage)

    LOGGER.info("Committed %s: %s", relative, batch_id)


def _forest_daily(spark, silver, start, end, threshold):
    """Build a complete forest/calendar grid and observational labels."""
    from pyspark.sql import functions as F

    det = (
        spark.read.parquet(
            str(silver / "facts" / "fact_fire_detection")
        )
        .withColumn("date", F.to_date("date"))
        .filter(F.col("forest_id").isNotNull())
        .filter(
            (F.col("date") >= F.lit(start.isoformat()))
            & (F.col("date") <= F.lit(end.isoformat()))
        )
    )

    frp = F.col("frp").cast("double")

    valid = F.when(
        frp.isNotNull()
        & (~F.isnan(frp))
        & (frp >= F.lit(0.0))
        & (frp < F.lit(float("inf"))),
        frp,
    )

    observed = (
        det.groupBy("forest_id", "date")
        .agg(
            F.count("*").alias("forest_hms_detection_count"),
            F.count(valid).alias("forest_valid_frp_count"),
            F.sum(valid).alias("forest_total_frp"),
            F.max(valid).alias("forest_max_frp"),
        )
    )

    station_dim = spark.read.parquet(
        str(silver / "dimensions" / "dim_station.parquet")
    )

    forests = (
        station_dim.select("forest_id")
        .filter(F.col("forest_id").isNotNull())
        .union(
            det.select("forest_id")
        )
        .distinct()
    )

    count_days = (end - start).days + 1

    calendar = (
        spark.range(count_days)
        .select(
            F.date_add(
                F.to_date(F.lit(start.isoformat())),
                F.col("id").cast("int"),
            ).alias("date")
        )
    )

    forest_days = forests.crossJoin(calendar)

    daily = (
        forest_days.join(
            observed,
            ["forest_id", "date"],
            "left",
        )
        .withColumn(
            "forest_hms_detection_count",
            F.coalesce("forest_hms_detection_count", F.lit(0)),
        )
        .withColumn(
            "forest_valid_frp_count",
            F.coalesce("forest_valid_frp_count", F.lit(0)),
        )
        .withColumn(
            "forest_total_frp",
            F.coalesce("forest_total_frp", F.lit(0.0)),
        )
        .withColumn(
            "forest_frp_threshold_mw",
            F.lit(threshold),
        )
    )

    # 1: observed valid FRP already reaches threshold
    # 0: all detected FRP values are valid, total below threshold
    # NULL: missing FRP could change the result
    daily = daily.withColumn(
        "forest_fire_label",
        F.when(
            F.col("forest_total_frp") >= F.lit(threshold),
            F.lit(1),
        )
        .when(
            F.col("forest_valid_frp_count")
            < F.col("forest_hms_detection_count"),
            F.lit(None).cast("int"),
        )
        .otherwise(F.lit(0)),
    )

    return daily, det


def _forest_context(forest_daily):
    """Compute history and future targets at FOREST level.

    The future target columns must never enter the model feature list.
    """
    from pyspark.sql import functions as F, Window as W

    window = W.partitionBy("forest_id").orderBy("date")

    past = window.rowsBetween(-6, 0)
    future = window.rowsBetween(1, 7)

    history = window.rowsBetween(
        W.unboundedPreceding, 0
    )

    frame = (
        forest_daily
        .withColumn(
            "fire_days_7d",
            F.sum(
                F.when(F.col("forest_fire_label") == 1, 1)
                .otherwise(0)
            ).over(past),
        )
        .withColumn(
            "fire_any_7d",
            F.max(
                F.when(F.col("forest_fire_label") == 1, 1)
                .otherwise(0)
            ).over(past),
        )
        .withColumn(
            "last_fire_date_asof_t",
            F.max(
                F.when(
                    F.col("forest_fire_label") == 1,
                    F.col("date"),
                )
            ).over(history),
        )
        .withColumn(
            "future_days_available",
            F.count(F.lit(1)).over(future),
        )
        .withColumn(
            "future_label_known_days",
            F.count("forest_fire_label").over(future),
        )
        .withColumn(
            "target_fire_days_7d",
            F.sum(
                F.when(F.col("forest_fire_label") == 1, 1)
                .otherwise(0)
            ).over(future),
        )
        .withColumn(
            "target_hms_detection_count_7d",
            F.sum("forest_hms_detection_count").over(future),
        )
    )

    frame = frame.withColumn(
        "y_fire_next_7d",
        F.when(
            F.col("future_days_available") < 7,
            F.lit(None).cast("int"),
        )
        .when(
            F.col("target_fire_days_7d") > 0,
            F.lit(1),
        )
        .when(
            F.col("future_label_known_days") == 7,
            F.lit(0),
        )
        .otherwise(F.lit(None).cast("int")),
    )

    frame = frame.withColumn(
        "days_since_fire_asof_t",
        F.datediff(
            F.col("date"),
            F.col("last_fire_date_asof_t"),
        ),
    )

    return frame


def _dashboard(spark, silver, gold, start, end, forest_daily, det):
    """Create dashboard products without losing unmatched detections."""
    from pyspark.sql import functions as F

    def stats(keys, source):
        return source.groupBy(*keys).agg(
            F.count("*").alias("hms_detection_count"),
            F.countDistinct("station_id").alias(
                "stations_with_detection"
            ),
            F.sum("frp").alias("total_frp"),
            F.avg("frp").alias("mean_frp"),
            F.max("frp").alias("max_frp"),
        )

    _write_table(
        det,
        gold,
        "dashboard/gold_fire_hotspots",
    )

    fire_daily = det.groupBy("date").agg(
        F.count("*").alias("hms_detection_count"),
        F.sum(
            F.when(F.col("station_id").isNotNull(), 1).otherwise(0)
        ).alias("matched_detection_count"),
        F.sum(
            F.when(F.col("station_id").isNull(), 1).otherwise(0)
        ).alias("unmatched_detection_count"),
        F.countDistinct("station_id").alias(
            "stations_with_detection"
        ),
        F.sum("frp").alias("total_frp"),
        F.avg("frp").alias("mean_frp"),
        F.max("frp").alias("max_frp"),
    )

    _write_table(
        fire_daily, gold, "dashboard/gold_fire_daily"
    )

    forest_fire = stats(["date", "forest_id"], det)

    _write_table(
        forest_fire,
        gold,
        "dashboard/gold_fire_forest_daily",
    )

    _write_table(
        stats(
            ["date", "gacc_id"],
            det.filter(F.col("gacc_id").isNotNull()),
        ),
        gold,
        "dashboard/gold_fire_gacc_daily",
    )

    mart = (
        spark.read.parquet(
            str(silver / "integrated" / "mart_station_daily")
        )
        .withColumn("date", F.to_date("date"))
    )

    mart = _attach_forest_id(mart, silver)

    weather = mart.groupBy("date", "forest_id").agg(
        F.count("*").alias("station_count"),
        F.avg("tmmx").alias("avg_tmmx"),
        F.max("tmmx").alias("max_tmmx"),
        F.avg("tmmn").alias("avg_tmmn"),
        F.avg("pr").alias("avg_pr"),
        F.sum("pr").alias("total_pr"),
        F.avg("rmax").alias("avg_rmax"),
        F.avg("rmin").alias("avg_rmin"),
        F.avg("vs").alias("avg_vs"),
        F.avg("vpd").alias("avg_vpd"),
        F.avg("erc").alias("avg_erc"),
        F.max("erc").alias("max_erc"),
        F.avg("bi").alias("avg_bi"),
        F.avg("fm100").alias("avg_fm100"),
        F.avg("fm1000").alias("avg_fm1000"),
        F.avg("tree_cover_pct").alias("avg_tree_cover_pct"),
        F.avg("weather_qc_flag_count").alias(
            "avg_weather_qc_flag_count"
        ),
        F.sum(
            F.when(F.col("weather_complete") == True, 1)
            .otherwise(0)
        ).alias("complete_station_days"),
    )

    _write_table(
        weather, gold, "dashboard/gold_weather_forest_daily"
    )

    monthly_weather = mart.groupBy(
        F.year("date").alias("year"),
        F.month("date").alias("month"),
        "forest_id",
    ).agg(
        F.count("*").alias("station_day_rows"),
        F.countDistinct("station_id").alias("station_count"),
        F.avg("tmmx").alias("avg_tmmx"),
        F.max("tmmx").alias("max_tmmx"),
        F.avg("pr").alias("avg_pr"),
        F.sum("pr").alias("total_pr"),
        F.avg("vpd").alias("avg_vpd"),
        F.avg("erc").alias("avg_erc"),
        F.max("erc").alias("max_erc"),
        F.avg("bi").alias("avg_bi"),
    )

    # IMPORTANT: compute monthly HMS directly from detection records.
    # Summing station-matched HMS would lose unmatched detections.
    monthly_fire = det.groupBy(
        F.year("date").alias("year"),
        F.month("date").alias("month"),
        "forest_id",
    ).agg(
        F.count("*").alias("hms_detection_count"),
        F.sum("frp").alias("hms_total_frp"),
    )

    monthly = (
        monthly_weather.join(
            monthly_fire,
            ["year", "month", "forest_id"],
            "left",
        )
        .withColumn(
            "hms_detection_count",
            F.coalesce("hms_detection_count", F.lit(0)),
        )
        .withColumn(
            "hms_total_frp",
            F.coalesce("hms_total_frp", F.lit(0.0)),
        )
    )

    _write_table(
        monthly,
        gold,
        "dashboard/gold_forest_monthly",
        partition_year=False,
    )

    _write_table(
        forest_daily,
        gold,
        "ml/gold_forest_fire_daily",
    )


def _prepare_station_columns(df, station_dim, ordered):
    """Resolve static features using dim_station, without inventing values."""
    from pyspark.sql import functions as F

    static = [
        "latitude",
        "longitude",
        "tree_cover_pct",
        "landfire_value",
        "landfire_year",
    ]

    missing = [
        name for name in static
        if name in ordered and name not in df.columns
    ]

    available = [
        name for name in missing
        if name in station_dim.columns
    ]

    if available:
        df = df.join(
            F.broadcast(
                station_dim.select("station_id", *available)
            ),
            "station_id",
            "left",
        )

    # landfire_year can legitimately be unavailable in Silver.
    # Preserve the feature contract with a missing value rather
    # than fabricating a year.
    if "landfire_year" in ordered and "landfire_year" not in df.columns:
        LOGGER.warning(
            "landfire_year is unavailable in Silver; using NULL"
        )
        df = df.withColumn(
            "landfire_year",
            F.lit(None).cast("double"),
        )

    return df


def _station_features(df, ordered):
    """Compute station weather windows with forest-level fire history."""
    from pyspark.sql import functions as F, Window as W

    w = W.partitionBy("station_id").orderBy("date")
    past = w.rowsBetween(-6, 0)
    future = w.rowsBetween(1, 7)

    expressions = [
        F.count(F.lit(1)).over(past).alias(
            "history_days_available"
        ),
        F.count(F.lit(1)).over(future).alias(
            "_station_future_days"
        ),
        F.datediff(
            F.col("date"),
            F.lag("date", 6).over(w),
        ).alias("_history_span_days"),
        F.datediff(
            F.lead("date", 7).over(w),
            F.col("date"),
        ).alias("_future_span_days"),
        F.sin(
            F.lit(2 * math.pi) * F.month("date") / 12.0
        ).alias("month_sin"),
        F.cos(
            F.lit(2 * math.pi) * F.month("date") / 12.0
        ).alias("month_cos"),
    ]

    for variable in WEATHER:
        for lag in range(7):
            value = (
                F.col(variable)
                if lag == 0
                else F.lag(variable, lag).over(w)
            )

            expressions.append(
                value.alias(f"{variable}_day_{lag}")
            )

        expressions.extend([
            F.avg(variable).over(past).alias(
                f"{variable}_mean7"
            ),
            F.min(variable).over(past).alias(
                f"{variable}_min7"
            ),
            F.max(variable).over(past).alias(
                f"{variable}_max7"
            ),
            F.stddev_pop(variable).over(past).alias(
                f"{variable}_std7"
            ),
            F.col(variable).alias(
                f"{variable}_last"
            ),
            (
                F.col(variable)
                - F.lag(variable, 6).over(w)
            ).alias(f"{variable}_delta7"),
        ])

    result = df.select("*", *expressions)

    missing = sorted(set(ordered) - set(result.columns))

    if missing:
        raise ValueError(
            f"Missing features after Gold transformation: {missing}"
        )

    return result


def _batch_ml(
    spark, silver, gold, work, ordered, forest_context,
    start, end,
):
    from pyspark.sql import functions as F

    station_dim = spark.read.parquet(
        str(silver / "dimensions" / "dim_station.parquet")
    )

    checkpoints = work / "checkpoints"
    checkpoints.mkdir(parents=True, exist_ok=True)

    # Load the small forest-day context once from Gold output.
    context = F.broadcast(
        forest_context.select(
            "forest_id",
            "date",
            "fire_days_7d",
            "fire_any_7d",
            "last_fire_date_asof_t",
            "days_since_fire_asof_t",
            "forest_hms_detection_count",
            "forest_total_frp",
            "forest_fire_label",
            "future_days_available",
            "future_label_known_days",
            "target_fire_days_7d",
            "target_hms_detection_count_7d",
            "y_fire_next_7d",
        )
    )

    current_month = date(start.year, start.month, 1)

    while current_month <= end:
        if current_month.month == 12:
            next_month = date(current_month.year + 1, 1, 1)
        else:
            next_month = date(
                current_month.year,
                current_month.month + 1,
                1,
            )

        month_start = max(start, current_month)
        month_end = min(
            end,
            next_month - timedelta(days=1),
        )

        for batch_start, batch_end in _dates(
            month_start, month_end, step=7
        ):
            batch_id = (
                f"batch_{batch_start.isoformat()}_"
                f"{batch_end.isoformat()}"
            )

            done = checkpoints / f"{batch_id}.done"

            if done.exists():
                LOGGER.info("SKIP completed ML batch %s", batch_id)
                continue

            # The station weather feature window requires 6 previous
            # calendar days. Future station continuity requires 7 next days.
            input_start = max(
                start,
                batch_start - timedelta(days=6),
            )
            input_end = min(
                end,
                batch_end + timedelta(days=7),
            )

            LOGGER.info(
                "ML batch %s, input %s through %s",
                batch_id,
                input_start,
                input_end,
            )

            stations = _read_station_period(
                spark,
                silver,
                input_start,
                input_end,
            )

            stations = _prepare_station_columns(
                stations,
                station_dim,
                ordered,
            )

            stations = stations.filter(
                F.col("forest_id").isNotNull()
            )

            # Forest-level features count ALL HMS detections, including
            # detections without any matched station.
            stations = stations.join(
                context,
                ["forest_id", "date"],
                "left",
            )

            # Keep the existing 207-feature names for model.py.
            stations = (
                stations.withColumn(
                    "hms_detection_count_at_t",
                    F.coalesce(
                        F.col("forest_hms_detection_count"),
                        F.lit(0),
                    ),
                )
                .withColumn(
                    "hms_total_frp_at_t",
                    F.col("forest_total_frp"),
                )
            )

            result = _station_features(stations, ordered)

            selected = result.filter(
                (F.col("date") >= F.lit(batch_start.isoformat()))
                & (F.col("date") <= F.lit(batch_end.isoformat()))
                & (F.col("history_days_available") == 7)
                & (F.col("_history_span_days") == 6)
            )

            training = selected.filter(
                (F.col("_station_future_days") == 7)
                & (F.col("_future_span_days") == 7)
                & (F.col("future_days_available") == 7)
                & F.col("y_fire_next_7d").isNotNull()
            )

            features = training.select(
                "station_id",
                "date",
                "forest_id",
                *ordered,
                "weather_complete",
                "weather_missing_count",
                "weather_qc_flag_count",
                "last_fire_date_asof_t",
                F.col("history_days_available").alias(
                    "_history_n"
                ),
                F.col("future_days_available").alias(
                    "_future_n"
                ),
                "y_fire_next_7d",
                "target_fire_days_7d",
                "target_hms_detection_count_7d",
                "history_days_available",
                "future_days_available",
            )

            labels = training.select(
                "station_id",
                "date",
                "forest_id",
                "y_fire_next_7d",
                "target_fire_days_7d",
                "target_hms_detection_count_7d",
                "history_days_available",
                "future_days_available",
            )

            _write_batch(
                features,
                gold,
                work,
                ML_FEATURES,
                batch_id,
                batch_start,
            )

            _write_batch(
                labels,
                gold,
                work,
                ML_LABELS,
                batch_id,
                batch_start,
            )

            # Create inference features only from the latest date.
            # No future target is included.
            if batch_end == end:
                inference = selected.filter(
                    F.col("date") == F.lit(end.isoformat())
                ).select(
                    "station_id",
                    "date",
                    "forest_id",
                    *ordered,
                )

                _write_table(
                    inference,
                    gold,
                    ML_INFERENCE,
                    partition_year=False,
                )

            done.write_text(
                json.dumps({
                    "batch": batch_id,
                    "version": VERSION,
                    "status": "complete",
                }),
                encoding="utf-8",
            )

            LOGGER.info("COMPLETED ML batch %s", batch_id)

        current_month = next_month


def run(root: Path, feature_path: Path):
    """Airflow entry point: wildfire_rebuild.runner -> gold."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    root = Path(root)
    feature_path = Path(feature_path)

    silver = root / "data" / "silver"
    gold = root / "data" / "gold"

    # Work files are local and must not be uploaded as Gold datasets.
    work = root / "data" / "_gold_work" / VERSION

    gold.mkdir(parents=True, exist_ok=True)
    work.mkdir(parents=True, exist_ok=True)

    start = date.fromisoformat(
        os.getenv("START_DATE", "2023-01-01")
    )
    end = date.fromisoformat(
        os.getenv("END_DATE", "2024-12-31")
    )

    if end <= start:
        raise ValueError("Invalid Gold date interval")

    threshold = float(
        os.getenv("FOREST_FRP_THRESHOLD_MW", "100.0")
    )

    if not math.isfinite(threshold) or threshold <= 0:
        raise ValueError(
            "FOREST_FRP_THRESHOLD_MW must be positive and finite"
        )

    ordered = _validate_features(feature_path)

    _contract(
        gold, work, threshold, ordered, start, end
    )

    LOGGER.info("START Spark Gold")
    LOGGER.info("Date range: %s to %s", start, end)
    LOGGER.info("FRP threshold: %.2f MW", threshold)
    LOGGER.info("Model features: %d", len(ordered))

    spark = session()

    try:
        forest_daily, det = _forest_daily(
            spark,
            silver,
            start,
            end,
            threshold,
        )

        # Dashboard outputs use the original detection records.
        _dashboard(
            spark,
            silver,
            gold,
            start,
            end,
            forest_daily,
            det,
        )

        # Read the persisted forest-day table to reduce recomputation.
        persisted_forest_daily = spark.read.parquet(
            str(gold / "ml" / "gold_forest_fire_daily")
        )

        forest_context = _forest_context(
            persisted_forest_daily
        )

        _batch_ml(
            spark,
            silver,
            gold,
            work,
            ordered,
            forest_context,
            start,
            end,
        )

        LOGGER.info("SPARK GOLD COMPLETED")

    finally:
        spark.stop()
