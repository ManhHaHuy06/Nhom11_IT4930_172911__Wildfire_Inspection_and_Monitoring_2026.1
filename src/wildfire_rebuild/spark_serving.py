
"""Wildfire Lakehouse V3 - Spark Serving and Weather Quality.

Inputs:
  Silver dimensions/dim_station.parquet
  Silver dimensions/dim_forest.geojson
  Silver dashboard_v2/dim_region.parquet
  Silver dashboard_v2/dim_station_region_map.parquet
  Silver integrated/mart_station_daily/
  Silver facts/fact_fire_detection/
  Silver dimensions/dim_date.parquet

Outputs:
  Gold serving_v2/*

Principles:
- Never count only matched HMS for forest/GACC totals.
- Never turn missing weather measurements into zero.
- Retain Silver QC flags.
- Detect additional spatial and temporal anomalies.
- Process weather station-days by month.
- Make completed monthly outputs restartable.
- Keep legacy V2 serving table names and primary columns.
"""

from __future__ import annotations

import json
import logging
import os
import shutil

from datetime import date, timedelta
from pathlib import Path

from .spark_gold import WEATHER, session

LOG = logging.getLogger(__name__)
VERSION = "spark_serving_v3_quality_1"


def _validate_unique(df, key, name):
    from pyspark.sql import functions as F

    duplicate = (
        df.groupBy(key)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicate:
        raise RuntimeError(
            f"{name} contains duplicate {key}; unsafe join"
        )


def _write(df, folder: Path):
    """Restart-safe whole-table write on local filesystem."""
    if (folder / "_SUCCESS").exists():
        LOG.info("SKIP %s", folder)
        return

    staging = folder.parent / ("_staging_" + folder.name)

    if staging.exists():
        shutil.rmtree(staging)

    staging.parent.mkdir(parents=True, exist_ok=True)

    df.write.mode("errorifexists").parquet(str(staging))

    if not (staging / "_SUCCESS").exists():
        raise RuntimeError(f"Incomplete Spark write: {staging}")

    if folder.exists():
        shutil.rmtree(folder)

    staging.rename(folder)
    LOG.info("COMPLETE %s", folder)


def _write_month(df, root, name, year, month):
    folder = (
        root / name
        / f"year={year}"
        / f"month={month}"
    )
    _write(df.coalesce(2), folder)


def _month_range(start, end):
    current = date(start.year, start.month, 1)

    while current <= end:
        if current.month == 12:
            next_month = date(current.year + 1, 1, 1)
        else:
            next_month = date(
                current.year, current.month + 1, 1
            )

        first = max(start, current)
        last = min(end, next_month - timedelta(days=1))

        yield first, last

        current = next_month


def _read_month(spark, silver, first, last, history_days=0):
    from pyspark.sql import functions as F

    source = silver / "integrated" / "mart_station_daily"
    history_start = first - timedelta(days=history_days)

    paths = []
    cursor = date(history_start.year, history_start.month, 1)

    while cursor <= last:
        folder = (
            source
            / f"year={cursor.year}"
            / f"month={cursor.month}"
        )

        if folder.exists():
            paths.append(str(folder))
        elif cursor >= date(first.year, first.month, 1):
            raise FileNotFoundError(folder)

        if cursor.month == 12:
            cursor = date(cursor.year + 1, 1, 1)
        else:
            cursor = date(cursor.year, cursor.month + 1, 1)

    df = spark.read.parquet(*paths).withColumn(
        "date", F.to_date("date")
    )

    return df.filter(
        (F.col("date") >= F.lit(history_start.isoformat()))
        & (F.col("date") <= F.lit(last.isoformat()))
    )


def _attach_station(df, station_dim):
    from pyspark.sql import functions as F

    required = ["forest_id", "latitude", "longitude"]

    additional = [
        col for col in required if col not in df.columns
    ]

    if additional:
        df = df.join(
            F.broadcast(
                station_dim.select("station_id", *additional)
            ),
            "station_id",
            "left"
        )

    return df


def _weather_metrics():
    from pyspark.sql import functions as F

    return [
        expr
        for variable in WEATHER
        for expr in (
            F.avg(variable).alias("avg_" + variable),
            F.min(variable).alias("min_" + variable),
            F.max(variable).alias("max_" + variable),
        )
    ]


def _daily_weather(df, key):
    from pyspark.sql import functions as F

    return (
        df.filter(F.col(key).isNotNull())
        .groupBy(key, "date")
        .agg(
            F.count("*").alias("station_day_rows"),
            F.countDistinct("station_id").alias("station_count"),
            F.sum(
                F.when(
                    F.coalesce(
                        F.col("weather_complete"),
                        F.lit(False)
                    ),
                    1
                ).otherwise(0)
            ).alias("complete_station_days"),
            F.avg("weather_qc_flag_count").alias(
                "avg_weather_qc_flag_count"
            ),
            *_weather_metrics()
        )
    )


def _daily_fire(det, key):
    from pyspark.sql import functions as F

    return (
        det.filter(F.col(key).isNotNull())
        .groupBy(key, "date")
        .agg(
            F.count("*").alias("hms_detection_count"),
            F.countDistinct("station_id").alias(
                "stations_with_detection"
            ),
            F.sum(
                F.when(
                    F.col("station_id").isNull(), 1
                ).otherwise(0)
            ).alias("unmatched_station_detections"),
            F.count("frp").alias("frp_observed_count"),
            F.sum("frp").alias("total_frp"),
            F.avg("frp").alias("mean_frp"),
            F.max("frp").alias("max_frp")
        )
    )


def _combine(spine, weather, fire, key):
    from pyspark.sql import functions as F

    result = (
        spine
        .join(weather, [key, "date"], "left")
        .join(fire, [key, "date"], "left")
    )

    counts = (
        "station_day_rows",
        "station_count",
        "complete_station_days",
        "hms_detection_count",
        "stations_with_detection",
        "unmatched_station_detections",
        "frp_observed_count",
    )

    for col in counts:
        result = result.withColumn(
            col, F.coalesce(F.col(col), F.lit(0))
        )

    # No fillna(0) for weather or FRP.
    return result


def _quality_station_daily(df):
    """Evaluate QC at station-day granularity.

    Spatial outlier:
      Value outside 1.5 x IQR of same forest and same day,
      with at least 10 valid peer observations.

    Temporal spike:
      One-day change outside 3 x IQR of station changes
      in the same forest/day, with at least 10 valid changes.

    These are screening flags, not proof of measurement errors.
    """
    from pyspark.sql import functions as F, Window as W

    original_qc = [
        c for c in df.columns
        if c.startswith("qc_")
    ]

    w = W.partitionBy("station_id").orderBy("date")

    frame = df.withColumn(
        "_previous_date", F.lag("date").over(w)
    )

    for variable in WEATHER:
        previous = F.lag(variable).over(w)

        frame = frame.withColumn(
            f"_delta_{variable}",
            F.when(
                F.datediff(
                    F.col("date"),
                    F.col("_previous_date")
                ) == 1,
                F.col(variable) - previous
            )
        )

    # Calculate forest-day reference distributions.
    quantile_expressions = []

    for variable in WEATHER:
        quantile_expressions.extend([
            F.count(variable).alias(f"_n_{variable}"),
            F.expr(
                "percentile_approx("
                f"{variable}, array(0.25, 0.5, 0.75), 100"
                ")"
            ).alias(f"_q_{variable}"),
            F.count(f"_delta_{variable}").alias(
                f"_dn_{variable}"
            ),
            F.expr(
                "percentile_approx("
                f"_delta_{variable}, "
                "array(0.25, 0.5, 0.75), 100"
                ")"
            ).alias(f"_dq_{variable}")
        ])

    reference = (
        frame.filter(F.col("forest_id").isNotNull())
        .groupBy("forest_id", "date")
        .agg(*quantile_expressions)
    )

    result = frame.join(
        reference, ["forest_id", "date"], "left"
    )

    flag_columns = []
    invalid_all = []

    for variable in WEATHER:
        value = F.col(variable)
        q = F.col(f"_q_{variable}")
        dq = F.col(f"_dq_{variable}")

        q1 = F.element_at(q, 1)
        median = F.element_at(q, 2)
        q3 = F.element_at(q, 3)
        iqr = q3 - q1

        delta_q1 = F.element_at(dq, 1)
        delta_median = F.element_at(dq, 2)
        delta_q3 = F.element_at(dq, 3)
        delta_iqr = delta_q3 - delta_q1

        missing_name = f"{variable}_missing_flag"
        invalid_name = f"{variable}_invalid_flag"
        iqr_name = f"{variable}_silver_iqr_outlier_flag"
        forest_name = f"{variable}_forest_outlier_flag"
        spike_name = f"{variable}_forest_spike_flag"

        missing = value.isNull() | F.isnan(
            value.cast("double")
        )

        # Existing relational QC rules from Silver.
        invalid_sources = []

        if variable in ("tmmn", "tmmx"):
            invalid_sources.append("qc_flag_tmmn_gt_tmmx")

        if variable in ("rmin", "rmax"):
            invalid_sources.append("qc_flag_rmin_gt_rmax")

        invalid = F.lit(False)

        for source in invalid_sources:
            if source in frame.columns:
                invalid = (
                    invalid |
                    F.coalesce(
                        F.col(source).cast("boolean"),
                        F.lit(False)
                    )
                )

        silver_flag = f"qc_outlier_iqr_{variable}"

        if silver_flag in frame.columns:
            silver_outlier = F.coalesce(
                F.col(silver_flag).cast("boolean"),
                F.lit(False)
            )
        else:
            silver_outlier = F.lit(False)

        forest_outlier = (
            (F.col(f"_n_{variable}") >= 10)
            & (iqr > 0)
            & value.isNotNull()
            & (
                (value < q1 - 1.5 * iqr)
                | (value > q3 + 1.5 * iqr)
            )
        )

        delta = F.col(f"_delta_{variable}")

        forest_spike = (
            (F.col(f"_dn_{variable}") >= 10)
            & (delta_iqr > 0)
            & delta.isNotNull()
            & (
                F.abs(delta - delta_median)
                > 3.0 * delta_iqr
            )
        )

        result = (
            result
            .withColumn(missing_name, missing)
            .withColumn(invalid_name, invalid)
            .withColumn(iqr_name, silver_outlier)
            .withColumn(
                forest_name,
                F.coalesce(forest_outlier, F.lit(False))
            )
            .withColumn(
                spike_name,
                F.coalesce(forest_spike, F.lit(False))
            )
            .withColumn(
                f"{variable}_forest_median",
                median
            )
            .withColumn(
                f"{variable}_forest_iqr",
                iqr
            )
            .withColumn(
                f"{variable}_day_change",
                delta
            )
        )

        flag_columns.extend([
            missing_name,
            invalid_name,
            iqr_name,
            forest_name,
            spike_name
        ])

        invalid_all.append(invalid_name)

    categories = {
        "missing_flag_count": [
            c for c in flag_columns
            if c.endswith("_missing_flag")
        ],
        "invalid_flag_count": invalid_all,
        "silver_iqr_outlier_count": [
            c for c in flag_columns
            if c.endswith("_silver_iqr_outlier_flag")
        ],
        "forest_outlier_count": [
            c for c in flag_columns
            if c.endswith("_forest_outlier_flag")
        ],
        "forest_spike_count": [
            c for c in flag_columns
            if c.endswith("_forest_spike_flag")
        ],
    }

    for name, cols in categories.items():
        expression = F.lit(0)

        for col in cols:
            expression = expression + F.when(
                F.col(col), 1
            ).otherwise(0)

        result = result.withColumn(name, expression)

    result = result.withColumn(
        "has_weather_anomaly",
        (
            (F.col("missing_flag_count") > 0)
            | (F.col("invalid_flag_count") > 0)
            | (F.col("silver_iqr_outlier_count") > 0)
            | (F.col("forest_outlier_count") > 0)
            | (F.col("forest_spike_count") > 0)
        )
    )

    # Preserve every existing original Silver QC flag.
    core = [
        "station_id",
        "forest_id",
        "date",
        "latitude",
        "longitude",
        "weather_complete",
        "weather_missing_count",
        "weather_qc_flag_count",
    ]

    per_variable = []

    for variable in WEATHER:
        per_variable.extend([
            variable,
            f"{variable}_missing_flag",
            f"{variable}_invalid_flag",
            f"{variable}_silver_iqr_outlier_flag",
            f"{variable}_forest_outlier_flag",
            f"{variable}_forest_spike_flag",
            f"{variable}_forest_median",
            f"{variable}_forest_iqr",
            f"{variable}_day_change",
        ])

    output = (
        core
        + list(WEATHER)
        + original_qc
        + per_variable
        + list(categories)
        + ["has_weather_anomaly"]
    )

    # Avoid duplicate columns in the output projection.
    output = list(dict.fromkeys(output))

    return result.select(*output)


def _quality_forest_daily(quality):
    from pyspark.sql import functions as F

    return (
        quality
        .filter(F.col("forest_id").isNotNull())
        .groupBy("forest_id", "date")
        .agg(
            F.count("*").alias("quality_station_count"),
            F.sum(
                F.when(F.col("has_weather_anomaly"), 1).otherwise(0)
            ).alias("anomalous_station_count"),
            F.sum(
                F.when(
                    F.col("missing_flag_count") > 0, 1
                ).otherwise(0)
            ).alias("stations_with_missing"),
            F.sum(
                F.when(
                    F.col("invalid_flag_count") > 0, 1
                ).otherwise(0)
            ).alias("stations_with_invalid"),
            F.sum(
                F.when(
                    F.col("silver_iqr_outlier_count") > 0, 1
                ).otherwise(0)
            ).alias("stations_with_silver_outlier"),
            F.sum(
                F.when(
                    F.col("forest_outlier_count") > 0, 1
                ).otherwise(0)
            ).alias("stations_with_forest_outlier"),
            F.sum(
                F.when(
                    F.col("forest_spike_count") > 0, 1
                ).otherwise(0)
            ).alias("stations_with_forest_spike"),
            F.sum("missing_flag_count").alias(
                "missing_value_count"
            ),
            F.sum("invalid_flag_count").alias(
                "invalid_value_count"
            ),
            F.sum("forest_outlier_count").alias(
                "forest_outlier_value_count"
            ),
            F.sum("forest_spike_count").alias(
                "forest_spike_value_count"
            ),
        )
        .withColumn(
            "anomalous_station_ratio",
            F.col("anomalous_station_count")
            / F.col("quality_station_count")
        )
    )


def run(root: Path):
    import geopandas as gpd
    from pyspark.sql import functions as F, Window as W

    logging.basicConfig(level=logging.INFO)

    root = Path(root)
    silver = root / "data" / "silver"
    gold = root / "data" / "gold" / "serving_v2"

    gold.mkdir(parents=True, exist_ok=True)

    start = date.fromisoformat(
        os.getenv("START_DATE", "2023-01-01")
    )
    end = date.fromisoformat(
        os.getenv("END_DATE", "2024-12-31")
    )

    if end < start:
        raise ValueError("Invalid serving date interval")

    spark = session()

    try:
        station_dim = spark.read.parquet(
            str(silver / "dimensions/dim_station.parquet")
        )

        _validate_unique(
            station_dim.select("station_id"),
            "station_id",
            "dim_station",
        )

        mapping = spark.read.parquet(
            str(
                silver
                / "dashboard_v2/dim_station_region_map.parquet"
            )
        ).select(
            "station_id", "gacc_id", "gacc_name"
        )

        _validate_unique(
            mapping.select("station_id"),
            "station_id",
            "dim_station_region_map",
        )

        region = spark.read.parquet(
            str(silver / "dashboard_v2/dim_region.parquet")
        ).select(
            "gacc_id", "gacc_name"
        ).distinct()

        forest_gdf = gpd.read_file(
            silver / "dimensions/dim_forest.geojson"
        )

        forest = spark.createDataFrame(
            forest_gdf[
                ["forest_id", "forest_name"]
            ].astype(str)
        ).distinct()

        det = (
            spark.read.parquet(
                str(silver / "facts/fact_fire_detection")
            )
            .withColumn("date", F.to_date("date"))
            .filter(
                (F.col("date") >= F.lit(start.isoformat()))
                & (F.col("date") <= F.lit(end.isoformat()))
            )
        )

        # Include unmatched HMS in all fire aggregates.
        reg_fire = _daily_fire(det, "gacc_id")
        forest_fire = _daily_fire(det, "forest_id")

        # Monthly processing avoids one huge station-day window.
        for first, last in _month_range(start, end):
            LOG.info(
                "Serving month %s through %s", first, last
            )

            station_data = _read_month(
                spark,
                silver,
                first,
                last,
                history_days=1,
            )

            station_data = _attach_station(
                station_data, station_dim
            )

            station_data = station_data.join(
                F.broadcast(
                    mapping.select("station_id", "gacc_id")
                ),
                "station_id",
                "left",
            )

            # Quality requires yesterday for temporal change.
            # Keep the previous day in the calculation but exclude
            # it from the current month's output.
            quality = _quality_station_daily(station_data)

            quality = quality.filter(
                (F.col("date") >= F.lit(first.isoformat()))
                & (F.col("date") <= F.lit(last.isoformat()))
            )

            _write_month(
                quality,
                gold,
                "gold_station_weather_quality_daily",
                first.year,
                first.month,
            )

            # Read committed Quality output to avoid recomputing
            # expensive quantiles during the next aggregation.
            quality_path = (
                gold
                / "gold_station_weather_quality_daily"
                / f"year={first.year}"
                / f"month={first.month}"
            )

            quality_saved = spark.read.parquet(
                str(quality_path)
            )

            forest_quality = _quality_forest_daily(
                quality_saved
            )

            _write_month(
                forest_quality,
                gold,
                "gold_forest_weather_quality_daily",
                first.year,
                first.month,
            )

            current = station_data.filter(
                (F.col("date") >= F.lit(first.isoformat()))
                & (F.col("date") <= F.lit(last.isoformat()))
            )

            calendar = (
                spark.range((last - first).days + 1)
                .select(
                    F.date_add(
                        F.to_date(
                            F.lit(first.isoformat())
                        ),
                        F.col("id").cast("int"),
                    ).alias("date")
                )
            )

            region_spine = region.crossJoin(calendar)
            forest_spine = forest.crossJoin(calendar)

            rw = _daily_weather(current, "gacc_id")
            fw = _daily_weather(current, "forest_id")

            rf = reg_fire.filter(
                (F.col("date") >= F.lit(first.isoformat()))
                & (F.col("date") <= F.lit(last.isoformat()))
            )

            ff = forest_fire.filter(
                (F.col("date") >= F.lit(first.isoformat()))
                & (F.col("date") <= F.lit(last.isoformat()))
            )

            region_daily = _combine(
                region_spine, rw, rf, "gacc_id"
            )

            forest_daily = _combine(
                forest_spine, fw, ff, "forest_id"
            )

            forest_daily = forest_daily.join(
                forest_quality,
                ["forest_id", "date"],
                "left",
            )

            _write_month(
                region_daily,
                gold,
                "gold_region_daily",
                first.year,
                first.month,
            )

            _write_month(
                forest_daily,
                gold,
                "gold_forest_daily",
                first.year,
                first.month,
            )

            LOG.info("Serving month completed: %s", first)

        # Read committed daily serving tables.
        reg_daily = spark.read.parquet(
            str(gold / "gold_region_daily")
        )

        for_daily = spark.read.parquet(
            str(gold / "gold_forest_daily")
        )

        _write(
            reg_daily.groupBy(
                "gacc_id",
                "gacc_name",
                "year",
                "month",
            ).agg(
                F.sum("hms_detection_count").alias(
                    "hms_detection_count"
                ),
                F.max("station_count").alias("station_count"),
                F.avg("avg_tmmx").alias("avg_tmmx"),
                F.max("max_tmmx").alias("max_tmmx"),
                F.avg("avg_pr").alias("avg_pr"),
                F.sum("avg_pr").alias(
                    "monthly_sum_of_daily_station_means"
                ),
                F.avg("avg_erc").alias("avg_erc"),
                F.max("max_erc").alias("max_erc"),
                F.avg("avg_vpd").alias("avg_vpd"),
            ),
            gold / "gold_region_monthly",
        )

        _write(
            reg_daily.groupBy(
                "gacc_id", "gacc_name"
            ).agg(
                F.max("date").alias("snapshot_date"),
                F.sum("hms_detection_count").alias(
                    "hms_detections_period"
                ),
                F.max("station_count").alias("station_count"),
                F.sum("stations_with_detection").alias(
                    "station_detection_days"
                ),
                F.avg("avg_erc").alias("avg_erc_period"),
                F.max("max_erc").alias("max_erc_period"),
                F.avg("avg_vpd").alias("avg_vpd_period"),
                F.avg("avg_tmmx").alias("avg_tmmx_period"),
                F.avg("avg_pr").alias("avg_pr_period"),
                F.avg(
                    F.when(
                        F.col("station_day_rows") > 0,
                        F.col("complete_station_days")
                        / F.col("station_day_rows"),
                    )
                ).alias("weather_completeness_ratio"),
            ),
            gold / "gold_region_overview",
        )

        _write(
            for_daily.groupBy(
                "forest_id", "forest_name"
            ).agg(
                F.max("date").alias("snapshot_date"),
                F.max("station_count").alias("station_count"),
                F.sum("hms_detection_count").alias(
                    "hms_detections_period"
                ),
                F.avg("avg_erc").alias("avg_erc_period"),
                F.max("max_erc").alias("max_erc_period"),
                F.avg("avg_vpd").alias("avg_vpd_period"),
                F.avg("avg_tmmx").alias("avg_tmmx_period"),
                F.avg(
                    F.when(
                        F.col("station_day_rows") > 0,
                        F.col("complete_station_days")
                        / F.col("station_day_rows"),
                    )
                ).alias("weather_completeness_ratio"),
            ),
            gold / "gold_forest_overview",
        )

        assigned = (
            mapping.filter(F.col("gacc_id").isNotNull())
            .select("station_id").distinct().count()
        )

        # System-wide HMS must come directly from the detection fact.
        # Do not rely on GACC sums, which may exclude missing GACC IDs.
        hms_total = det.count()

        system = reg_daily.agg(
            F.max("date").alias("snapshot_date"),
            F.countDistinct("gacc_id").alias("gacc_count"),
            F.sum("stations_with_detection").alias(
                "station_detection_days"
            ),
            F.avg("avg_erc").alias("avg_erc_period"),
            F.max("max_erc").alias("max_erc_period"),
            F.avg("avg_vpd").alias("avg_vpd_period"),
            F.avg("avg_tmmx").alias("avg_tmmx_period"),
            F.avg("avg_pr").alias("avg_pr_period"),
        )

        system = (
            system
            .withColumn(
                "assigned_station_count",
                F.lit(assigned)
            )
            .withColumn(
                "hms_detections_period",
                F.lit(hms_total)
            )
        )

        _write(
            system,
            gold / "gold_system_overview",
        )

        # Latest station records, including dimensions not stored in mart.
        last_month = date(end.year, end.month, 1)

        latest_data = _read_month(
            spark,
            silver,
            last_month,
            end,
        )

        latest_data = _attach_station(
            latest_data, station_dim
        )

        latest_data = latest_data.join(
            F.broadcast(mapping),
            "station_id",
            "left",
        )

        w = W.partitionBy("station_id").orderBy(
            F.col("date").desc()
        )

        latest = (
            latest_data
            .withColumn("_rn", F.row_number().over(w))
            .filter(F.col("_rn") == 1)
        )

        _write(
            latest.select(
                "station_id",
                "forest_id",
                "gacc_id",
                "gacc_name",
                "latitude",
                "longitude",
                F.col("date").alias("latest_data_date"),
                *WEATHER,
                "weather_complete",
                "weather_missing_count",
                "weather_qc_flag_count",
            ),
            gold / "gold_station_latest",
        )

        LOG.info("SPARK SERVING COMPLETED")

    finally:
        spark.stop()

