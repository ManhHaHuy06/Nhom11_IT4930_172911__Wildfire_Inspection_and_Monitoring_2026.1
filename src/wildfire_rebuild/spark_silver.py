"""Wildfire Lakehouse V3: Spark-native integration of GridMET variable checkpoints.

Source-specific task must have prepared stations, landcover, HMS and 30
validated GridMET checkpoints. No crawler, no Pandas join, no MTBS.

This writes partitioned Parquet directories at facts/fact_weather_daily,
integrated/fact_fire_station_daily and integrated/mart_station_daily.
The old single-file .parquet inputs are NOT deleted.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import DataFrame, functions as F
from pyspark.sql import SparkSession

GRIDMET_VARIABLES = (
    "tmmx", "tmmn", "pr", "rmax", "rmin", "sph", "srad", "vs",
    "bi", "fm100", "fm1000", "erc", "etr", "pet", "vpd",
)
HARD_BOUNDS = {
    "tmmx": (-90.0, 70.0), "tmmn": (-90.0, 70.0),
    "pr": (0.0, None), "rmax": (0.0, 100.0),
    "rmin": (0.0, 100.0), "srad": (0.0, None),
    "vs": (0.0, None), "vpd": (0.0, None), "sph": (0.0, None),
}


def log(message):
    print(f"[SPARK SILVER V3] {message}", flush=True)


def required(df: DataFrame, cols, name: str):
    missing = set(cols) - set(df.columns)
    if missing:
        raise RuntimeError(f"{name}: missing columns: {sorted(missing)}")


def unique(df: DataFrame, keys, name: str):
    if df.filter(" OR ".join(f"{key} IS NULL" for key in keys)).limit(1).count():
        raise RuntimeError(f"{name}: null key")
    if df.groupBy(*keys).count().filter(F.col("count") > 1).limit(1).count():
        raise RuntimeError(f"{name}: duplicate key")


def _check_checkpoint(folder: Path, year: int, var: str, station_count: int,
                      expected_days: int, fingerprint: str) -> Path:
    import pyarrow.parquet as pq
    p = folder / f"{var}.parquet"
    marker = folder / f"{var}.json"
    if not p.is_file() or not marker.is_file():
        raise FileNotFoundError(f"Checkpoint missing: {p} / {marker}")
    meta = json.loads(marker.read_text(encoding="utf-8"))
    checks = {"version": 1, "year": year, "variable": var,
              "station_count": station_count, "station_fingerprint": fingerprint,
              "expected_rows": station_count * expected_days,
              "start_date": f"{year}-01-01", "end_date": f"{year}-12-31"}
    for key, expected in checks.items():
        if meta.get(key) != expected:
            raise RuntimeError(f"Invalid checkpoint {year}/{var}: {key} != {expected}")
    with pq.ParquetFile(p) as pf:
        if pf.metadata.num_rows != station_count * expected_days:
            raise RuntimeError(f"Incomplete checkpoint {p}")
        if set(pf.schema_arrow.names) != {"station_id", "date", var}:
            raise RuntimeError(f"Checkpoint schema mismatch {p}")
    if not isinstance(meta.get("unit_audit"), dict):
        raise RuntimeError(f"Checkpoint missing unit audit {p}")
    return p


def _date_filtered(spark, source: Path, first: date, after: date):
    # Filter the physical timestamp column before casting so Parquet can push
    # the filter down where supported. All timestamps use the UTC session.
    return spark.read.parquet(str(source)).filter(
        (F.col("date") >= F.lit(first.isoformat()))
        & (F.col("date") < F.lit(after.isoformat()))
    )


def _weather_batch(spark, sources: dict[str, Path], first: date, after: date,
                   station_ids: DataFrame) -> DataFrame:
    """Join only 1-3 days by default (~108,828 station-days for 3 days)."""
    result = None
    for var in GRIDMET_VARIABLES:
        part = _date_filtered(spark, sources[var], first, after).select(
            F.col("station_id").cast("string").alias("station_id"),
            F.to_date("date").alias("date"),
            F.col(var).cast("double").alias(var),
        )
        result = part if result is None else result.join(part, ["station_id", "date"], "left")
    # These checkpoints have already been validated against dim_station.
    return result.join(F.broadcast(station_ids), "station_id", "inner")


def _clean_var(var: str):
    value = F.col(var).cast("double")
    condition = F.isnan(value)
    if var in HARD_BOUNDS:
        minimum, maximum = HARD_BOUNDS[var]
        if minimum is not None:
            condition = condition | (value < F.lit(minimum))
        if maximum is not None:
            condition = condition | (value > F.lit(maximum))
    return F.when(condition, F.lit(None).cast("double")).otherwise(value)


def _monthly_iqr(spark, sources: dict[str, Path], first: date, after: date):
    """Monthly IQR, computed one source variable at a time (no 15-way join).

    Same quantile definition and 3*IQR threshold as the original monthly QC.
    Checkpoints include precisely the canonical station/date universe; the
    separately validated station set is the same as the join input.
    """
    bounds = {}
    for var in GRIDMET_VARIABLES:
        clean = _date_filtered(spark, sources[var], first, after).select(
            _clean_var(var).alias(var)
        )
        q = clean.approxQuantile(var, [0.25, 0.75], 0.01)
        if len(q) == 2 and q[1] > q[0]:
            width = q[1] - q[0]
            bounds[var] = [q[0] - 3 * width, q[1] + 3 * width]
        else:
            bounds[var] = None
    return bounds


def _weather_quality(weather: DataFrame, bounds: dict) -> DataFrame:
    df = weather
    for var in GRIDMET_VARIABLES:
        df = df.withColumn(var, _clean_var(var))
    df = df.withColumn("qc_flag_tmmn_gt_tmmx", F.coalesce(F.col("tmmn") > F.col("tmmx"), F.lit(False)))
    df = df.withColumn("qc_flag_rmin_gt_rmax", F.coalesce(F.col("rmin") > F.col("rmax"), F.lit(False)))
    for var in GRIDMET_VARIABLES:
        limits = bounds[var]
        flag = F.lit(False) if limits is None else F.coalesce(
            (F.col(var) < limits[0]) | (F.col(var) > limits[1]), F.lit(False)
        )
        df = df.withColumn(f"qc_outlier_iqr_{var}", flag)
    missing = sum((F.when(F.col(var).isNull(), F.lit(1)).otherwise(F.lit(0)) for var in GRIDMET_VARIABLES), F.lit(0))
    flags = ["qc_flag_tmmn_gt_tmmx", "qc_flag_rmin_gt_rmax"] + [f"qc_outlier_iqr_{v}" for v in GRIDMET_VARIABLES]
    df = df.withColumn("weather_missing_count", missing)
    df = df.withColumn("weather_complete", F.col("weather_missing_count") == 0)
    df = df.withColumn("weather_qc_flag_count", sum((F.col(c).cast("int") for c in flags), F.lit(0)))
    return df


def _rows_from_parquet(path: Path) -> int:
    """Count rows from Parquet footers without loading the data into memory."""
    import pyarrow.parquet as pq
    files = list(path.rglob("*.parquet"))
    if not files:
        raise RuntimeError(f"Missing output Parquet parts: {path}")
    return sum(pq.read_metadata(f).num_rows for f in files)


def _atomic_json(path: Path, payload: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + ".writing")
    temp.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    temp.replace(path)


def _write_checked(df: DataFrame, output: Path, expected_rows: int,
                   keys: list[str]):
    """Write isolated batch then atomically expose it; reject partial output."""
    output.parent.mkdir(parents=True, exist_ok=True)
    tmp = output.with_name(output.name + ".writing")
    if tmp.exists():
        shutil.rmtree(tmp)
    df.coalesce(2).write.mode("errorifexists").parquet(str(tmp))
    if _rows_from_parquet(tmp) != expected_rows:
        raise RuntimeError(f"Batch row mismatch at {tmp}: "
                           f"{_rows_from_parquet(tmp):,} vs {expected_rows:,}")
    # Validation is performed on the MATERIALIZED batch, not a 15-way join.
    check = df.sparkSession.read.parquet(str(tmp))
    unique(check, keys, output.name)
    tmp.rename(output)


def _batch_rows(stage_batch: Path, published: Path, year: int, month: int, label: str):
    """Count either original batch part files or already flattened part files."""
    import pyarrow.parquet as pq
    files = list(stage_batch.glob("*.parquet"))
    if not files:
        partition = published / f"year={year}" / f"month={month}"
        files = list(partition.glob(f"batch_{label}_*.parquet"))
    if not files:
        return 0
    return sum(pq.read_metadata(file).num_rows for file in files)


def _flatten_batch_outputs(staged: Path, published: Path):
    """Move batch part files into year/month partitions without copying data.

    Idempotent if interrupted: each file's unique batch prefix is preserved.
    """
    published.mkdir(parents=True, exist_ok=True)
    for marker in sorted(staged.glob("year=*/month=*/batch=*/done.json")):
        batch_dir = marker.parent
        relative = batch_dir.relative_to(staged)
        year, month, batch = relative.parts
        target = published / year / month
        target.mkdir(parents=True, exist_ok=True)
        for file in sorted(batch_dir.glob("*.parquet")):
            name = batch.replace("=", "_") + "_" + file.name
            destination = target / name
            if destination.exists():
                continue
            file.rename(destination)
    # Spark expects no empty data partition folders, so only part files move.

def _spark_compatible_parquet(source: Path, cache_root: Path) -> Path:
    """Convert only nanosecond timestamp columns to microseconds for Spark 3.5.

    Preserve source files; stream Arrow record batches to bound peak memory.
    Compatible copies are reusable only if source path, size and mtime match.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    source = Path(source)
    pf = pq.ParquetFile(source)
    schema = pf.schema_arrow
    replacement = []
    changed = []
    for field in schema:
        field_type = field.type
        if pa.types.is_timestamp(field_type) and field_type.unit == "ns":
            replacement.append(field.with_type(pa.timestamp("us", tz=field_type.tz)))
            changed.append(field.name)
        else:
            replacement.append(field)
    if not changed:
        return source

    target_schema = pa.schema(replacement, metadata=None)
    source_stat = source.stat()
    identity = hashlib.sha256(str(source.resolve()).encode("utf-8")).hexdigest()[:20]
    destination = cache_root / identity / source.name
    marker = destination.with_suffix(".json")
    expected = {
        "source_path": str(source.resolve()),
        "source_size": source_stat.st_size,
        "source_mtime_ns": source_stat.st_mtime_ns,
        "source_rows": pf.metadata.num_rows,
        "converted_timestamp_columns": changed,
        "conversion": "timestamp_ns_to_us",
    }
    if destination.is_file() and marker.is_file():
        try:
            saved = json.loads(marker.read_text(encoding="utf-8"))
            if all(saved.get(k) == v for k, v in expected.items()):
                with pq.ParquetFile(destination) as check:
                    if (check.metadata.num_rows == expected["source_rows"]
                            and check.schema_arrow.equals(target_schema, check_metadata=False)):
                        log(f"Spark-compatible Parquet HIT {source.name}: {changed}")
                        return destination
        except Exception as exc:
            log(f"Spark-compatible Parquet cache invalid {source.name}: {exc}")

    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp = destination.with_name(destination.name + ".writing")
    tmp.unlink(missing_ok=True)
    log(f"Converting timestamp ns -> us: {source.name}; columns={changed}; "
        f"rows={pf.metadata.num_rows:,}")
    try:
        with pq.ParquetWriter(tmp, target_schema, compression="snappy") as writer:
            for batch in pf.iter_batches(batch_size=50000):
                table = pa.Table.from_batches([batch])
                # microsecond is sufficient for daily HMS/GridMET features;
                # conversion may discard sub-microsecond precision, if present.
                converted = table.cast(target_schema, safe=False)
                writer.write_table(converted)
                del converted, table
        with pq.ParquetFile(tmp) as check:
            if check.metadata.num_rows != expected["source_rows"]:
                raise RuntimeError(f"Conversion row-count mismatch for {source}")
            if not check.schema_arrow.equals(target_schema, check_metadata=False):
                raise RuntimeError(f"Conversion schema mismatch for {source}")
        tmp.replace(destination)
        meta_tmp = marker.with_name(marker.name + ".writing")
        meta_tmp.write_text(json.dumps(expected, indent=2), encoding="utf-8")
        meta_tmp.replace(marker)
    finally:
        tmp.unlink(missing_ok=True)
    log(f"Spark-compatible Parquet SAVED {destination}")
    return destination


def run(root: Path):
    import pandas as pd

    root = Path(root)
    base = root / "data" / "silver"
    cache = Path(os.environ.get("WILDFIRE_WEATHER_CHECKPOINT_DIR", str(root / "data" / "weather_checkpoints_v3")))
    start = date.fromisoformat(os.environ.get("START_DATE", "2023-01-01"))
    finish = date.fromisoformat(os.environ.get("END_DATE", "2024-12-31"))
    if start > finish or start != date(start.year, 1, 1) or finish != date(finish.year, 12, 31):
        raise RuntimeError("V3 Spark Silver requires complete calendar years")

    batch_days = int(os.environ.get("SPARK_SILVER_BATCH_DAYS", "3"))
    if not 1 <= batch_days <= 7:
        raise ValueError("SPARK_SILVER_BATCH_DAYS must be between 1 and 7")
    local_cores = int(os.environ.get("SPARK_SILVER_LOCAL_CORES", "2"))
    driver_memory = os.environ.get("SPARK_SILVER_DRIVER_MEMORY", "3g")
    spark = (SparkSession.builder
             .appName("Wildfire-V3-Spark-Silver-Batches")
             .master(f"local[{local_cores}]")
             .config("spark.driver.memory", driver_memory)
             .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SILVER_SHUFFLE_PARTITIONS", "8"))
             .config("spark.sql.adaptive.enabled", "true")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    stage = base / ".spark_silver_resume_v3"
    stage.mkdir(parents=True, exist_ok=True)
    compat_root = root / "data" / "_spark_timestamp_compat_v3"
    try:
        stations_path = base / "dimensions/dim_station.parquet"
        station_attrs = pd.read_parquet(stations_path, columns=["station_id", "latitude", "longitude"])
        fingerprint = hashlib.sha256(
            pd.util.hash_pandas_object(station_attrs, index=False).to_numpy().tobytes()
        ).hexdigest()
        stations = spark.read.parquet(str(stations_path))
        landcover = spark.read.parquet(str(base / "facts/fact_landcover_station.parquet"))
        detections_source = _spark_compatible_parquet(base / "facts/fact_fire_detection.parquet", compat_root)
        detections = spark.read.parquet(str(detections_source))
        required(stations, ["station_id", "latitude", "longitude", "forest_id"], "dim_station")
        required(landcover, ["station_id", "landfire_value", "tree_cover_pct"], "landcover")
        required(detections, ["detection_id", "station_id", "forest_id", "date"], "HMS")
        unique(stations, ["station_id"], "dim_station")
        unique(landcover, ["station_id"], "landcover")
        station_count = stations.count()
        if station_count != len(station_attrs):
            raise RuntimeError("Station count inconsistent")
        lookup = stations.select("station_id")
        weather_sources = {}
        for year in range(start.year, finish.year + 1):
            folder = cache / f"year={year}"
            year_days = (date(year + 1, 1, 1) - date(year, 1, 1)).days
            weather_sources[year] = {
                var: _spark_compatible_parquet(
                    _check_checkpoint(folder, year, var, station_count, year_days, fingerprint), compat_root
                ) for var in GRIDMET_VARIABLES
            }
            log(f"Validated 15 GridMET checkpoint files for {year}")

        inputs = [stations_path, base / "facts/fact_landcover_station.parquet", detections_source]
        inputs.extend(weather_sources[y][v] for y in weather_sources for v in GRIDMET_VARIABLES)
        signature = {
            "format_version": 3,
            "start": start.isoformat(), "end": finish.isoformat(),
            "station_count": station_count, "station_fingerprint": fingerprint,
            "batch_days": batch_days,
            "inputs": [{"path": str(p.resolve()), "size": p.stat().st_size, "mtime_ns": p.stat().st_mtime_ns} for p in inputs],
        }
        signature_file = stage / "inputs.json"
        if signature_file.exists():
            if json.loads(signature_file.read_text(encoding="utf-8")) != signature:
                raise RuntimeError(f"Resume staging belongs to different inputs/settings: {stage}. "
                                   "Preserve it for inspection or move it aside before retrying.")
        else:
            if any(stage.iterdir()):
                raise RuntimeError(f"Unexpected staging without manifest: {stage}")
            _atomic_json(signature_file, signature)

        detections = detections.withColumn("date", F.to_date("date")).filter(
            F.col("forest_id").isNotNull() & F.col("date").between(start.isoformat(), finish.isoformat())
        )
        matched = detections.filter(F.col("station_id").isNotNull())
        if matched.join(stations.select("station_id"), "station_id", "left_anti").limit(1).count():
            raise RuntimeError("HMS station_id foreign key violation")
        agg = [F.countDistinct("detection_id").alias("hms_detection_count")]
        if "frp" in matched.columns:
            agg += [F.sum("frp").alias("hms_total_frp"), F.avg("frp").alias("hms_mean_frp"), F.max("frp").alias("hms_max_frp")]
        fire = matched.groupBy("station_id", "date").agg(*agg)
        if "frp" not in matched.columns:
            fire = (fire.withColumn("hms_total_frp", F.lit(None).cast("double"))
                        .withColumn("hms_mean_frp", F.lit(None).cast("double"))
                        .withColumn("hms_max_frp", F.lit(None).cast("double")))
        fire = fire.withColumn("hms_detection_observed", F.lit(True)).withColumn("hms_source", F.lit("NOAA_HMS"))
        fire_out = stage / "integrated/fact_fire_station_daily"
        detection_out = stage / "facts/fact_fire_detection"
        if not fire_out.exists():
            unique(fire, ["station_id", "date"], "fact_fire_station_daily")
            temp_fire = fire_out.with_name(fire_out.name + ".writing")
            if temp_fire.exists():
                shutil.rmtree(temp_fire)
            temp_fire.parent.mkdir(parents=True, exist_ok=True)
            fire.withColumn("year", F.year("date")).write.partitionBy("year").parquet(str(temp_fire))
            temp_fire.rename(fire_out)
        if not detection_out.exists():
            temp_det = detection_out.with_name(detection_out.name + ".writing")
            if temp_det.exists():
                shutil.rmtree(temp_det)
            temp_det.parent.mkdir(parents=True, exist_ok=True)
            detections.withColumn("year", F.year("date")).write.partitionBy("year").parquet(str(temp_det))
            temp_det.rename(detection_out)
        fire = spark.read.parquet(str(fire_out)).drop("year")
        import pyarrow.parquet as pq
        if _rows_from_parquet(detection_out) != pq.read_metadata(detections_source).num_rows:
            raise RuntimeError("HMS detections changed from forest-only Source Silver; inspect input")

        weather_batches = stage / "batches/weather"
        mart_batches = stage / "batches/mart"
        total = 0
        for year in range(start.year, finish.year + 1):
            for month in range(1, 13):
                begin = date(year, month, 1)
                after_month = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
                quantile_file = stage / "qc" / f"{year}-{month:02d}.json"
                if quantile_file.is_file():
                    bounds = json.loads(quantile_file.read_text(encoding="utf-8"))["bounds"]
                    log(f"IQR cache HIT {year}-{month:02d}")
                else:
                    log(f"IQR month {year}-{month:02d}, one GridMET variable at a time")
                    bounds = _monthly_iqr(spark, weather_sources[year], begin, after_month)
                    _atomic_json(quantile_file, {"bounds": bounds})
                cursor = begin
                while cursor < after_month:
                    after = min(cursor + timedelta(days=batch_days), after_month)
                    expected_rows = station_count * (after - cursor).days
                    label = f"{cursor.isoformat()}_{(after - timedelta(days=1)).isoformat()}"
                    w = weather_batches / f"year={year}" / f"month={month}" / f"batch={label}"
                    m = mart_batches / f"year={year}" / f"month={month}" / f"batch={label}"
                    w_marker, m_marker = w / "done.json", m / "done.json"
                    if w_marker.is_file() and _batch_rows(w, stage / "facts/fact_weather_daily", year, month, label) == expected_rows:
                        log(f"WEATHER HIT {label}: {expected_rows:,} rows")
                    else:
                        if w.exists():
                            shutil.rmtree(w)
                        log(f"WEATHER START {label}: {expected_rows:,} rows, {batch_days}-day setting")
                        weather = _weather_batch(spark, weather_sources[year], cursor, after, lookup)
                        weather = _weather_quality(weather, bounds)
                        _write_checked(weather, w, expected_rows, ["station_id", "date"])
                        _atomic_json(w_marker, {"rows": expected_rows, "start": cursor.isoformat(), "after": after.isoformat()})
                        log(f"WEATHER DONE {label}")
                    if m_marker.is_file() and _batch_rows(m, stage / "integrated/mart_station_daily", year, month, label) == expected_rows:
                        log(f"MART HIT {label}: {expected_rows:,} rows")
                    else:
                        if m.exists():
                            shutil.rmtree(m)
                        # Read only Parquet part files. The batch directory also
                        # contains done.json, which Spark must not parse as Parquet.
                        parquet_parts = sorted(w.glob("*.parquet"))
                        if not parquet_parts:
                            raise RuntimeError("Weather batch has been moved into final staging; "
                                               "mart missing: preserve stage and inspect before retry")
                        month_weather = spark.read.parquet(*[str(p) for p in parquet_parts])
                        mart = month_weather.join(F.broadcast(landcover), "station_id", "left").join(
                            fire.filter(F.col("date").between(cursor.isoformat(), (after - timedelta(days=1)).isoformat())),
                            ["station_id", "date"], "left"
                        )
                        mart = mart.withColumn("hms_detection_observed", F.coalesce(F.col("hms_detection_observed"), F.lit(False)))
                        _write_checked(mart, m, expected_rows, ["station_id", "date"])
                        _atomic_json(m_marker, {"rows": expected_rows, "start": cursor.isoformat(), "after": after.isoformat()})
                        log(f"MART DONE {label}")
                    total += expected_rows
                    cursor = after
                log(f"Month done {year}-{month:02d}; cumulative expected={total:,}")

        weather_out = stage / "facts/fact_weather_daily"
        mart_out = stage / "integrated/mart_station_daily"
        # All batches have committed independently. Flatten into the required
        # business-oriented year/month layout using atomic same-volume renames.
        _flatten_batch_outputs(weather_batches, weather_out)
        _flatten_batch_outputs(mart_batches, mart_out)
        if _rows_from_parquet(weather_out) != total or _rows_from_parquet(mart_out) != total:
            raise RuntimeError("Output cardinality mismatch; stage preserved for inspection")

        targets = [
            (weather_out, base / "facts/fact_weather_daily"),
            (mart_out, base / "integrated/mart_station_daily"),
            (fire_out, base / "integrated/fact_fire_station_daily"),
            (detection_out, base / "facts/fact_fire_detection"),
        ]
        for source, target in targets:
            if target.exists():
                raise RuntimeError(f"Destination already exists: {target}; staging preserved")
        for source, target in targets:
            target.parent.mkdir(parents=True, exist_ok=True)
            source.rename(target)
        result = {"stations": station_count, "weather_station_days": total,
                  "batch_days": batch_days,
                  "products": [str(target.relative_to(base)) for _, target in targets]}
        report = base / "reports/spark_silver_v3.json"
        report.parent.mkdir(parents=True, exist_ok=True)
        report.write_text(json.dumps(result, indent=2), encoding="utf-8")
        log(f"Success: {result}")
        return result
    finally:
        try:
            spark.stop()
        except Exception as exc:
            log(f"Spark stop skipped: {exc}")
        # Stable stage is deliberately preserved to resume failed batches.
