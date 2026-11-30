from pathlib import Path
from datetime import datetime
import ast
import textwrap

path = Path("legacy_source/build_silver.py")
source = path.read_text(encoding="utf-8-sig")

marker = "V3_GRIDMET_VARIABLE_CHECKPOINT"

if marker in source:
    raise SystemExit("Checkpoint patch already installed.")

loop_start = source.index(
    "        for var_index, var in enumerate(GRIDMET_VARIABLES, start=1):",
    source.index("def extract_weather(")
)

extract_start = source.index(
    "            ds, da = _open_gridmet(var, year)", loop_start
)

merge_start = source.index(
    "                if year_frame is None:", extract_start
)

finally_start = source.index(
    "            finally:", merge_start
)

year_end = source.index(
    "        if year_frame is not None:", finally_start
)

original_extraction = source[extract_start:merge_start]
original_merge = source[merge_start:finally_start]
original_finally = source[finally_start:year_end]

# Extraction remains unchanged, but runs only on a cache miss.
new_extraction = textwrap.indent(original_extraction, "    ")
new_finally = textwrap.indent(original_finally, "    ")

# Move the original merging code outside the NetCDF try/finally block.
new_merge = textwrap.dedent(original_merge)
new_merge = textwrap.indent(new_merge, "            ")

cache_setup = '''
    # V3_GRIDMET_VARIABLE_CHECKPOINT
    import hashlib
    import json
    import os
    import pyarrow.parquet as pq

    cache_root = Path(
        os.environ.get(
            "WILDFIRE_WEATHER_CHECKPOINT_DIR",
            str(BRONZE.parent / "weather_checkpoints_v3"),
        )
    )
    cache_root.mkdir(parents=True, exist_ok=True)

    station_fingerprint = hashlib.sha256(
        pd.util.hash_pandas_object(
            stations[["station_id", "latitude", "longitude"]],
            index=False
        ).to_numpy().tobytes()
    ).hexdigest()

'''

cache_before = '''
            cache_dir = cache_root / f"year={year}"
            cache_dir.mkdir(parents=True, exist_ok=True)

            cache_file = cache_dir / f"{var}.parquet"
            meta_file = cache_dir / f"{var}.json"

            source_file = BRONZE / "gridmet" / f"{var}_{year}.nc"
            source_stat = source_file.stat()

            date_start = max(start, pd.Timestamp(f"{year}-01-01"))
            date_end = min(end, pd.Timestamp(f"{year}-12-31"))

            expected_rows = len(stations) * (
                (date_end - date_start).days + 1
            )

            metadata = {
                "version": 1,
                "year": year,
                "variable": var,
                "station_fingerprint": station_fingerprint,
                "station_count": len(stations),
                "start_date": str(date_start.date()),
                "end_date": str(date_end.date()),
                "source_size": source_stat.st_size,
                "source_mtime_ns": source_stat.st_mtime_ns,
                "expected_rows": expected_rows,
            }

            frame = None

            if cache_file.is_file() and meta_file.is_file():
                try:
                    saved = json.loads(
                        meta_file.read_text(encoding="utf-8")
                    )

                    if any(
                        saved.get(k) != v
                        for k, v in metadata.items()
                    ):
                        raise ValueError("Checkpoint metadata mismatch")

                    pf = pq.ParquetFile(cache_file)

                    if pf.metadata.num_rows != expected_rows:
                        raise ValueError("Checkpoint row count mismatch")

                    if set(pf.schema_arrow.names) != {
                        "station_id", "date", var
                    }:
                        raise ValueError("Checkpoint schema mismatch")

                    frame = pd.read_parquet(cache_file)

                    if (
                        len(frame) != expected_rows
                        or frame.duplicated(
                            ["station_id", "date"]
                        ).any()
                        or frame[["station_id", "date"]].isna().any().any()
                    ):
                        raise ValueError("Checkpoint content invalid")

                    unit_audit[f"{var}_{year}"] = saved["unit_audit"]

                    _log(
                        f"[WEATHER CHECKPOINT HIT] {year} {var}; "
                        f"rows={len(frame):,}"
                    )

                except Exception as exc:
                    frame = None
                    _log(
                        f"[WEATHER CHECKPOINT MISS] {year} {var}: {exc}"
                    )

            if frame is None:
'''

cache_after = '''
                if len(frame) != expected_rows:
                    raise ValueError(
                        f"Incomplete GridMET extraction: {year} {var}; "
                        f"{len(frame)} != {expected_rows}"
                    )

                temporary = cache_dir / f"{var}.writing.parquet"
                temporary_meta = cache_dir / f"{var}.writing.json"

                temporary.unlink(missing_ok=True)
                temporary_meta.unlink(missing_ok=True)

                frame.to_parquet(temporary, index=False)

                if pq.ParquetFile(temporary).metadata.num_rows != expected_rows:
                    raise ValueError("Checkpoint write validation failed")

                temporary.replace(cache_file)

                completed_meta = {
                    **metadata,
                    "unit_audit": unit_audit[f"{var}_{year}"],
                }

                temporary_meta.write_text(
                    json.dumps(completed_meta, default=str, indent=2),
                    encoding="utf-8",
                )
                temporary_meta.replace(meta_file)

                _log(
                    f"[WEATHER CHECKPOINT SAVED] {year} {var}; "
                    f"rows={len(frame):,}"
                )

'''

# Insert setup before the yearly loop.
year_loop = source.rfind(
    "    for year in range(start.year, end.year + 1):",
    source.index("def extract_weather("),
    loop_start
)

if year_loop < 0:
    raise RuntimeError("Year loop not found")

replacement = (
    cache_before
    + new_extraction
    + new_finally
    + cache_after
    + new_merge
)

updated = (
    source[:extract_start]
    + replacement
    + source[year_end:]
)

updated = (
    updated[:year_loop]
    + cache_setup
    + updated[year_loop:]
)

# Validate syntax before replacing the original.
ast.parse(updated)

backup = path.with_name(
    f"build_silver.backup_{datetime.now():%Y%m%d_%H%M%S}.py"
)

backup.write_text(source, encoding="utf-8")
path.write_text(updated, encoding="utf-8")

print("PATCH SUCCESS")
print("Backup:", backup)
print("Checkpoint directory: data/weather_checkpoints_v3")
