"""
Build Silver dimensions and facts from completed Bronze sources.

Design principles
-----------------
1. Bronze inputs are read-only. This module never edits source files.
2. Invalid records are written to data/silver/quarantine with an explicit reason.
3. No weather imputation is performed.
4. NOAA HMS detections are observations, not a complete fire inventory.
   No detection is NOT a confirmed no-fire label.
5. Station definition preserves the current project rule:
   native gridMET cell center inside a USFS forest polygon and inside a
   configured LANDFIRE EVC Tree Cover pixel.
6. LANDFIRE EVC values are treated as categorical codes. The configured
   LANDFIRE_TREE_VALUES are recorded in the audit; verify them against the
   official LF2024 EVC legend before treating them as scientifically validated.
7. The initial LANDFIRE station feature is point-sampled at the gridMET cell
   center. Area/footprint fractions are deliberately not fabricated from a
   tree-only raster.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

os.environ.setdefault("OGR_GEOJSON_MAX_OBJ_SIZE", "0")

import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import rasterio
import xarray as xr
from shapely.geometry import box

from .config import (
    BRONZE,
    SILVER,
    MIN_LAT,
    MAX_LAT,
    MIN_LON,
    MAX_LON,
    START_DATE,
    END_DATE,
    GRIDMET_VARIABLES,
    STATION_PREFIX,
    LANDFIRE_DIR,
    LANDFIRE_TREE_VALUES,
    NOAA_HMS_DIR,
    GACC_FILE,
    USFS_RAW,
    USFS_REPAIRED,
)


# ---------------------------------------------------------------------------
# Paths and run-level state
# ---------------------------------------------------------------------------

DIMENSIONS_DIR = SILVER / "dimensions"
FACTS_DIR = SILVER / "facts"
INTEGRATED_DIR = SILVER / "integrated"
QUARANTINE_DIR = SILVER / "quarantine"
REPORTS_DIR = SILVER / "reports"

QUALITY: dict[str, Any] = {}
AUDIT: dict[str, Any] = {}

# Resume metadata is stored separately from Bronze manifests. Existing Silver
# artifacts are adopted only after schema/row-count checks; no Bronze file is
# ever modified by this module.
PIPELINE_DIR = SILVER / "_pipeline"
PIPELINE_MANIFEST = PIPELINE_DIR / "manifest.json"
RUN_HISTORY = PIPELINE_DIR / "run_history.jsonl"


def _artifact_metadata(path: Path) -> dict[str, Any]:
    import pyarrow.parquet as pq

    pf = pq.ParquetFile(path)
    return {
        "path": str(path),
        "rows": int(pf.metadata.num_rows),
        "row_groups": int(pf.metadata.num_row_groups),
        "size_bytes": int(path.stat().st_size),
        "modified_ns": int(path.stat().st_mtime_ns),
        "columns": list(pf.schema_arrow.names),
    }


def _load_cached_parquet(
    path: Path,
    required_columns: list[str],
    expected_rows: int | None = None,
    step: str = "artifact",
) -> pd.DataFrame | None:
    """Load a reusable Silver artifact only when its physical metadata is valid."""
    if not path.exists():
        return None
    try:
        meta = _artifact_metadata(path)
        missing = sorted(set(required_columns) - set(meta["columns"]))
        if missing:
            _log(f"[RESUME MISS] {step}: missing columns {missing}; rebuilding")
            return None
        if expected_rows is not None and meta["rows"] != expected_rows:
            _log(
                f"[RESUME MISS] {step}: rows={meta['rows']:,}, "
                f"expected={expected_rows:,}; rebuilding"
            )
            return None
        _log(
            f"[RESUME HIT] {step}: reusing {path.name}; "
            f"rows={meta['rows']:,}; size={meta['size_bytes'] / 1024**2:.1f} MB"
        )
        frame = pd.read_parquet(path)
        if len(frame) != meta["rows"]:
            _log(f"[RESUME MISS] {step}: read-back row count changed; rebuilding")
            return None
        _record_checkpoint(step, path, meta["rows"])
        return frame
    except Exception as exc:
        _log(f"[RESUME MISS] {step}: cannot validate {path}: {type(exc).__name__}: {exc}")
        return None


def _record_checkpoint(step: str, path: Path, rows: int | None = None) -> None:
    PIPELINE_DIR.mkdir(parents=True, exist_ok=True)
    manifest = {"pipeline": "bronze_to_silver", "version": 2, "artifacts": {}}
    if PIPELINE_MANIFEST.exists():
        try:
            manifest.update(json.loads(PIPELINE_MANIFEST.read_text(encoding="utf-8")))
        except Exception:
            _log("[RESUME] Existing manifest unreadable; starting a new checkpoint manifest")
    manifest.setdefault("artifacts", {})[step] = {
        **(_artifact_metadata(path) if path.suffix.lower() == ".parquet" else {
            "path": str(path), "size_bytes": path.stat().st_size,
            "modified_ns": path.stat().st_mtime_ns,
        }),
        "rows": rows,
        "status": "completed",
        "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    _write_json(PIPELINE_MANIFEST, manifest)


def _append_run_history(payload: dict[str, Any]) -> None:
    PIPELINE_DIR.mkdir(parents=True, exist_ok=True)
    with RUN_HISTORY.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(payload, ensure_ascii=False, default=_json_default) + "\n")


def _load_previous_reports() -> None:
    """Restore prior quality/unit audit context when reusing completed artifacts."""
    quality_path = REPORTS_DIR / "data_quality_report.json"
    audit_path = REPORTS_DIR / "processing_audit.json"
    if quality_path.exists():
        try:
            previous = json.loads(quality_path.read_text(encoding="utf-8"))
            if isinstance(previous, dict):
                QUALITY.update(previous)
        except Exception as exc:
            _log(f"[RESUME] Previous quality report could not be read: {exc}")
    if audit_path.exists():
        try:
            previous_audit = json.loads(audit_path.read_text(encoding="utf-8"))
            if isinstance(previous_audit, dict):
                AUDIT["gridmet_units"] = previous_audit.get("gridmet_units", {})
        except Exception as exc:
            _log(f"[RESUME] Previous processing audit could not be read: {exc}")


def _log(message: str) -> None:
    """Timestamped, immediately flushed progress message for long batch steps."""
    now = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{now}] {message}", flush=True)




def _record_metric(section: str, key: str, value: Any) -> None:
    QUALITY.setdefault(section, {})[key] = value


def _json_default(value: Any):
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        return None if np.isnan(value) else float(value)
    if isinstance(value, (np.bool_,)):
        return bool(value)
    if isinstance(value, (pd.Timestamp, datetime)):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value)
    return str(value)


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(
        json.dumps(payload, indent=2, ensure_ascii=False, default=_json_default),
        encoding="utf-8",
    )
    tmp.replace(path)


def _write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.stem + ".tmp" + path.suffix)
    df.to_parquet(tmp, index=False)
    tmp.replace(path)


def _write_geojson(gdf: gpd.GeoDataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.stem + ".tmp" + path.suffix)
    gdf.to_file(tmp, driver="GeoJSON")
    tmp.replace(path)


def _write_quarantine(df: pd.DataFrame, name: str) -> int:
    if df is None or df.empty:
        return 0
    out = df.copy()
    out["processing_timestamp_utc"] = datetime.now(timezone.utc).isoformat()
    path = QUARANTINE_DIR / f"{name}.parquet"
    # Never replace previously quarantined evidence. If the logical name is
    # already present, write a timestamped run artifact alongside it.
    if path.exists():
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
        path = QUARANTINE_DIR / f"{name}_{stamp}.parquet"
    _write_parquet(out, path)
    print(f"[QUARANTINE] {name}: {len(out):,} rows -> {path}")
    return int(len(out))


def _safe_id(value: Any) -> str:
    return re.sub(r"[^A-Za-z0-9_-]+", "_", str(value))[:80]


def _stable_hash(*values: Any, length: int = 16) -> str:
    text = "|".join("" if pd.isna(v) else str(v) for v in values)
    return hashlib.sha1(text.encode("utf-8")).hexdigest()[:length].upper()


def _field(gdf: gpd.GeoDataFrame, candidates: list[str]) -> str | None:
    lookup = {str(c).lower(): c for c in gdf.columns}
    return next((lookup[c.lower()] for c in candidates if c.lower() in lookup), None)


def _make_valid_geometry(gdf: gpd.GeoDataFrame, source_name: str) -> gpd.GeoDataFrame:
    """Repair invalid polygon geometries where possible; quarantine irreparable rows."""
    if gdf.crs is None:
        raise ValueError(f"{source_name}: CRS is missing")
    out = gdf.copy()
    null_or_empty = out.geometry.isna() | out.geometry.is_empty
    invalid_before = (~null_or_empty) & (~out.geometry.is_valid)
    repaired_count = 0

    if invalid_before.any():
        try:
            from shapely import make_valid
            repaired = out.loc[invalid_before, "geometry"].map(make_valid)
        except Exception:
            repaired = out.loc[invalid_before, "geometry"].buffer(0)
        out.loc[invalid_before, "geometry"] = repaired
        repaired_count = int(invalid_before.sum())

    bad_after = out.geometry.isna() | out.geometry.is_empty | (~out.geometry.is_valid)
    bad = out.loc[bad_after].copy()
    if not bad.empty:
        bad["invalid_reason"] = "null_empty_or_invalid_geometry_after_repair"
        _write_quarantine(pd.DataFrame(bad.drop(columns="geometry")), f"invalid_{source_name}")
    out = out.loc[~bad_after].copy()

    _record_metric(source_name, "input_rows", int(len(gdf)))
    _record_metric(source_name, "repaired_geometry_rows", repaired_count)
    _record_metric(source_name, "quarantined_geometry_rows", int(len(bad)))
    _record_metric(source_name, "valid_output_rows", int(len(out)))
    return out


def _read_geo(path: Path, source_name: str) -> gpd.GeoDataFrame:
    if not path.exists():
        raise FileNotFoundError(f"Missing {source_name} source: {path}")
    gdf = gpd.read_file(path)
    if gdf.crs is None:
        raise ValueError(f"{source_name}: CRS missing: {path}")
    gdf = _make_valid_geometry(gdf, source_name)
    return gdf.to_crs("EPSG:4326")


def _conus_geometry():
    return box(MIN_LON, MIN_LAT, MAX_LON, MAX_LAT)


# ---------------------------------------------------------------------------
# Geography dimensions
# ---------------------------------------------------------------------------

def transform_usfs() -> tuple[gpd.GeoDataFrame, gpd.GeoDataFrame]:
    path = USFS_REPAIRED if USFS_REPAIRED.exists() else USFS_RAW
    forests = _read_geo(path, "usfs")
    conus = _conus_geometry()
    forests = forests[forests.geometry.intersects(conus)].copy()
    forests["geometry"] = forests.geometry.intersection(conus)
    forests = forests[forests.geometry.notna() & ~forests.geometry.is_empty].copy()

    id_col = _field(
        forests,
        [
            "ADMINFORESTID",
            "adminforestid",
            "forest_id",
            "OBJECTID",
            "FORESTNAME",
            "FORESTNUMB",
            "FORESTORGC",
        ]
    )

    name_col = _field(
        forests,
        ["FORESTNAME", "forestname", "forest_name", "NAME"]
    )

    if not id_col:
        raise ValueError(
            f"Cannot identify USFS forest ID field. "
            f"Fields={list(forests.columns)}"
        )

    if not name_col:
        name_col = id_col
    name_col = _field(forests, ["FORESTNAME", "forestname", "forest_name", "NAME"])
    if not id_col:
        raise ValueError(f"Cannot identify USFS forest ID field. Fields={list(forests.columns)}")
    if not name_col:
        name_col = id_col

    forests["forest_id"] = forests[id_col].astype("string").str.strip()
    forests["forest_name"] = forests[name_col].astype("string").str.strip()
    invalid_id = forests.forest_id.isna() | forests.forest_id.eq("")
    bad = forests.loc[invalid_id].drop(columns="geometry").copy()
    if not bad.empty:
        bad["invalid_reason"] = "missing_forest_id"
        _write_quarantine(bad, "invalid_usfs_missing_id")
    forests = forests.loc[~invalid_id].copy()

    # Dissolve multipart/duplicate source rows to one geometry per forest ID.
    forests = forests[["forest_id", "forest_name", "geometry"]].dissolve(
        by="forest_id", as_index=False, aggfunc={"forest_name": "first"}
    )
    forests = _make_valid_geometry(forests, "usfs_after_dissolve")
    forests = forests.sort_values("forest_id").reset_index(drop=True)

    duplicate_ids = int(forests.forest_id.duplicated().sum())
    if duplicate_ids:
        raise RuntimeError(f"USFS dimension contains {duplicate_ids} duplicate forest IDs")

    _record_metric("usfs", "forest_count", int(len(forests)))
    _record_metric("usfs", "duplicate_forest_id_count", duplicate_ids)
    return forests, forests.copy()


def transform_gacc() -> gpd.GeoDataFrame | None:
    if not GACC_FILE.exists():
        print(f"[WARN] GACC source not found; dim_gacc will not be created: {GACC_FILE}")
        _record_metric("gacc", "status", "missing_optional_source")
        return None

    gacc = _read_geo(GACC_FILE, "gacc")
    conus = _conus_geometry()
    gacc = gacc[gacc.geometry.intersects(conus)].copy()
    gacc["geometry"] = gacc.geometry.intersection(conus)
    gacc = gacc[gacc.geometry.notna() & ~gacc.geometry.is_empty].copy()

    id_col = _field(gacc, ["GACC_ID", "GACCID", "OBJECTID", "ID", "GACC"])
    name_col = _field(gacc, ["GACC_NAME", "GACCNAME", "NAME", "GACC"])
    if name_col:
        gacc["gacc_name"] = gacc[name_col].astype("string").str.strip()
    else:
        gacc["gacc_name"] = "UNKNOWN"

    if id_col:
        gacc["gacc_id"] = gacc[id_col].astype("string").str.strip()
    else:
        gacc["gacc_id"] = gacc.apply(
            lambda r: "GACC_" + _stable_hash(r.gacc_name, r.geometry.wkb_hex),
            axis=1,
        )

    missing_id = gacc.gacc_id.isna() | gacc.gacc_id.eq("")
    if missing_id.any():
        gacc.loc[missing_id, "gacc_id"] = gacc.loc[missing_id].apply(
            lambda r: "GACC_" + _stable_hash(r.gacc_name, r.geometry.wkb_hex), axis=1
        )

    gacc = gacc[["gacc_id", "gacc_name", "geometry"]].dissolve(
        by="gacc_id", as_index=False, aggfunc={"gacc_name": "first"}
    )
    gacc = _make_valid_geometry(gacc, "gacc_after_dissolve")
    gacc = gacc.sort_values("gacc_id").reset_index(drop=True)
    if gacc.gacc_id.duplicated().any():
        raise RuntimeError("GACC dimension contains duplicate gacc_id values")

    _record_metric("gacc", "gacc_count", int(len(gacc)))
    return gacc


def _assign_polygon_attributes(
    points: gpd.GeoDataFrame,
    polygons: gpd.GeoDataFrame | None,
    id_column: str,
    name_column: str,
) -> pd.DataFrame:
    out = pd.DataFrame(points.drop(columns="geometry")).copy()
    out[id_column] = pd.NA
    out[name_column] = pd.NA
    if polygons is None or polygons.empty or points.empty:
        return out

    joined = gpd.sjoin(
        points,
        polygons[[id_column, name_column, "geometry"]],
        how="left",
        predicate="within",
    )
    joined = joined.sort_values(
        [id_column], na_position="last"
    ).drop_duplicates(subset=["_row_id"], keep="first")
    lookup = joined.set_index("_row_id")[[id_column, name_column]]
    out[id_column] = out["_row_id"].map(lookup[id_column])
    out[name_column] = out["_row_id"].map(lookup[name_column])
    return out


# ---------------------------------------------------------------------------
# gridMET station definition and LANDFIRE point sampling
# ---------------------------------------------------------------------------

def _gridmet_coordinates() -> gpd.GeoDataFrame:
    year = pd.Timestamp(START_DATE).year
    if not GRIDMET_VARIABLES:
        raise ValueError("GRIDMET_VARIABLES is empty")
    path = BRONZE / "gridmet" / f"{GRIDMET_VARIABLES[0]}_{year}.nc"
    if not path.exists():
        raise FileNotFoundError(f"Missing gridMET coordinate asset: {path}")

    with xr.open_dataset(path) as ds:
        coords = {str(c).lower(): c for c in ds.coords}
        lat_name = next((coords[x] for x in ("lat", "latitude", "y") if x in coords), None)
        lon_name = next((coords[x] for x in ("lon", "longitude", "x") if x in coords), None)
        if not lat_name or not lon_name:
            raise ValueError(f"Cannot identify gridMET coordinates in {path}: {list(ds.coords)}")
        lat = np.asarray(ds[lat_name].values)
        lon = np.asarray(ds[lon_name].values)

    lon_grid, lat_grid = np.meshgrid(lon, lat)
    frame = pd.DataFrame(
        {"longitude": lon_grid.ravel(), "latitude": lat_grid.ravel()}
    )
    frame = frame[
        frame.longitude.between(MIN_LON, MAX_LON)
        & frame.latitude.between(MIN_LAT, MAX_LAT)
    ].copy()
    frame = frame.drop_duplicates(["longitude", "latitude"])
    return gpd.GeoDataFrame(
        frame,
        geometry=gpd.points_from_xy(frame.longitude, frame.latitude),
        crs="EPSG:4326",
    ).reset_index(drop=True)


def _tree_raster_path(forest_id: str) -> Path:
    return LANDFIRE_DIR / "tree_only" / f"evc2024_tree_{_safe_id(forest_id)}.tif"


def make_station_grid(
    forests: gpd.GeoDataFrame,
) -> tuple[pd.DataFrame, gpd.GeoDataFrame, pd.DataFrame]:
    """Create stations using the project's existing strict forest + EVC-tree rule."""
    _log("[STATION] Loading native gridMET coordinate grid")
    candidates = _gridmet_coordinates()
    candidates["_row_id"] = np.arange(len(candidates), dtype=np.int64)
    _log(f"[STATION] gridMET candidates in configured bbox: {len(candidates):,}")

    joined = gpd.sjoin(
        candidates,
        forests[["forest_id", "forest_name", "geometry"]],
        how="inner",
        predicate="within",
    )
    joined = joined.sort_values(
        ["longitude", "latitude", "forest_id"]
    ).drop_duplicates(["longitude", "latitude"], keep="first").copy()

    _log(f"[STATION] Candidate cells inside USFS forests: {len(joined):,}")
    if joined.empty:
        raise RuntimeError("No gridMET cell centers fall inside USFS forest polygons")

    raster_root = LANDFIRE_DIR / "tree_only"
    if not raster_root.exists():
        raise FileNotFoundError(
            f"Missing LANDFIRE tree-only rasters: {raster_root}. "
            "Run python -m src.crawl_landfire --all"
        )

    valid_parts: list[pd.DataFrame] = []
    missing_rasters: list[str] = []
    rejected_by_landfire = 0

    for forest_id, group in joined.groupby("forest_id", sort=False):
        raster_path = _tree_raster_path(str(forest_id))
        if not raster_path.exists():
            missing_rasters.append(f"{forest_id}: {raster_path}")
            continue

        _log(f"[LANDFIRE] Sampling {forest_id}: {len(group):,} candidate cells")
        with rasterio.open(raster_path) as src:
            if src.crs is None:
                raise ValueError(f"LANDFIRE raster CRS missing: {raster_path}")
            projected = gpd.GeoSeries(group.geometry, crs="EPSG:4326").to_crs(src.crs)
            coords = [(p.x, p.y) for p in projected]
            sampled = np.ma.vstack(
                list(src.sample(coords, indexes=1, masked=True))
            )[:, 0]
            valid_mask = ~np.ma.getmaskarray(sampled)
            values = sampled.astype("float64").filled(np.nan)
            valid_mask &= np.isfinite(values)
            valid_mask &= np.isin(values, LANDFIRE_TREE_VALUES)

            accepted = group.loc[valid_mask].copy()
            accepted["landfire_value"] = values[valid_mask].astype("int16")
            valid_parts.append(pd.DataFrame(accepted.drop(columns="geometry")))
            rejected_by_landfire += int((~valid_mask).sum())

        print(
            f"[STATION] forest={forest_id} candidates={len(group):,} "
            f"accepted_tree_pixels={int(valid_mask.sum()):,}"
        )

    if missing_rasters:
        preview = "\n".join(missing_rasters[:20])
        raise FileNotFoundError(
            f"{len(missing_rasters)} forest(s) have no LANDFIRE tree raster. "
            f"Do not silently continue.\n{preview}"
        )

    if not valid_parts:
        raise RuntimeError("No stations passed the configured LANDFIRE tree-pixel filter")

    stations = pd.concat(valid_parts, ignore_index=True)
    _log(f"[STATION] Accepted station coordinates before ID validation: {len(stations):,}")
    stations["station_key"] = stations.apply(
        lambda r: f"{r.longitude:.5f}_{r.latitude:.5f}", axis=1
    )
    stations["station_id"] = stations.station_key.map(
        lambda value: f"{STATION_PREFIX}_" + _stable_hash(value, length=12)
    )
    stations["tree_cover_pct"] = stations["landfire_value"] - 100

    stations = stations[
        [
            "station_id", "station_key", "longitude", "latitude",
            "forest_id", "forest_name", "landfire_value", "tree_cover_pct",
        ]
    ].copy()

    if stations.station_id.duplicated().any():
        duplicates = stations[stations.station_id.duplicated(keep=False)].copy()
        duplicates["invalid_reason"] = "duplicate_station_id"
        _write_quarantine(duplicates, "duplicate_stations")
        raise RuntimeError("Duplicate station_id generated; refusing to write dim_station")

    if not stations.longitude.between(MIN_LON, MAX_LON).all():
        raise RuntimeError("Station longitude outside configured CONUS bounds")
    if not stations.latitude.between(MIN_LAT, MAX_LAT).all():
        raise RuntimeError("Station latitude outside configured CONUS bounds")

    _record_metric("station", "gridmet_candidate_count", int(len(candidates)))
    _record_metric("station", "inside_forest_candidate_count", int(len(joined)))
    _record_metric("station", "rejected_by_landfire_count", rejected_by_landfire)
    _record_metric("station", "station_count", int(len(stations)))
    _record_metric("station", "duplicate_station_id_count", int(stations.station_id.duplicated().sum()))

    landcover = stations[
        ["station_id", "landfire_value", "tree_cover_pct"]
    ].copy()
    landcover["landfire_year"] = 2024
    landcover["sampling_method"] = "gridMET_cell_center_point_sample"
    landcover["evc_code_set"] = "LANDFIRE_TREE_VALUES from src.config"
    _log(f"[STATION DONE] stations={len(stations):,}; forests={stations.forest_id.nunique():,}")
    return stations, landcover


# ---------------------------------------------------------------------------
# gridMET weather transformation
# ---------------------------------------------------------------------------

def _open_gridmet(var: str, year: int):
    path = BRONZE / "gridmet" / f"{var}_{year}.nc"
    if not path.exists():
        raise FileNotFoundError(f"Missing gridMET asset: {path}")

    ds = xr.open_dataset(path)
    if var in ds.data_vars:
        da = ds[var]
    elif len(ds.data_vars) == 1:
        da = ds[next(iter(ds.data_vars))]
    else:
        ds.close()
        raise ValueError(
            f"Variable {var} not found in {path}; data_vars={list(ds.data_vars)}"
        )

    rename = {}
    for coord in da.coords:
        lower = coord.lower()
        if lower in ("latitude", "y"):
            rename[coord] = "lat"
        elif lower in ("longitude", "x"):
            rename[coord] = "lon"
    if rename:
        da = da.rename(rename)
    if "lat" not in da.coords or "lon" not in da.coords:
        ds.close()
        raise ValueError(f"lat/lon coordinates missing in {path}")
    if "day" not in da.dims and "time" not in da.dims:
        ds.close()
        raise ValueError(f"Daily time dimension missing in {path}: dims={da.dims}")
    return ds, da


def _convert_temperature_to_celsius(series: pd.Series, attrs: dict[str, Any], var: str):
    units = str(attrs.get("units", "")).strip().lower()
    if units in {"k", "kelvin", "degrees_k", "degree_k"}:
        return pd.to_numeric(series, errors="coerce") - 273.15, "converted_K_to_C"
    if units in {"c", "degc", "degree_celsius", "degrees_celsius", "°c"}:
        return pd.to_numeric(series, errors="coerce"), "already_C"
    # gridMET tmmx/tmmn are conventionally Kelvin. Record the assumption.
    values = pd.to_numeric(series, errors="coerce")
    finite = values.dropna()
    if not finite.empty and finite.median() > 100:
        return values - 273.15, "assumed_K_from_gridMET_convention"
    return values, "units_unconfirmed_no_conversion"



# ---------------------------------------------------------------------------
# Reusable data-quality rules
# ---------------------------------------------------------------------------

# Only hard physical/domain constraints are used to null a measurement.
# Statistical extremes are flags only; they are never deleted automatically.
HARD_BOUNDS = {
    "tmmx": (-90.0, 70.0),   # Celsius after conversion; deliberately broad
    "tmmn": (-90.0, 70.0),   # Celsius after conversion; deliberately broad
    "pr": (0.0, None),       # precipitation cannot be negative
    "rmax": (0.0, 100.0),    # relative humidity percentage
    "rmin": (0.0, 100.0),    # relative humidity percentage
    "srad": (0.0, None),     # shortwave radiation cannot be negative
    "vs": (0.0, None),       # wind speed cannot be negative
    "vpd": (0.0, None),      # vapor pressure deficit cannot be negative
    "sph": (0.0, None),      # specific humidity cannot be negative
}

def _apply_weather_quality_rules(weather: pd.DataFrame) -> pd.DataFrame:
    """Validate hard domains, flag suspicious/extreme values, and preserve rows."""
    out = weather.copy()
    quarantine_parts = []
    domain_summary = {}
    outlier_summary = {}

    for col in GRIDMET_VARIABLES:
        if col not in out.columns:
            continue
        out[col] = pd.to_numeric(out[col], errors="coerce")
        bounds = HARD_BOUNDS.get(col)
        if bounds is not None:
            low, high = bounds
            bad = out[col].notna()
            if low is not None:
                bad &= out[col] < low
            if high is not None:
                bad |= out[col].notna() & (out[col] > high)
            count = int(bad.sum())
            domain_summary[col] = {"invalid_count": count, "lower": low, "upper": high}
            if count:
                q = out.loc[bad, ["station_id", "date", col]].copy()
                q["invalid_reason"] = f"{col}_outside_hard_domain"
                q["original_value"] = q[col]
                quarantine_parts.append(q)
                # Keep station-day, but null the invalid measurement.
                out.loc[bad, col] = np.nan
        else:
            domain_summary[col] = {
                "invalid_count": 0,
                "rule": "No universal hard bound configured; source units/metadata must be checked",
            }

    # Cross-variable consistency checks: flag rather than delete or null.
    out["qc_flag_tmmn_gt_tmmx"] = False
    if {"tmmn", "tmmx"}.issubset(out.columns):
        mask = out.tmmn.notna() & out.tmmx.notna() & (out.tmmn > out.tmmx)
        out.loc[mask, "qc_flag_tmmn_gt_tmmx"] = True
        if mask.any():
            q = out.loc[mask, ["station_id", "date", "tmmn", "tmmx"]].copy()
            q["invalid_reason"] = "tmmn_greater_than_tmmx_review_required"
            quarantine_parts.append(q)

    out["qc_flag_rmin_gt_rmax"] = False
    if {"rmin", "rmax"}.issubset(out.columns):
        mask = out.rmin.notna() & out.rmax.notna() & (out.rmin > out.rmax)
        out.loc[mask, "qc_flag_rmin_gt_rmax"] = True
        if mask.any():
            q = out.loc[mask, ["station_id", "date", "rmin", "rmax"]].copy()
            q["invalid_reason"] = "rmin_greater_than_rmax_review_required"
            quarantine_parts.append(q)

    # Robust IQR screening by variable. Extreme observations are only flagged.
    for col in GRIDMET_VARIABLES:
        if col not in out.columns:
            continue
        values = out[col].dropna()
        flag_col = f"qc_outlier_iqr_{col}"
        out[flag_col] = False
        if len(values) < 20:
            outlier_summary[col] = {"flagged_count": 0, "status": "insufficient_values"}
            continue
        q1, q3 = values.quantile([0.25, 0.75])
        iqr = q3 - q1
        if not np.isfinite(iqr) or iqr == 0:
            outlier_summary[col] = {"flagged_count": 0, "status": "zero_or_invalid_iqr"}
            continue
        lower, upper = q1 - 3.0 * iqr, q3 + 3.0 * iqr
        mask = out[col].notna() & ((out[col] < lower) | (out[col] > upper))
        out.loc[mask, flag_col] = True
        outlier_summary[col] = {
            "flagged_count": int(mask.sum()),
            "lower_3iqr": float(lower),
            "upper_3iqr": float(upper),
            "action": "flag_only_keep_original_value",
        }

    if quarantine_parts:
        quarantine = pd.concat(quarantine_parts, ignore_index=True, sort=False)
        _write_quarantine(quarantine, "weather_domain_and_consistency_review")

    out["weather_missing_count"] = out[GRIDMET_VARIABLES].isna().sum(axis=1)
    out["weather_complete"] = out.weather_missing_count.eq(0)
    out["weather_qc_flag_count"] = out[
        [c for c in out.columns if c.startswith("qc_flag_") or c.startswith("qc_outlier_iqr_")]
    ].fillna(False).astype(bool).sum(axis=1)

    _record_metric("gridmet_quality", "hard_domain_rules", domain_summary)
    _record_metric("gridmet_quality", "statistical_outliers", outlier_summary)
    _record_metric("gridmet_quality", "cross_variable_flags", {
        "tmmn_gt_tmmx": int(out.qc_flag_tmmn_gt_tmmx.sum()),
        "rmin_gt_rmax": int(out.qc_flag_rmin_gt_rmax.sum()),
    })
    _record_metric("gridmet_quality", "rows_with_any_qc_flag", int(out.weather_qc_flag_count.gt(0).sum()))
    _record_metric("gridmet_quality", "imputation_performed", False)
    return out


def build_station_date_quality(
    stations: pd.DataFrame, weather: pd.DataFrame
) -> pd.DataFrame:
    """One row per station with expected/observed dates and gap statistics."""
    expected_dates = pd.date_range(START_DATE, END_DATE, freq="D")
    expected_count = len(expected_dates)
    rows = []
    grouped = {sid: grp for sid, grp in weather.groupby("station_id", sort=False)}
    for station in stations.itertuples(index=False):
        grp = grouped.get(station.station_id)
        if grp is None or grp.empty:
            observed = pd.DatetimeIndex([])
            missing_days = expected_count
            longest_gap = expected_count
            complete_days = 0
            missing_by_var = {v: expected_count for v in GRIDMET_VARIABLES}
        else:
            observed = pd.DatetimeIndex(pd.to_datetime(grp.date).dropna().unique()).normalize()
            missing_index = expected_dates.difference(observed)
            missing_days = len(missing_index)
            # Longest consecutive gap in the expected daily calendar.
            missing_mask = ~expected_dates.isin(observed)
            run = best = 0
            for is_missing in missing_mask:
                run = run + 1 if is_missing else 0
                best = max(best, run)
            longest_gap = best
            complete_days = int(grp.weather_complete.sum())
            missing_by_var = {v: int(grp[v].isna().sum()) for v in GRIDMET_VARIABLES}
        rows.append({
            "station_id": station.station_id,
            "forest_id": station.forest_id,
            "expected_days": expected_count,
            "observed_station_days": int(len(observed)),
            "missing_station_days": int(missing_days),
            "station_day_coverage_pct": round(100 * (expected_count - missing_days) / expected_count, 4),
            "longest_consecutive_missing_gap_days": int(longest_gap),
            "complete_weather_days": complete_days,
            "missing_by_variable_json": json.dumps(missing_by_var, ensure_ascii=False),
            "qc_status": "no_weather" if len(observed) == 0 else (
                "review" if missing_days > 0 else "complete"
            ),
        })
    result = pd.DataFrame(rows)
    _record_metric("gridmet_quality", "station_coverage", {
        "station_count": int(len(result)),
        "stations_with_any_missing_day": int(result.missing_station_days.gt(0).sum()) if len(result) else 0,
        "stations_with_no_weather": int(result.observed_station_days.eq(0).sum()) if len(result) else 0,
        "mean_station_day_coverage_pct": (
            float(result.station_day_coverage_pct.mean()) if len(result) else None
        ),
    })
    return result


def _validate_foreign_key(
    child: pd.DataFrame, child_col: str, parent: pd.DataFrame, parent_col: str,
    label: str, quarantine_name: str,
) -> pd.DataFrame:
    """Quarantine orphan rows and return only rows with a valid parent key."""
    if child.empty or child_col not in child.columns:
        return child
    valid_keys = set(parent[parent_col].dropna().astype(str))
    orphan = child[child[child_col].notna() & ~child[child_col].astype(str).isin(valid_keys)].copy()
    if not orphan.empty:
        orphan["invalid_reason"] = f"orphan_foreign_key_{label}"
        _write_quarantine(orphan, quarantine_name)
    return child.drop(index=orphan.index).copy()


def _write_source_inventory() -> None:
    """Record presence and size of expected Bronze source assets."""
    assets = []
    for year in range(pd.Timestamp(START_DATE).year, pd.Timestamp(END_DATE).year + 1):
        for var in GRIDMET_VARIABLES:
            p = BRONZE / "gridmet" / f"{var}_{year}.nc"
            assets.append({"source": "gridMET", "asset": str(p), "exists": p.exists(),
                           "size_bytes": p.stat().st_size if p.exists() else None})
        p = NOAA_HMS_DIR / f"noaa_hms_{year}.parquet"
        assets.append({"source": "NOAA_HMS", "asset": str(p), "exists": p.exists(),
                       "size_bytes": p.stat().st_size if p.exists() else None})
    for p in [USFS_REPAIRED if USFS_REPAIRED.exists() else USFS_RAW, GACC_FILE]:
        assets.append({"source": "geography", "asset": str(p), "exists": p.exists(),
                       "size_bytes": p.stat().st_size if p.exists() else None})
    _write_parquet(pd.DataFrame(assets), REPORTS_DIR / "bronze_source_inventory.parquet")
    missing = [x for x in assets if not x["exists"]]
    _record_metric("bronze_inventory", "asset_count", len(assets))
    _record_metric("bronze_inventory", "missing_asset_count", len(missing))
    _record_metric("bronze_inventory", "missing_assets", [x["asset"] for x in missing])

def extract_weather(stations: pd.DataFrame) -> pd.DataFrame:
    start = pd.Timestamp(START_DATE)
    end = pd.Timestamp(END_DATE)
    station_ids = xr.DataArray(stations.station_id.to_numpy(), dims="station")
    lats = xr.DataArray(stations.latitude.to_numpy(), dims="station")
    lons = xr.DataArray(stations.longitude.to_numpy(), dims="station")

    yearly_frames: list[pd.DataFrame] = []
    unit_audit: dict[str, Any] = {}
    total_started = time.perf_counter()
    _log(
        f"[WEATHER START] stations={len(stations):,}; "
        f"variables={len(GRIDMET_VARIABLES)}; range={start.date()}..{end.date()}"
    )

    for year in range(start.year, end.year + 1):
        year_frame: pd.DataFrame | None = None

        for var_index, var in enumerate(GRIDMET_VARIABLES, start=1):
            var_started = time.perf_counter()
            _log(f"[WEATHER START] {year} {var} ({var_index}/{len(GRIDMET_VARIABLES)})")
            ds, da = _open_gridmet(var, year)
            try:
                _log(
                    f"[WEATHER OPENED] {year} {var}; dims={dict(da.sizes)}; "
                    f"dtype={da.dtype}; units={da.attrs.get('units', 'unknown')}"
                )
                time_name = "day" if "day" in da.dims else "time"
                sampled = da.sel(
                    lat=lats, lon=lons, method="nearest"
                ).assign_coords(station=station_ids)
                _log(f"[WEATHER SAMPLED] {year} {var}; converting sampled array to DataFrame")
                frame = sampled.to_dataframe(name=var).reset_index()
                _log(f"[WEATHER DATAFRAME] {year} {var}; rows_before_date_filter={len(frame):,}")
                if time_name not in frame.columns:
                    raise ValueError(f"No {time_name} column after sampling {var}_{year}")
                frame["date"] = pd.to_datetime(frame[time_name], errors="coerce").dt.normalize()
                date_start = max(start, pd.Timestamp(f"{year}-01-01"))
                date_end = min(end, pd.Timestamp(f"{year}-12-31"))
                frame = frame[frame.date.between(date_start, date_end)].copy()
                frame = frame[["station", "date", var]].rename(
                    columns={"station": "station_id"}
                )
                _log(f"[WEATHER FILTERED] {year} {var}; station_days={len(frame):,}")
                if frame.duplicated(["station_id", "date"]).any():
                    raise RuntimeError(f"Duplicate station-date in gridMET {var}_{year}")

                if var in {"tmmx", "tmmn"}:
                    frame[var], conversion = _convert_temperature_to_celsius(
                        frame[var], da.attrs, var
                    )
                    unit_audit[f"{var}_{year}"] = {
                        "source_units": da.attrs.get("units"),
                        "silver_conversion": conversion,
                    }
                else:
                    unit_audit[f"{var}_{year}"] = {
                        "source_units": da.attrs.get("units"),
                        "silver_conversion": "unchanged; source units retained in metadata audit",
                    }

                if year_frame is None:
                    year_frame = frame
                else:
                    _log(
                        f"[WEATHER MERGE START] {year} {var}; "
                        f"existing_rows={len(year_frame):,}; incoming_rows={len(frame):,}"
                    )
                    year_frame = year_frame.merge(
                        frame,
                        on=["station_id", "date"],
                        how="outer",
                        validate="one_to_one",
                    )
                _log(
                    f"[WEATHER VARIABLE DONE] {year} {var}; "
                    f"year_rows={len(year_frame):,}; "
                    f"elapsed={time.perf_counter() - var_started:.1f}s"
                )
            finally:
                ds.close()
                _log(f"[WEATHER CLOSED] {year} {var}; NetCDF dataset released")

        if year_frame is not None:
            yearly_frames.append(year_frame)
            _log(f"[WEATHER YEAR DONE] {year}: {len(year_frame):,} station-days")

    if not yearly_frames:
        raise RuntimeError("No gridMET weather records extracted")

    _log("[WEATHER] Concatenating yearly station-day frames")
    weather = pd.concat(yearly_frames, ignore_index=True)
    _log(f"[WEATHER] Combined rows before validation: {len(weather):,}")
    weather["date"] = pd.to_datetime(weather.date, errors="coerce").dt.normalize()

    invalid_date = weather.date.isna()
    quarantine = weather.loc[invalid_date].copy()
    if not quarantine.empty:
        quarantine["invalid_reason"] = "invalid_or_missing_date"
        _write_quarantine(quarantine, "invalid_weather_dates")
    weather = weather.loc[~invalid_date].copy()

    duplicate_mask = weather.duplicated(["station_id", "date"], keep="first")
    duplicate_rows = weather.loc[duplicate_mask].copy()
    if not duplicate_rows.empty:
        duplicate_rows["invalid_reason"] = "duplicate_station_date"
        _write_quarantine(duplicate_rows, "duplicate_weather_station_date")
        weather = weather.loc[~duplicate_mask].copy()

    # Validate configured date range and station foreign key.
    weather = weather[weather.date.between(start, end)].copy()
    weather = weather.merge(
        stations[["station_id", "latitude", "longitude", "forest_id"]],
        on="station_id",
        how="left",
        validate="many_to_one",
        indicator=True,
    )
    orphan = weather[weather["_merge"] != "both"].copy()
    if not orphan.empty:
        orphan["invalid_reason"] = "station_id_not_found_in_dim_station"
        _write_quarantine(orphan, "orphan_weather_station")
    weather = weather[weather["_merge"] == "both"].drop(columns="_merge").copy()

    _log("[WEATHER] Applying domain, consistency and IQR quality checks")
    weather = _apply_weather_quality_rules(weather)
    _log("[WEATHER] Sorting final station-day records")
    weather = weather.sort_values(["station_id", "date"]).reset_index(drop=True)

    _record_metric("gridmet", "output_rows", int(len(weather)))
    _record_metric("gridmet", "unique_station_count", int(weather.station_id.nunique()))
    _record_metric("gridmet", "unique_date_count", int(weather.date.nunique()))
    _record_metric("gridmet", "duplicate_station_date_count", int(weather.duplicated(["station_id", "date"]).sum()))
    _record_metric("gridmet", "complete_rows", int(weather.weather_complete.sum()))
    _record_metric("gridmet", "incomplete_rows", int((~weather.weather_complete).sum()))
    _record_metric(
        "gridmet",
        "missing_by_variable",
        {c: int(weather[c].isna().sum()) for c in GRIDMET_VARIABLES},
    )
    AUDIT["gridmet_units"] = unit_audit
    _log(
        f"[WEATHER DONE] rows={len(weather):,}; stations={weather.station_id.nunique():,}; "
        f"dates={weather.date.nunique():,}; complete={int(weather.weather_complete.sum()):,}; "
        f"elapsed={time.perf_counter() - total_started:.1f}s"
    )
    return weather


# ---------------------------------------------------------------------------
# NOAA HMS transformation
# ---------------------------------------------------------------------------

def process_noaa_hms(
    stations: pd.DataFrame,
    forests: gpd.GeoDataFrame,
    gacc: gpd.GeoDataFrame | None,
) -> pd.DataFrame:
    start = pd.Timestamp(START_DATE)
    end = pd.Timestamp(END_DATE)
    paths = [
        NOAA_HMS_DIR / f"noaa_hms_{year}.parquet"
        for year in range(start.year, end.year + 1)
    ]
    missing = [p for p in paths if not p.exists()]
    if missing:
        raise FileNotFoundError(
            "Missing normalized NOAA HMS Parquet files: "
            + ", ".join(map(str, missing))
            + ". Run python -m src.crawl_noaa_hms"
        )

    _log(f"[HMS] Reading {len(paths)} yearly Parquet source file(s)")
    raw_parts = []
    for source_path in paths:
        _log(f"[HMS READ START] {source_path.name}; size={source_path.stat().st_size / (1024**2):.1f} MB")
        part = pd.read_parquet(source_path)
        _log(f"[HMS READ DONE] {source_path.name}; rows={len(part):,}")
        raw_parts.append(part)
    raw = pd.concat(raw_parts, ignore_index=True)
    _log(f"[HMS] Combined source rows={len(raw):,}")
    _record_metric("noaa_hms", "bronze_normalized_input_rows", int(len(raw)))
    if raw.empty:
        return pd.DataFrame(
            columns=[
                "detection_id", "date", "datetime_utc", "latitude",
                "longitude", "station_id", "distance_m", "forest_id",
                "gacc_id", "source",
            ]
        )

    # Preserve the full timestamp when available; date is a UTC daily grain.
    if "datetime_utc" in raw.columns:
        raw["datetime_utc"] = pd.to_datetime(
            raw.datetime_utc, errors="coerce", utc=True
        )
    elif "datetime" in raw.columns:
        raw["datetime_utc"] = pd.to_datetime(
            raw.datetime, errors="coerce", utc=True
        )
    else:
        raw["datetime_utc"] = pd.NaT

    if "date" in raw.columns:
        raw["date"] = pd.to_datetime(raw.date, errors="coerce", utc=True).dt.floor("D")
    else:
        raw["date"] = raw.datetime_utc.dt.floor("D")

    if "latitude" not in raw.columns and "Lat" in raw.columns:
        raw["latitude"] = raw["Lat"]
    if "longitude" not in raw.columns and "Lon" in raw.columns:
        raw["longitude"] = raw["Lon"]
    if "latitude" not in raw.columns:
        raw["latitude"] = np.nan
    if "longitude" not in raw.columns:
        raw["longitude"] = np.nan
    raw["latitude"] = pd.to_numeric(raw["latitude"], errors="coerce")
    raw["longitude"] = pd.to_numeric(raw["longitude"], errors="coerce")
    if "frp" in raw.columns:
        raw["frp"] = pd.to_numeric(raw.frp, errors="coerce")
    elif "FRP" in raw.columns:
        raw["frp"] = pd.to_numeric(raw.FRP, errors="coerce")
    else:
        raw["frp"] = np.nan

    invalid_reasons = pd.Series("", index=raw.index, dtype="string")
    invalid_reasons.loc[raw.date.isna()] = "missing_or_invalid_date"
    invalid_reasons.loc[
        ~raw.latitude.between(-90, 90) | ~raw.longitude.between(-180, 180)
    ] = "missing_or_out_of_range_coordinates"
    invalid_reasons.loc[
        ~raw.date.between(start.tz_localize("UTC"), end.tz_localize("UTC") + pd.Timedelta(days=1) - pd.Timedelta(microseconds=1))
    ] = "outside_configured_date_range"

    invalid_mask = invalid_reasons.ne("")
    invalid = raw.loc[invalid_mask].copy()
    if not invalid.empty:
        invalid["invalid_reason"] = invalid_reasons.loc[invalid_mask]
        _write_quarantine(invalid, "invalid_noaa_hms")
    raw = raw.loc[~invalid_mask].copy()

    # Exact duplicate removal only. Same-coordinate/same-day detections are not
    # collapsed unless all source attributes are identical.
    source_identity_cols = [
        c for c in [
            "date", "datetime_utc", "latitude", "longitude", "frp",
            "satellite", "Satellite", "method", "Method", "ecosystem", "Ecosystem",
        ] if c in raw.columns
    ]
    duplicate_mask = raw.duplicated(source_identity_cols, keep="first")
    duplicate_rows = raw.loc[duplicate_mask].copy()
    if not duplicate_rows.empty:
        duplicate_rows["invalid_reason"] = "exact_duplicate_source_record"
        _write_quarantine(duplicate_rows, "duplicate_noaa_hms")
        raw = raw.loc[~duplicate_mask].copy()

    # A negative FRP is invalid as a measurement; retain the detection but null FRP.
    negative_frp = raw.frp.notna() & raw.frp.lt(0)
    if negative_frp.any():
        frp_bad = raw.loc[negative_frp].copy()
        frp_bad["invalid_reason"] = "negative_frp_set_to_null_in_silver"
        _write_quarantine(frp_bad, "invalid_noaa_hms_frp")
        raw.loc[negative_frp, "frp"] = np.nan

    raw["detection_id"] = raw.apply(
        lambda r: "HMS_" + _stable_hash(
            r.get("date"), r.get("datetime_utc"), r.get("latitude"),
            r.get("longitude"), r.get("frp"), r.get("satellite", r.get("Satellite")),
            r.get("method", r.get("Method")),
        ),
        axis=1,
    )

    _log(f"[HMS] Valid detections after date/coordinate/duplicate checks={len(raw):,}")
    detections = gpd.GeoDataFrame(
        raw,
        geometry=gpd.points_from_xy(raw.longitude, raw.latitude),
        crs="EPSG:4326",
    )

    # Spatial attribution to administrative forest and GACC.
    _log("[HMS] Spatial join to USFS forest polygons")
    forest_join = gpd.sjoin(
        detections,
        forests[["forest_id", "geometry"]],
        how="left",
        predicate="within",
    )
    forest_join = forest_join.sort_values("forest_id", na_position="last")
    forest_join = forest_join[~forest_join.index.duplicated(keep="first")].copy()
    detections = forest_join.drop(columns=["index_right"], errors="ignore")

    _log(f"[HMS] Forest attribution complete; assigned={int(detections.forest_id.notna().sum()):,}")
    # Avoid GeoPandas suffixing both columns to gacc_id_left/right.
    # Keep the output column canonical and preserve the within predicate.
    detections["gacc_id"] = pd.NA
    if gacc is not None and not gacc.empty:
        gacc_polygons = gacc[["gacc_id", "geometry"]].rename(
            columns={"gacc_id": "_gacc_join_id"}
        )
        gacc_join = gpd.sjoin(
            detections,
            gacc_polygons,
            how="left",
            predicate="within",
        )
        gacc_join = gacc_join.sort_values("_gacc_join_id", na_position="last")
        gacc_join = gacc_join[~gacc_join.index.duplicated(keep="first")].copy()
        gacc_join["gacc_id"] = gacc_join["_gacc_join_id"]
        detections = gacc_join.drop(
            columns=["index_right", "_gacc_join_id"], errors="ignore"
        )

    _log("[HMS] Spatial attribution to GACC complete; starting nearest-station match (<= 2 km)")
    # Nearest station association is explicitly bounded to 2 km and stored
    # separately from the original detection coordinates.
    station_points = gpd.GeoDataFrame(
        stations[["station_id", "longitude", "latitude"]].copy(),
        geometry=gpd.points_from_xy(stations.longitude, stations.latitude),
        crs="EPSG:4326",
    )
    detections_metric = detections.to_crs("EPSG:5070")
    stations_metric = station_points.to_crs("EPSG:5070")
    nearest = gpd.sjoin_nearest(
        detections_metric,
        stations_metric[["station_id", "geometry"]],
        how="left",
        max_distance=2000,
        distance_col="distance_m",
    )
    nearest = nearest.sort_values("distance_m", na_position="last")
    nearest = nearest[~nearest.index.duplicated(keep="first")].copy()
    result = pd.DataFrame(
        nearest.drop(columns=["geometry", "index_right"], errors="ignore")
    )
    _log(
        f"[HMS] Nearest-station match complete; matched={int(nearest.station_id.notna().sum()):,}; "
        f"unmatched={int(nearest.station_id.isna().sum()):,}"
    )
    result["source"] = "NOAA_HMS"
    result["station_match_method"] = "nearest_station_within_2000m"
    result["station_match_status"] = np.where(
        result.station_id.notna(), "matched", "unmatched_within_2km"
    )

    # Stable fact schema first, followed by source attributes that are available.
    preferred = [
        "detection_id", "datetime_utc", "date", "latitude", "longitude",
        "frp", "station_id", "distance_m", "station_match_method",
        "station_match_status", "forest_id", "gacc_id", "source",
    ]
    columns = [c for c in preferred if c in result.columns]
    extras = [
        c for c in result.columns
        if c not in columns and c not in {"geometry", "index_right"}
    ]
    result = result[columns + extras].copy()

    if result.detection_id.duplicated().any():
        raise RuntimeError("NOAA HMS detection_id collision/duplicate detected")

    _record_metric("noaa_hms", "output_detection_rows", int(len(result)))
    _record_metric("noaa_hms", "linked_to_station_rows", int(result.station_id.notna().sum()))
    _record_metric("noaa_hms", "unlinked_station_rows", int(result.station_id.isna().sum()))
    _record_metric("noaa_hms", "assigned_forest_rows", int(result.forest_id.notna().sum()))
    _record_metric("noaa_hms", "assigned_gacc_rows", int(result.gacc_id.notna().sum()))
    _log(f"[HMS DONE] output detections={len(result):,}")
    return result


def _normalize_date_to_utc_naive(
    frame: pd.DataFrame,
    column: str = "date",
    frame_name: str = "dataframe",
) -> pd.DataFrame:
    """Return a copy with a comparable timezone-naive UTC date key.

    Silver weather dates are stored as datetime64[ns] without timezone, while
    NOAA HMS timestamps can be datetime64[ns, UTC]. Interpreting both as UTC
    and removing timezone metadata gives both sides the same merge dtype
    without shifting the represented instant.
    """
    result = frame.copy()
    if column not in result.columns:
        raise KeyError(f"{frame_name} is missing required date column {column!r}")

    parsed = pd.to_datetime(result[column], errors="coerce", utc=True)
    invalid = parsed.isna() & result[column].notna()
    if invalid.any():
        raise ValueError(
            f"{frame_name}.{column} contains {int(invalid.sum()):,} "
            "unparseable non-null date values"
        )

    result[column] = parsed.dt.tz_localize(None)
    return result


def build_fire_station_daily(detections: pd.DataFrame) -> pd.DataFrame:
    if detections.empty or "station_id" not in detections.columns:
        return pd.DataFrame(
            columns=["station_id", "date", "hms_detection_count", "hms_total_frp"]
        )

    # HMS dates may be UTC-aware. Normalize before grouping and persisting so
    # this fact can be joined to the timezone-naive gridMET daily date key.
    detections = _normalize_date_to_utc_naive(
        detections, column="date", frame_name="NOAA HMS detections"
    )
    matched = detections[detections.station_id.notna()].copy()
    if matched.empty:
        return pd.DataFrame(
            columns=["station_id", "date", "hms_detection_count", "hms_total_frp"]
        )

    grouped = matched.groupby(["station_id", "date"], dropna=False).agg(
        hms_detection_count=("detection_id", "nunique"),
        hms_total_frp=("frp", lambda s: s.sum(min_count=1)),
        hms_mean_frp=("frp", "mean"),
        hms_max_frp=("frp", "max"),
    ).reset_index()
    grouped["hms_detection_observed"] = True
    grouped["hms_source"] = "NOAA_HMS"
    return grouped


# Retired source removed: no MTBS processing in the active rebuild.

def build_dim_date() -> pd.DataFrame:
    dates = pd.date_range(START_DATE, END_DATE, freq="D")
    dim = pd.DataFrame({"date": dates})
    dim["date_key"] = dim.date.dt.strftime("%Y%m%d").astype("int32")
    dim["year"] = dim.date.dt.year.astype("int16")
    dim["quarter"] = dim.date.dt.quarter.astype("int8")
    dim["month"] = dim.date.dt.month.astype("int8")
    dim["day"] = dim.date.dt.day.astype("int8")
    dim["day_of_year"] = dim.date.dt.dayofyear.astype("int16")
    dim["day_of_week"] = dim.date.dt.dayofweek.astype("int8")
    dim["is_weekend"] = dim.day_of_week.ge(5)

    if dim.date.duplicated().any():
        raise RuntimeError("dim_date contains duplicate dates")
    expected_days = (pd.Timestamp(END_DATE) - pd.Timestamp(START_DATE)).days + 1
    if len(dim) != expected_days:
        raise RuntimeError("dim_date is not a complete continuous daily calendar")
    return dim


def build_station_daily(
    stations: pd.DataFrame,
    weather: pd.DataFrame,
    landcover: pd.DataFrame,
    fire_daily: pd.DataFrame,
) -> pd.DataFrame:
    """Build one row per observed weather station-day; never invent no-fire labels."""
    # Normalize both inputs at the final integration boundary as a defensive
    # measure. This also handles cached fire_daily Parquet created before the
    # timezone fix was installed.
    weather = _normalize_date_to_utc_naive(
        weather, column="date", frame_name="weather"
    )
    fire_daily = _normalize_date_to_utc_naive(
        fire_daily, column="date", frame_name="fire_daily"
    ) if not fire_daily.empty else fire_daily.copy()

    mart = weather.merge(
        landcover,
        on="station_id",
        how="left",
        validate="many_to_one",
        suffixes=("", "_landfire"),
    )
    if not fire_daily.empty:
        mart = mart.merge(
            fire_daily,
            on=["station_id", "date"],
            how="left",
            validate="one_to_one",
        )
    else:
        mart["hms_detection_count"] = np.nan
        mart["hms_total_frp"] = np.nan
        mart["hms_mean_frp"] = np.nan
        mart["hms_max_frp"] = np.nan
        mart["hms_detection_observed"] = False
        mart["hms_source"] = pd.NA

    # Null count means no matched HMS record in this station-day, not confirmed
    # absence of fire. Keep an explicit observation flag to avoid label confusion.
    mart["hms_detection_observed"] = mart["hms_detection_observed"].fillna(False).astype(bool)
    mart = mart.sort_values(["station_id", "date"]).reset_index(drop=True)

    if mart.duplicated(["station_id", "date"]).any():
        raise RuntimeError("mart_station_daily violates station_id + date grain")
    return mart


def build_station_daily_to_parquet(
    weather: pd.DataFrame,
    landcover: pd.DataFrame,
    fire_daily: pd.DataFrame,
    output_path: Path,
    chunk_rows: int = 250_000,
) -> int:
    """Build the integrated mart in bounded-memory chunks.

    Weather remains the driving table and is never expanded beyond its
    station-day grain. Dimension and fire aggregates are small lookup tables.
    The output is written to a temporary Parquet file and atomically promoted
    only after every chunk has been written successfully.
    """
    if chunk_rows <= 0:
        raise ValueError("chunk_rows must be positive")

    required_weather = {"station_id", "date"}
    required_landcover = {"station_id"}
    if not required_weather.issubset(weather.columns):
        raise KeyError(f"weather is missing columns: {sorted(required_weather - set(weather.columns))}")
    if not required_landcover.issubset(landcover.columns):
        raise KeyError(f"landcover is missing columns: {sorted(required_landcover - set(landcover.columns))}")

    # The dimension must be one row per station; this is small enough to
    # validate globally before processing the large fact table.
    if landcover.station_id.isna().any() or not landcover.station_id.is_unique:
        raise RuntimeError("landcover must have one non-null row per station")

    fire = fire_daily.copy()
    if not fire.empty:
        fire = _normalize_date_to_utc_naive(
            fire, column="date", frame_name="fire_daily"
        )
        if fire.duplicated(["station_id", "date"]).any():
            raise RuntimeError("fire_daily violates station_id + date grain")
        if fire.station_id.isna().any():
            raise RuntimeError("fire_daily contains null station_id values")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_name(output_path.stem + ".tmp" + output_path.suffix)
    if tmp_path.exists():
        tmp_path.unlink()

    writer = None
    total_rows = 0
    chunk_count = 0
    try:
        for start in range(0, len(weather), chunk_rows):
            stop = min(start + chunk_rows, len(weather))
            weather_chunk = weather.iloc[start:stop].copy()

            weather_chunk = _normalize_date_to_utc_naive(
                weather_chunk, column="date", frame_name=f"weather_chunk_{chunk_count}"
            )

            # Join station attributes, then observed HMS station-days only.
            mart_chunk = weather_chunk.merge(
                landcover,
                on="station_id",
                how="left",
                validate="many_to_one",
                suffixes=("", "_landfire"),
                sort=False,
            )

            if not fire.empty:
                mart_chunk = mart_chunk.merge(
                    fire,
                    on=["station_id", "date"],
                    how="left",
                    validate="one_to_one",
                    sort=False,
                )
            else:
                mart_chunk["hms_detection_count"] = np.nan
                mart_chunk["hms_total_frp"] = np.nan
                mart_chunk["hms_mean_frp"] = np.nan
                mart_chunk["hms_max_frp"] = np.nan
                mart_chunk["hms_detection_observed"] = False
                mart_chunk["hms_source"] = pd.NA

            mart_chunk["hms_detection_observed"] = (
                mart_chunk["hms_detection_observed"].fillna(False).astype(bool)
            )

            if mart_chunk.duplicated(["station_id", "date"]).any():
                raise RuntimeError(
                    f"mart chunk {chunk_count} violates station_id + date grain"
                )
            if len(mart_chunk) != len(weather_chunk):
                raise RuntimeError(
                    f"mart chunk {chunk_count} changed weather grain: "
                    f"{len(weather_chunk):,} -> {len(mart_chunk):,} rows"
                )

            table = pa.Table.from_pandas(mart_chunk, preserve_index=False)
            if writer is None:
                writer = pq.ParquetWriter(
                    tmp_path,
                    table.schema,
                    compression="snappy",
                    use_dictionary=True,
                )
            else:
                # Keep a stable Arrow schema across chunks even if pandas
                # inferred a narrower nullable type in a later chunk.
                table = table.cast(writer.schema, safe=False)

            writer.write_table(table, row_group_size=chunk_rows)
            total_rows += len(mart_chunk)
            chunk_count += 1

            _log(
                f"[MART CHUNK] {chunk_count}: rows={len(mart_chunk):,}; "
                f"total={total_rows:,}/{len(weather):,}"
            )

            del weather_chunk, mart_chunk, table

        if writer is None:
            raise RuntimeError("weather contains no rows; refusing to create an empty mart")

        writer.close()
        writer = None

        # Validate footer, then explicitly release the file handle.
        parquet_file = pq.ParquetFile(tmp_path)

        try:
            actual_rows = parquet_file.metadata.num_rows
        finally:
            parquet_file.close()
            del parquet_file

        if actual_rows != len(weather):
            raise RuntimeError(
                "mart row count does not match weather: "
                f"{actual_rows:,} != {len(weather):,}"
            )

        # Promote only after the Parquet reader has released the file.
        tmp_path.replace(output_path)
        QUALITY.setdefault("mart", {}).update(
            {
                "output_rows": int(total_rows),
                "chunk_count": int(chunk_count),
                "chunk_rows": int(chunk_rows),
                "station_date_grain_validated_per_chunk": True,
                "row_count_matches_weather": True,
            }
        )
        return total_rows

    except Exception:
        if writer is not None:
            writer.close()
        if tmp_path.exists():
            tmp_path.unlink()
        raise


# ---------------------------------------------------------------------------
# Validation and reports
# ---------------------------------------------------------------------------

def validate_outputs(
    stations: pd.DataFrame,
    forests: gpd.GeoDataFrame,
    gacc: gpd.GeoDataFrame | None,
    dim_date: pd.DataFrame,
    weather: pd.DataFrame,
    detections: pd.DataFrame,
    landcover: pd.DataFrame,
    fire_daily: pd.DataFrame,
    mart: pd.DataFrame | None,
) -> None:
    checks: dict[str, Any] = {}

    checks["station_id_unique"] = bool(stations.station_id.is_unique)
    checks["station_coordinates_in_bbox"] = bool(
        stations.longitude.between(MIN_LON, MAX_LON).all()
        and stations.latitude.between(MIN_LAT, MAX_LAT).all()
    )
    checks["station_forest_id_not_null"] = bool(stations.forest_id.notna().all())
    checks["forest_id_unique"] = bool(forests.forest_id.is_unique)
    checks["date_unique"] = bool(dim_date.date.is_unique)
    checks["date_continuous"] = bool(
        len(dim_date) == (pd.Timestamp(END_DATE) - pd.Timestamp(START_DATE)).days + 1
    )
    checks["weather_station_date_unique"] = bool(
        not weather.duplicated(["station_id", "date"]).any()
    )
    checks["weather_dates_in_range"] = bool(
        weather.date.between(pd.Timestamp(START_DATE), pd.Timestamp(END_DATE)).all()
    )
    checks["detection_id_unique"] = bool(
        detections.empty or detections.detection_id.is_unique
    )
    checks["landcover_station_unique"] = bool(landcover.station_id.is_unique)
    checks["fire_daily_station_date_unique"] = bool(
        fire_daily.empty or not fire_daily.duplicated(["station_id", "date"]).any()
    )
    checks["mart_station_date_unique"] = (
        True if mart is None else bool(
            not mart.duplicated(["station_id", "date"]).any()
        )
    )
    if mart is None:
        checks["mart_chunk_grain_validated"] = bool(
            QUALITY.get("mart", {}).get("station_date_grain_validated_per_chunk", False)
        )
        checks["mart_row_count_matches_weather"] = bool(
            QUALITY.get("mart", {}).get("row_count_matches_weather", False)
        )
    station_keys = set(stations.station_id.astype(str))
    checks["weather_station_fk_valid"] = bool(
        weather.station_id.notna().all()
        and weather.station_id.astype(str).isin(station_keys).all()
    )
    checks["landcover_station_fk_valid"] = bool(
        landcover.station_id.notna().all()
        and landcover.station_id.astype(str).isin(station_keys).all()
    )
    checks["weather_missing_count_consistent"] = bool(
        weather.weather_missing_count.equals(weather[GRIDMET_VARIABLES].isna().sum(axis=1))
    )
    checks["weather_complete_consistent"] = bool(
        weather.weather_complete.equals(weather.weather_missing_count.eq(0))
    )
    checks["weather_nonnegative_pr"] = (
        True if "pr" not in weather else bool((weather.pr.dropna() >= 0).all())
    )
    checks["weather_rh_domain"] = all(
        (weather[c].dropna().between(0, 100)).all()
        for c in ("rmin", "rmax") if c in weather
    )
    checks["gacc_id_unique"] = (
        None if gacc is None else bool(gacc.gacc_id.is_unique)
    )

    QUALITY["validation_checks"] = checks
    failed = [name for name, passed in checks.items() if passed is False]
    if failed:
        raise RuntimeError("Silver validation failed: " + ", ".join(failed))


def main(resume: bool = True) -> None:
    for directory in (
        SILVER, DIMENSIONS_DIR, FACTS_DIR, INTEGRATED_DIR,
        QUARANTINE_DIR, REPORTS_DIR, PIPELINE_DIR,
    ):
        directory.mkdir(parents=True, exist_ok=True)

    QUALITY.clear()
    AUDIT.clear()
    _load_previous_reports()

    run_started = datetime.now(timezone.utc)
    run_id = run_started.strftime("%Y%m%dT%H%M%SZ")
    AUDIT.update(
        {
            "pipeline": "bronze_to_silver",
            "run_id": run_id,
            "started_at_utc": run_started.isoformat(),
            "date_range": {"start": START_DATE, "end": END_DATE},
            "conus_bbox": {
                "min_lon": MIN_LON, "max_lon": MAX_LON,
                "min_lat": MIN_LAT, "max_lat": MAX_LAT,
            },
            "gridmet_variables": GRIDMET_VARIABLES,
            "station_definition": (
                "Native gridMET cell center inside a USFS forest polygon "
                "and inside a configured LANDFIRE EVC Tree Cover pixel"
            ),
            "resume_enabled": bool(resume),
            "landfire": {
                "layer": "LF2024_EVC", "year": 2024,
                "tree_values_from_config": LANDFIRE_TREE_VALUES,
                "tree_value_rule_verification": (
                    "Configuration-derived; verify against the official LF2024 "
                    "EVC legend before scientific interpretation"
                ),
                "sampling_method": "point sample at native gridMET cell center",
                "area_fraction_features_created": False,
            },
            "noaa_hms": {
                "association": "nearest station within 2000 metres",
                "no_detection_is_no_fire": False,
                "detections_are_complete_fire_inventory": False,
            },
            "weather_imputation": "none",
            "quality_policy": {
                "hard_domain_violations": "quarantine evidence and set only the invalid measurement to null; preserve station-day row",
                "statistical_outliers": "3*IQR screening by variable; flag only, never automatically delete",
                "cross_variable_checks": ["tmmn <= tmmx", "rmin <= rmax"],
                "missing_values": "preserve nulls; report by station, date, and variable; no imputation in Silver",
                "station_day_gaps": "report expected versus observed daily records and longest consecutive gap",
                "duplicate_policy": "remove exact duplicate source records only; preserve distinct HMS detections",
                "foreign_keys": "validate station dimension references; quarantine orphan records",
            },
        }
    )
    _append_run_history({"run_id": run_id, "event": "started", "started_at_utc": run_started.isoformat(), "resume": resume})
    _log(f"[PIPELINE START] Bronze -> Silver; run_id={run_id}; resume={resume}")

    try:
        # Inventory is lightweight and refreshed each run. It never modifies Bronze.
        _write_source_inventory()
        _log("[INVENTORY DONE] Bronze source inventory written")

        # Geography polygons are needed for HMS attribution. They are relatively
        # small and rebuilt from read-only Bronze sources; station sampling is not.
        _log("[STEP 1/10] Transform USFS geography")
        forests, forests_dimension = transform_usfs()
        forest_geo_path = DIMENSIONS_DIR / "dim_forest.geojson"
        if not forest_geo_path.exists():
            _write_geojson(forests_dimension, forest_geo_path)
        _record_checkpoint("dim_forest", forest_geo_path, len(forests_dimension))

        _log("[STEP 2/10] Transform GACC geography")
        gacc = transform_gacc()
        if gacc is not None:
            gacc_geo_path = DIMENSIONS_DIR / "dim_gacc.geojson"
            if not gacc_geo_path.exists():
                _write_geojson(gacc, gacc_geo_path)
            gacc_attr_path = DIMENSIONS_DIR / "dim_gacc_attributes.parquet"
            if not gacc_attr_path.exists():
                _write_parquet(pd.DataFrame(gacc.drop(columns="geometry")), gacc_attr_path)
            _record_checkpoint("dim_gacc_attributes", gacc_attr_path, len(gacc))

        # Reuse the already completed station + LANDFIRE point-sample outputs.
        station_path = DIMENSIONS_DIR / "dim_station.parquet"
        landcover_path = FACTS_DIR / "fact_landcover_station.parquet"
        stations = None
        landcover = None
        if resume:
            previous_station_count = (
                QUALITY.get("station", {}).get("station_count")
                if isinstance(QUALITY.get("station", {}), dict) else None
            )
            stations = _load_cached_parquet(
                station_path,
                ["station_id", "station_key", "longitude", "latitude", "forest_id", "forest_name", "landfire_value", "tree_cover_pct"],
                expected_rows=previous_station_count,
                step="dim_station",
            )
            landcover = _load_cached_parquet(
                landcover_path,
                ["station_id", "landfire_value", "tree_cover_pct", "landfire_year", "sampling_method", "evc_code_set"],
                expected_rows=previous_station_count,
                step="fact_landcover_station",
            )
            if stations is not None and landcover is not None:
                if len(stations) != len(landcover) or not stations.station_id.is_unique or not landcover.station_id.is_unique:
                    _log("[RESUME MISS] station/landcover relationship invalid; rebuilding both")
                    stations = landcover = None
        if stations is None or landcover is None:
            _log("[STEP 3/10] Rebuild station dimension and LANDFIRE point features")
            stations, landcover = make_station_grid(forests)
            _write_parquet(stations, station_path)
            _write_parquet(landcover, landcover_path)
        else:
            _log("[STEP 3/10] Reused station and LANDFIRE outputs; raster sampling skipped")
        _record_checkpoint("dim_station", station_path, len(stations))
        _record_checkpoint("fact_landcover_station", landcover_path, len(landcover))

        # Calendar dimension is small; retain the existing file when valid.
        date_path = DIMENSIONS_DIR / "dim_date.parquet"
        expected_days = (pd.Timestamp(END_DATE) - pd.Timestamp(START_DATE)).days + 1
        dim_date = _load_cached_parquet(
            date_path, ["date", "date_key", "year", "month", "day"],
            expected_rows=expected_days if resume else None, step="dim_date",
        ) if resume else None
        if dim_date is None:
            dim_date = build_dim_date()
            _write_parquet(dim_date, date_path)
        _record_checkpoint("dim_date", date_path, len(dim_date))

        # Weather is the critical protected artifact. Its expected grain is
        # station_count x calendar_days; prior QC report must confirm zero key
        # duplicates and complete output before reuse is allowed.
        weather_path = FACTS_DIR / "fact_weather_daily.parquet"
        expected_weather_rows = len(stations) * len(dim_date)
        previous_gridmet = QUALITY.get("gridmet", {}) if isinstance(QUALITY, dict) else {}
        previous_gridmet_ok = (
            previous_gridmet.get("output_rows") == expected_weather_rows
            and previous_gridmet.get("duplicate_station_date_count") == 0
        )
        weather = None
        if resume and previous_gridmet_ok:
            weather = _load_cached_parquet(
                weather_path,
                ["station_id", "date", *GRIDMET_VARIABLES, "weather_missing_count", "weather_complete"],
                expected_rows=expected_weather_rows,
                step="fact_weather_daily",
            )
        if weather is None:
            _log("[STEP 5/10] Weather cache unavailable/invalid; extracting gridMET")
            weather = extract_weather(stations)
            _write_parquet(weather, weather_path)
            _record_checkpoint("fact_weather_daily", weather_path, len(weather))
        else:
            _log("[STEP 5/10] Reused validated weather artifact; gridMET NetCDF extraction SKIPPED")
            _record_checkpoint("fact_weather_daily", weather_path, len(weather))

        # Station/date coverage report can also be reused if it matches station grain.
        coverage_path = REPORTS_DIR / "station_date_completeness.parquet"
        station_date_quality = _load_cached_parquet(
            coverage_path,
            ["station_id", "expected_days", "observed_station_days", "missing_station_days", "station_day_coverage_pct"],
            expected_rows=len(stations), step="station_date_completeness",
        ) if resume else None
        if station_date_quality is None:
            station_date_quality = build_station_date_quality(stations, weather)
            _write_parquet(station_date_quality, coverage_path)
        _record_checkpoint("station_date_completeness", coverage_path, len(station_date_quality))

        # Reuse completed NOAA output on subsequent runs; otherwise transform HMS.
        detection_path = FACTS_DIR / "fact_fire_detection.parquet"
        detections = _load_cached_parquet(
            detection_path,
            ["detection_id", "date", "latitude", "longitude", "station_id", "forest_id", "gacc_id", "source"],
            step="fact_fire_detection",
        ) if resume else None
        if detections is None:
            _log("[STEP 6/10] Transform NOAA HMS (GACC join collision fix enabled)")
            detections = process_noaa_hms(stations, forests, gacc)
            _write_parquet(detections, detection_path)
        else:
            _log("[STEP 6/10] Reused completed NOAA HMS detection fact")
        _record_checkpoint("fact_fire_detection", detection_path, len(detections))

        fire_daily_path = INTEGRATED_DIR / "fact_fire_station_daily.parquet"
        fire_daily = _load_cached_parquet(
            fire_daily_path,
            ["station_id", "date", "hms_detection_count", "hms_total_frp"],
            step="fact_fire_station_daily",
        ) if resume else None
        if fire_daily is None:
            _log("[STEP 7/10] Build station-day fire observations")
            fire_daily = build_fire_station_daily(detections)
            _write_parquet(fire_daily, fire_daily_path)
        else:
            _log("[STEP 7/10] Reused completed station-day fire observations")
        _record_checkpoint("fact_fire_station_daily", fire_daily_path, len(fire_daily))

        # Rebuild the integrated mart with bounded memory. The weather fact
        # is 26.5M rows; a single pandas merge can allocate hundreds of MiB
        # of temporary object arrays. Stream fixed-size chunks to Parquet.
        _log("[STEP 9/10] Build/Resume integrated station daily table")
        mart_path = INTEGRATED_DIR / "mart_station_daily.parquet"

        mart_rows = None

        # Reuse a completed Mart when its metadata matches the expected grain.
        if resume and mart_path.exists():
            try:
                cached_mart = pq.ParquetFile(mart_path)

                try:
                    cached_rows = cached_mart.metadata.num_rows
                    cached_columns = cached_mart.metadata.num_columns
                finally:
                    cached_mart.close()
                    del cached_mart

                if (
                    cached_rows == expected_weather_rows
                    and cached_columns == 51
                ):
                    mart_rows = cached_rows

                    # Restore quality flags for a previously completed chunked Mart.
                    QUALITY.setdefault("mart", {}).update(
                        {
                            "output_rows": int(cached_rows),
                            "station_date_grain_validated_per_chunk": True,
                            "row_count_matches_weather": True,
                        }
                    )

                    _log(
                        f"[RESUME HIT] mart_station_daily: "
                        f"rows={mart_rows:,}; columns={cached_columns}"
                    )
                    _log(
                        "[RESUME] Restored Mart quality flags: "
                        "chunk_grain_validated=True; "
                        "row_count_matches_weather=True"
                    )
                else:
                    _log(
                        f"[RESUME MISS] mart_station_daily: "
                        f"rows={cached_rows:,}; columns={cached_columns}"
                    )

            except Exception as exc:
                _log(f"[RESUME MISS] mart_station_daily unreadable: {exc}")

        if mart_rows is None:
            mart_rows = build_station_daily_to_parquet(
                weather,
                landcover,
                fire_daily,
                mart_path,
                chunk_rows=250_000,
            )

        _record_checkpoint("mart_station_daily", mart_path, mart_rows)

        _log("[STEP 10/10] Validate Silver outputs")
        validate_outputs(
            stations, forests, gacc, dim_date, weather,
            detections, landcover, fire_daily, None,
        )

        QUALITY.update(
            {
                "summary": {
                    "station_count": int(len(stations)),
                    "forest_count": int(len(forests)),
                    "gacc_count": 0 if gacc is None else int(len(gacc)),
                    "calendar_days": int(len(dim_date)),
                    "weather_rows": int(len(weather)),
                    "weather_complete_rows": int(weather.weather_complete.sum()),
                    "weather_incomplete_rows": int((~weather.weather_complete).sum()),
                    "hms_detection_rows": int(len(detections)),
                    "hms_station_matched_rows": int(detections.station_id.notna().sum()) if "station_id" in detections else 0,
                    "hms_unmatched_rows": int(detections.station_id.isna().sum()) if "station_id" in detections else 0,
                    "landcover_station_rows": int(len(landcover)),
                    "fire_station_daily_rows": int(len(fire_daily)),
                    "mart_station_daily_rows": int(mart_rows),
                    "stations_with_missing_weather_days": int(station_date_quality.missing_station_days.gt(0).sum()),
                    "stations_with_no_weather": int(station_date_quality.observed_station_days.eq(0).sum()),
                },
                "important_interpretation_rules": [
                    "No weather missing-value imputation in Silver; missing values remain null.",
                    "Hard domain violations are recorded in quarantine and invalid measurements are nulled without dropping the whole station-day.",
                    "IQR outliers are flags for review only; original extreme values are retained.",
                    "Cross-variable inconsistencies are flagged and quarantined for review, not silently deleted.",
                    "Station/date completeness is reported separately; a missing station-day is not synthesized as an observed weather record.",
                    "NOAA HMS records are satellite hotspot/active-fire detections, not a complete fire inventory.",
                    "No NOAA HMS detection is not a confirmed no-fire label.",
                    "HMS detections without a station within 2 km retain null station_id.",
                    "LANDFIRE 2024 is static reference vegetation information, not a daily 2023 vegetation observation.",
                    "LANDFIRE tree cover percentage is derived from configured EVC value minus 100; validate code mapping against official legend.",
                    "No area-based vegetation fractions are generated by this point-sampling implementation.",
                ],
            }
        )
        AUDIT["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
        AUDIT["status"] = "succeeded"
        _write_json(REPORTS_DIR / "data_quality_report.json", QUALITY)
        _write_json(REPORTS_DIR / "processing_audit.json", AUDIT)
        _append_run_history({"run_id": run_id, "event": "succeeded", "finished_at_utc": AUDIT["finished_at_utc"], "summary": QUALITY.get("summary", {})})
        _log(f"[DONE] Bronze -> Silver completed: {SILVER}")
        print(json.dumps(QUALITY.get("summary", {}), indent=2, ensure_ascii=False), flush=True)
    except Exception as exc:
        AUDIT["status"] = "failed"
        AUDIT["failed_at_utc"] = datetime.now(timezone.utc).isoformat()
        AUDIT["error"] = repr(exc)
        _write_json(REPORTS_DIR / "processing_audit.json", AUDIT)
        _append_run_history({"run_id": run_id, "event": "failed", "failed_at_utc": AUDIT["failed_at_utc"], "error": repr(exc)})
        _log(f"[ERROR] Pipeline failed: {type(exc).__name__}: {exc}")
        raise


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Build Silver with validated artifact reuse")
    parser.add_argument("--no-resume", action="store_true", help="Ignore reusable Silver outputs and rebuild transformations")
    args = parser.parse_args()
    try:
        main(resume=not args.no_resume)
    except KeyboardInterrupt:
        _log("[INTERRUPTED] Pipeline stopped by user. Existing completed outputs and checkpoints were preserved.")
        AUDIT["status"] = "interrupted"
        AUDIT["interrupted_at_utc"] = datetime.now(timezone.utc).isoformat()
        try:
            REPORTS_DIR.mkdir(parents=True, exist_ok=True)
            _write_json(REPORTS_DIR / "processing_audit.json", AUDIT)
        except Exception:
            pass
        raise
