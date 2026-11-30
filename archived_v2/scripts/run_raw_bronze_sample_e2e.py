"""Bounded raw-Bronze sample through V2 Silver/Gold into MinIO test_fixture.

Reads one USFS forest, a local LANDFIRE EVC raster, at most three GridMET
stations, fourteen consecutive days and at most 1,000 local NOAA HMS points.
It never invokes a legacy writer or writes to legacy data directories.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd
import pyogrio
from dotenv import load_dotenv

from wildfire_lakehouse_v2.jobs.fixture_smoke import load_feature_allowlist
from wildfire_lakehouse_v2.transformations.geography import transform_gacc, transform_usfs
from wildfire_lakehouse_v2.transformations.gridmet import extract_weather, make_stations
from wildfire_lakehouse_v2.transformations.gold import build_gold_frames, build_serving_frames
from wildfire_lakehouse_v2.transformations.hms import normalize_hms
from wildfire_lakehouse_v2.transformations.silver import (
    build_dim_date, build_fire_station_daily, build_station_daily,
)
from wildfire_lakehouse_v2.transformations.spatial import assign_hms_spatial, assign_station_gacc, build_forest_gacc_bridge
from wildfire_lakehouse_v2.transformations.s3_publish import S3FixturePublisher


V2 = Path(os.getenv("WILDFIRE_V2_ROOT", str(Path(__file__).resolve().parents[1])))
ROOT = Path(os.getenv("WILDFIRE_PROJECT_ROOT", str(V2.parent)))
OUTPUT_ROOT = Path(os.getenv("WILDFIRE_V2_OUTPUT_ROOT", str(V2 / "outputs")))
START, END = "2024-07-01", "2024-07-14"
BOUNDS = (
    float(os.getenv("CONUS_MIN_LON", "-125.0")),
    float(os.getenv("CONUS_MAX_LON", "-66.5")),
    float(os.getenv("CONUS_MIN_LAT", "24.0")),
    float(os.getenv("CONUS_MAX_LAT", "49.5")),
)
FOREST_NAME = "Tahoe National Forest"
RUN_ID = "raw-bronze-sample-tahoe-20240701-14-v1"
OUTPUT_VERSION = "v1"
MAX_HMS = 1000


def raw_source_frame(path: Path, *, source: str, bounds):
    if source == "usfs":
        return pyogrio.read_dataframe(path, where=f"FORESTNAME = '{FOREST_NAME}'")
    if source == "gacc":
        # GACC source contains only ten features; this bounded vector read keeps
        # the two local records potentially intersecting the selected forest.
        return pyogrio.read_dataframe(path, bbox=bounds)
    raise ValueError(source)


def prepare_raw_hms(path: Path, bounds) -> pd.DataFrame:
    # HMS YearDay is YYYYDDD in the raw annual Shapefile. SQL attribute
    # filtering is paired with a tight coordinate window; max_features=1001
    # detects and refuses truncation instead of silently treating it as a sample.
    minx, miny, maxx, maxy = bounds
    where = ("YearDay >= 2024183 AND YearDay <= 2024196 AND "
             f"Lon >= {minx:.7f} AND Lon <= {maxx:.7f} AND "
             f"Lat >= {miny:.7f} AND Lat <= {maxy:.7f}")
    raw = pyogrio.read_dataframe(path, layer="hms_fire2024", where=where,
                                 columns=["Lon", "Lat", "YearDay", "Time", "Satellite", "Method", "Ecosystem", "FRP"],
                                 max_features=MAX_HMS + 1)
    if len(raw) > MAX_HMS:
        raise RuntimeError(f"bounded raw HMS filter exceeds {MAX_HMS}; refusing truncation")
    raw = raw.drop(columns="geometry", errors="ignore")
    day_text = pd.to_numeric(raw["YearDay"], errors="coerce").astype("Int64").astype("string")
    day = pd.to_datetime(day_text, format="%Y%j", errors="coerce", utc=True)
    clock = raw["Time"].astype("string").str.strip().str.replace(r"\.0$", "", regex=True).str.zfill(4)
    valid_time = clock.str.fullmatch(r"(?:[01]\d|2[0-3])[0-5]\d", na=False)
    dt = pd.to_datetime(day.dt.strftime("%Y%m%d") + clock.where(valid_time),
                        format="%Y%m%d%H%M", errors="coerce", utc=True)
    return pd.DataFrame({
        "datetime_utc": dt,
        "date": dt.dt.floor("D"),
        "latitude": pd.to_numeric(raw["Lat"], errors="coerce"),
        "longitude": pd.to_numeric(raw["Lon"], errors="coerce"),
        "frp": pd.to_numeric(raw["FRP"], errors="coerce"),
        "Satellite": raw["Satellite"], "Method": raw["Method"],
        "Ecosystem": raw["Ecosystem"], "source_year": 2024,
    })


def publish(client, bucket, state, tables, *, job, inputs):
    versions = {name: "raw-bronze-sample-v1" for name in inputs}
    return S3FixturePublisher(client, state / bucket, bucket=bucket).publish(
        tables, run_id=RUN_ID, output_version=OUTPUT_VERSION,
        input_versions=versions, input_uris=inputs, job_name=job,
        job_version="1", dry_run=False,
    )


def main() -> int:
    global RUN_ID, OUTPUT_VERSION
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--run-id", default=RUN_ID)
    parser.add_argument("--output-version", default=OUTPUT_VERSION)
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_.=-]{1,120}", args.run_id) or not re.fullmatch(r"[A-Za-z0-9_.=-]{1,120}", args.output_version):
        raise ValueError("run_id and output_version must be safe immutable path segments")
    RUN_ID, OUTPUT_VERSION = args.run_id, args.output_version
    load_dotenv(V2 / ".env", override=False)
    for name in ("V2_MINIO_ENDPOINT", "V2_MINIO_RUNTIME_ACCESS_KEY", "V2_MINIO_RUNTIME_SECRET_KEY"):
        if not args.dry_run and not os.getenv(name):
            raise RuntimeError(f"missing required V2 MinIO environment setting: {name}")

    bronze = Path(os.getenv("WILDFIRE_BRONZE_ROOT", str(ROOT / "data" / "bronze")))
    usfs_path = bronze / "geography" / "usfs_administrative_forest_official.zip"
    gacc_path = bronze / "geography" / "gacc.geojson"
    hms_path = bronze / "noaa_hms" / "hms_fire2024.zip"
    land_manifest = pd.read_csv(bronze / "landfire" / "manifest.csv")
    candidates = land_manifest.loc[
        land_manifest.forest_id.astype(str).str.casefold().eq(FOREST_NAME.casefold())
        & land_manifest.status.astype(str).str.casefold().eq("succeeded")
    ]
    if candidates.empty:
        raise FileNotFoundError(f"No successful raw LANDFIRE archive in manifest for {FOREST_NAME}")
    archive_name = str(candidates.iloc[-1].raw_zip).replace("\\", "/").rsplit("/", 1)[-1]
    land_zip = bronze / "landfire" / "raw" / archive_name
    for p in (usfs_path, gacc_path, hms_path, land_zip):
        if not p.is_file():
            raise FileNotFoundError(p)

    raw_forest = raw_source_frame(usfs_path, source="usfs", bounds=BOUNDS)
    forests, usfs_quarantine = transform_usfs(raw_forest, BOUNDS)
    forests = forests.loc[forests.forest_name.eq(FOREST_NAME)].copy().reset_index(drop=True)
    if len(forests) != 1:
        raise RuntimeError(f"Expected exactly one dissolved {FOREST_NAME}; got {len(forests)}")
    local_bounds = tuple(float(v) for v in forests.total_bounds)
    raw_gacc = raw_source_frame(gacc_path, source="gacc", bounds=local_bounds)
    gaccs, gacc_quarantine = transform_gacc(raw_gacc, BOUNDS)
    if gaccs is None:
        raise RuntimeError("Raw GACC source is required for this sample")
    gaccs = gaccs.loc[gaccs.geometry.intersects(forests.geometry.iloc[0])].head(2).copy().reset_index(drop=True)
    if gaccs.empty:
        raise RuntimeError("No raw GACC polygon intersects the selected USFS forest")

    land_dir = OUTPUT_ROOT / "raw_bronze_sample" / "landfire"
    land_dir.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(land_zip) as archive:
        members = sorted(n for n in archive.namelist() if n.lower().endswith(".tif"))
        if len(members) != 1:
            raise RuntimeError(f"Expected one TIFF in selected raw LANDFIRE ZIP, got {len(members)}")
        land_tif = land_dir / f"{RUN_ID}_{Path(members[0]).name}"
        member_info = archive.getinfo(members[0])
        if land_tif.exists():
            if land_tif.stat().st_size != member_info.file_size:
                raise FileExistsError(f"Existing staged raster differs in size; refusing overwrite: {land_tif}")
        else:
            with archive.open(members[0]) as src, land_tif.open("xb") as dst:
                while chunk := src.read(8 * 1024 * 1024):
                    dst.write(chunk)

    cx, cy = forests.geometry.iloc[0].centroid.x, forests.geometry.iloc[0].centroid.y
    local_grid_bbox = (max(BOUNDS[0], cx - 0.22), min(BOUNDS[1], cx + 0.22),
                       max(BOUNDS[2], cy - 0.22), min(BOUNDS[3], cy + 0.22))
    coordinate_file = bronze / "gridmet" / "erc_2024.nc"
    stations_all, landcover_all, station_metrics = make_stations(
        forests, coordinate_file, {str(forests.iloc[0].forest_id): land_tif},
        local_grid_bbox, list(range(110, 200)), os.getenv("STATION_ID_PREFIX", "STN"),
    )
    stations = stations_all.sort_values(["longitude", "latitude"], kind="stable").head(3).reset_index(drop=True)
    if stations.empty or len(stations) > 3:
        raise RuntimeError("No bounded raw GridMET/LANDFIRE stations found")
    landcover = landcover_all.loc[landcover_all.station_id.isin(stations.station_id)].copy().reset_index(drop=True)

    grid_files = {(2024, variable): bronze / "gridmet" / f"{variable}_2024.nc"
                  for variable in ("tmmx", "tmmn", "pr", "rmax", "rmin", "sph", "srad", "vs", "bi", "fm100", "fm1000", "erc", "etr", "pet", "vpd")}
    weather, units, weather_quarantine = extract_weather(
        grid_files, stations, START, END, include_quarantine=True,
    )
    weather = weather.merge(
        stations[["station_id", "latitude", "longitude", "forest_id"]],
        on="station_id", how="left", validate="many_to_one",
    )
    if weather[["latitude", "longitude", "forest_id"]].isna().any().any():
        raise RuntimeError("GridMET station enrichment has unmatched station identifiers")
    if len(weather) > len(stations) * 14:
        raise RuntimeError("Weather sample exceeded 3-station x 14-day bound")

    pad_lon = 0.025
    pad_lat = 0.025
    hms_bounds = (max(BOUNDS[0], float(stations.longitude.min()) - pad_lon),
                  max(BOUNDS[2], float(stations.latitude.min()) - pad_lat),
                  min(BOUNDS[1], float(stations.longitude.max()) + pad_lon),
                  min(BOUNDS[3], float(stations.latitude.max()) + pad_lat))
    raw_hms = prepare_raw_hms(hms_path, hms_bounds)
    normalized = normalize_hms(raw_hms, START, END)
    detections = assign_hms_spatial(normalized.accepted, stations, forests, gaccs)
    station_gacc_map = assign_station_gacc(stations, forests, gaccs)
    bridge = build_forest_gacc_bridge(forests, gaccs)
    if bridge.duplicated(["forest_id", "gacc_id"]).any():
        raise RuntimeError("Forest-GACC bridge pair duplicate")

    fire_daily = build_fire_station_daily(detections)
    mart = build_station_daily(stations, weather, landcover, fire_daily)
    if len(mart) != len(weather) or mart.duplicated(["station_id", "date"]).any():
        raise RuntimeError("Weather-led station-date grain gate failed")
    dim_date = build_dim_date(START, END)
    silver = {
        "dim_station": stations, "dim_forest": forests[["forest_id", "forest_name", "geometry"]].drop(columns="geometry"),
        "dim_region": gaccs[["gacc_id", "gacc_name"]], "dim_station_region_map": station_gacc_map,
        "bridge_forest_gacc": bridge.drop(columns="geometry", errors="ignore"),
        "fact_landcover_station": landcover, "fact_weather_daily": weather,
        "fact_fire_detection": detections, "fact_fire_station_daily": fire_daily,
        "mart_station_daily": mart, "dim_date": dim_date,
    }
    silver["usfs_geometry_quarantine"] = usfs_quarantine
    silver["gacc_geometry_quarantine"] = gacc_quarantine
    silver["hms_quarantine"] = normalized.quarantine
    silver["weather_quarantine"] = weather_quarantine

    relations = {
        "mart_station_daily": mart, "fact_fire_detection": detections,
        "dim_date": dim_date, "dim_region": silver["dim_region"],
        "dim_forest": silver["dim_forest"], "dim_station_region_map": station_gacc_map,
        "bridge_forest_gacc": silver["bridge_forest_gacc"],
    }
    allowlist = load_feature_allowlist()
    ml = build_gold_frames({"mart_station_daily": mart, "fact_fire_detection": detections}, allowlist)
    dashboard = build_serving_frames(relations)
    all_gold = {**ml, **dashboard}
    if list(all_gold["gold_ml_model_matrix"].columns) != list(allowlist) or len(allowlist) != 207:
        raise RuntimeError("Gold ML model matrix does not match the ordered 207-column feature contract")
    if any(str(dtype) != "float32" for dtype in all_gold["gold_ml_model_matrix"].dtypes):
        raise RuntimeError("Gold ML model matrix values are not all float32")
    if all_gold["gold_ml_station_day_features"].duplicated(["station_id", "date"]).any():
        raise RuntimeError("Gold ML station-day key duplicate")

    inputs = {
        "usfs": usfs_path.as_uri(), "gacc": gacc_path.as_uri(),
        "landfire": land_zip.as_uri(), "gridmet_coordinates": coordinate_file.as_uri(),
        "noaa_hms": hms_path.as_uri(),
    }
    summary = {
        "status": "ready", "namespace": "test_fixture", "run_id": RUN_ID,
        "source_read_mode": "bounded raw Bronze sample; no crawler/ETL history run",
        "date_start": START, "date_end": END, "stations": len(stations),
        "weather_rows": len(weather), "hms_raw_rows": len(raw_hms),
        "hms_accepted_rows": len(normalized.accepted), "hms_quarantine_rows": len(normalized.quarantine),
        "weather_quarantine_rows": len(weather_quarantine),
        "hms_station_matched": int(detections.station_id.notna().sum()),
        "hms_station_unmatched": int(detections.station_id.isna().sum()),
        "forest_rows": len(forests), "gacc_rows": len(gaccs), "forest_gacc_pairs": len(bridge),
        "mart_rows": len(mart), "ml_feature_rows": len(all_gold["gold_ml_station_day_features"]),
        "ml_feature_columns": len(all_gold["gold_ml_station_day_features"].columns),
        "silver_tables": {k: {"rows": len(v), "columns": len(v.columns)} for k, v in silver.items()},
        "gold_tables": {k: {"rows": len(v), "columns": len(v.columns)} for k, v in all_gold.items()},
        "weather_units": units, "station_creation_metrics": station_metrics.to_dict("records"),
        "hms_rules": normalized.metrics,
    }
    out = OUTPUT_ROOT / "raw_bronze_sample" / f"{RUN_ID}_{'dryrun' if args.dry_run else 'published'}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    if not args.dry_run:
        import boto3
        client = boto3.client("s3", endpoint_url=os.environ["V2_MINIO_ENDPOINT"],
                              aws_access_key_id=os.environ["V2_MINIO_RUNTIME_ACCESS_KEY"],
                              aws_secret_access_key=os.environ["V2_MINIO_RUNTIME_SECRET_KEY"],
                              region_name=os.getenv("V2_MINIO_REGION", "us-east-1"))
        state = OUTPUT_ROOT / "raw_bronze_sample" / "publication_state"
        sr = publish(client, "wildfire-test-silver", state, silver, job="raw_bronze_to_silver_sample", inputs=inputs)
        gr = publish(client, "wildfire-test-gold", state, all_gold, job="silver_to_gold_raw_bronze_sample", inputs={"silver_manifest": sr["manifest_uri"]})
        summary["silver_manifest"] = sr["manifest_uri"]
        summary["gold_manifest"] = gr["manifest_uri"]
        summary["silver_publish_status"] = sr["status"]
        summary["gold_publish_status"] = gr["status"]
    serialized = json.dumps(summary, indent=2, default=str)
    if out.exists():
        if out.read_text(encoding="utf-8") != serialized:
            raise FileExistsError(f"Existing sample summary differs; refusing overwrite: {out}")
    else:
        out.write_text(serialized, encoding="utf-8")
    print(json.dumps(summary, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
