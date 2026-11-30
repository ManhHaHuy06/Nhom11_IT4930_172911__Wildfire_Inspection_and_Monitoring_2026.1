"""Preflight checks for Bronze inputs before expensive Silver processing."""
import os
os.environ.setdefault("OGR_GEOJSON_MAX_OBJ_SIZE", "0")
from pathlib import Path
import json
import pandas as pd
import geopandas as gpd
import xarray as xr
from .config import *


def main():
    errors = []
    print(f"[CONFIG] ROOT={ROOT}")
    print(f"[CONFIG] DATE={START_DATE}..{END_DATE}; CONUS=({MIN_LON},{MIN_LAT},{MAX_LON},{MAX_LAT})")
    # Geography
    usfs = USFS_REPAIRED if USFS_REPAIRED.exists() else USFS_RAW
    if not usfs.exists(): errors.append(f"Missing USFS layer: {usfs}")
    else:
        gdf = gpd.read_file(usfs)
        print(f"[OK] USFS: {len(gdf)} features; CRS={gdf.crs}; invalid={(~gdf.geometry.is_valid).sum()}")
        if gdf.crs is None: errors.append("USFS layer CRS missing")
    if GACC_FILE.exists():
        gacc = gpd.read_file(GACC_FILE); print(f"[OK] GACC: {len(gacc)} features; CRS={gacc.crs}")
    else: print("[WARN] GACC layer absent (dim_gacc will be skipped)")
    # gridMET
    for year in range(pd.Timestamp(START_DATE).year, pd.Timestamp(END_DATE).year+1):
        for var in GRIDMET_VARIABLES:
            p = BRONZE / "gridmet" / f"{var}_{year}.nc"
            if not p.exists(): errors.append(f"Missing gridMET: {p}")
            else:
                try:
                    with xr.open_dataset(p) as ds:
                        if not ds.data_vars: errors.append(f"Empty gridMET NetCDF: {p}")
                except Exception as exc: errors.append(f"Unreadable gridMET {p}: {exc}")
    # HMS
    for year in range(pd.Timestamp(START_DATE).year, pd.Timestamp(END_DATE).year+1):
        p = NOAA_HMS_DIR / f"noaa_hms_{year}.parquet"
        if not p.exists(): errors.append(f"Missing normalized NOAA HMS: {p}")
        else:
            frame = pd.read_parquet(p)
            if not {"date", "latitude", "longitude"}.issubset(frame.columns): errors.append(f"NOAA HMS schema invalid: {p}")
            else: print(f"[OK] HMS {year}: {len(frame):,} detections")
    # LANDFIRE
    tree_dir = LANDFIRE_DIR / "tree_only"
    if not tree_dir.exists(): errors.append(f"Missing LANDFIRE tree_only folder: {tree_dir}")
    else:
        rasters = list(tree_dir.glob("*.tif"))
        print(f"[OK] LANDFIRE Tree Cover rasters: {len(rasters)}")
        if not rasters: errors.append("No LANDFIRE Tree Cover GeoTIFFs found")
    if errors:
        print("\n[PREFLIGHT FAILED]")
        for e in errors: print(" - " + e)
        raise SystemExit(1)
    print("\n[PREFLIGHT PASSED] Required Bronze assets are present.")

if __name__ == "__main__": main()
