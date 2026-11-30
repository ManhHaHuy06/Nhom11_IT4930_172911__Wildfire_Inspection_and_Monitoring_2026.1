"""gridMET station creation and daily extraction; config is supplied explicitly."""
from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Mapping, Sequence

import numpy as np
import pandas as pd

from .silver import WEATHER_COLUMNS, apply_weather_quality, convert_temperature


def make_stations(forests, coordinate_netcdf: str | Path, raster_by_forest: Mapping[str, str | Path], bbox: tuple[float, float, float, float], tree_values: Sequence[int], station_prefix: str) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Port of `_gridmet_coordinates`/`make_station_grid` without implicit paths."""
    try:
        import geopandas as gpd
        import rasterio
        import xarray as xr
    except ImportError as exc:
        raise RuntimeError("Station creation requires geopandas, rasterio and xarray") from exc
    min_lon, max_lon, min_lat, max_lat = bbox
    if forests.crs is None:
        raise ValueError("USFS forest geometries require CRS")
    if forests.crs.to_epsg() != 4326:
        raise ValueError("USFS forest geometries must be normalized to EPSG:4326 before grid membership joins")
    with xr.open_dataset(coordinate_netcdf) as ds:
        coords = {str(c).lower(): c for c in ds.coords}
        latname = next((coords[k] for k in ("lat", "latitude", "y") if k in coords), None)
        lonname = next((coords[k] for k in ("lon", "longitude", "x") if k in coords), None)
        if not latname or not lonname:
            raise ValueError("Cannot identify gridMET latitude/longitude coordinates")
        lon, lat = np.meshgrid(np.asarray(ds[lonname].values), np.asarray(ds[latname].values))
    c = pd.DataFrame({"longitude": lon.ravel(), "latitude": lat.ravel()})
    c = c[c.longitude.between(min_lon, max_lon) & c.latitude.between(min_lat, max_lat)].drop_duplicates(["longitude", "latitude"]).copy().reset_index(drop=True)
    c["_row_id"] = np.arange(len(c), dtype=np.int64)
    points = gpd.GeoDataFrame(c, geometry=gpd.points_from_xy(c.longitude, c.latitude), crs="EPSG:4326")
    joined = gpd.sjoin(points, forests[["forest_id", "forest_name", "geometry"]], how="inner", predicate="within")
    joined = joined.sort_values(["longitude", "latitude", "forest_id"]).drop_duplicates(["longitude", "latitude"], keep="first").copy()
    if joined.empty:
        raise ValueError("No gridMET cell centers fall inside USFS polygons")
    missing = sorted(set(joined.forest_id.astype(str)) - set(map(str, raster_by_forest)))
    if missing:
        raise FileNotFoundError(f"Missing configured LANDFIRE raster mappings for forest IDs: {missing}")
    accepted = []
    rejected = 0
    for fid, group in joined.groupby("forest_id", sort=False):
        raster_path = Path(raster_by_forest[str(fid)])
        with rasterio.open(raster_path) as src:
            if src.crs is None:
                raise ValueError(f"LANDFIRE raster CRS missing: {raster_path}")
            projected = gpd.GeoSeries(group.geometry, crs="EPSG:4326").to_crs(src.crs)
            samples = np.ma.vstack(list(src.sample([(p.x, p.y) for p in projected], indexes=1, masked=True)))[:, 0]
            mask = ~np.ma.getmaskarray(samples)
            values = samples.astype("float64").filled(np.nan)
            mask &= np.isfinite(values) & np.isin(values, tree_values)
            part = group.loc[mask].copy()
            part["landfire_value"] = values[mask].astype("int16")
            accepted.append(pd.DataFrame(part.drop(columns="geometry")))
            rejected += int((~mask).sum())
    if not accepted:
        raise ValueError("No grid cell passed LANDFIRE tree class filter")
    s = pd.concat(accepted, ignore_index=True)
    s["station_key"] = s.apply(lambda r: f"{r.longitude:.5f}_{r.latitude:.5f}", axis=1)
    s["station_id"] = s.station_key.map(lambda value: f"{station_prefix}_" + hashlib.sha1(value.encode("utf-8")).hexdigest()[:12].upper())
    s["tree_cover_pct"] = s.landfire_value - 100
    s = s[["station_id", "station_key", "longitude", "latitude", "forest_id", "forest_name", "landfire_value", "tree_cover_pct"]].copy()
    if s.station_id.duplicated().any():
        raise ValueError("Duplicate station_id generated")
    landcover = s[["station_id", "landfire_value", "tree_cover_pct"]].copy()
    landcover["landfire_year"] = 2024
    landcover["sampling_method"] = "gridMET_cell_center_point_sample"
    landcover["evc_code_set"] = "LANDFIRE_TREE_VALUES from explicit V2 config"
    metrics = pd.DataFrame([{"stage": "gridmet_bbox", "rows": len(c)}, {"stage": "within_usfs_and_deduplicated", "rows": len(joined)}, {"stage": "rejected_by_landfire", "rows": rejected}, {"stage": "stations", "rows": len(s)}])
    return s, landcover, metrics


def extract_weather(
    variable_files: Mapping[tuple[int, str], str | Path],
    stations: pd.DataFrame,
    start: str,
    end: str,
    variables: Sequence[str] = WEATHER_COLUMNS,
    *,
    include_quarantine: bool = False,
):
    """Port of gridMET nearest-coordinate sampling and one-to-one outer merges."""
    try:
        import xarray as xr
    except ImportError as exc:
        raise RuntimeError("gridMET extraction requires xarray") from exc
    start_ts, end_ts = pd.Timestamp(start), pd.Timestamp(end)
    frames: list[pd.DataFrame] = []
    audit: dict[str, dict[str, str | None]] = {}
    for year in range(start_ts.year, end_ts.year + 1):
        yearly = None
        for var in variables:
            path = variable_files.get((year, var))
            if path is None:
                raise FileNotFoundError(f"No explicit gridMET asset configured for {year}/{var}")
            ds = xr.open_dataset(path)
            try:
                if var in ds.data_vars: da = ds[var]
                elif len(ds.data_vars) == 1: da = ds[next(iter(ds.data_vars))]
                else: raise ValueError(f"Variable {var} absent from {path}")
                rename = {}
                for coord in da.coords:
                    if coord.lower() in ("latitude", "y"): rename[coord] = "lat"
                    elif coord.lower() in ("longitude", "x"): rename[coord] = "lon"
                if rename: da = da.rename(rename)
                if "lat" not in da.coords or "lon" not in da.coords or not ({"day", "time"} & set(da.dims)):
                    raise ValueError(f"Daily gridMET coordinates/dimension missing: {path}")
                sampled = da.sel(lat=xr.DataArray(stations.latitude.to_numpy(), dims="station"), lon=xr.DataArray(stations.longitude.to_numpy(), dims="station"), method="nearest").assign_coords(station=xr.DataArray(stations.station_id.to_numpy(), dims="station"))
                time_name = "day" if "day" in da.dims else "time"
                frame = sampled.to_dataframe(name=var).reset_index()
                if time_name not in frame: raise ValueError(f"No {time_name} field in sampled gridMET result")
                frame["date"] = pd.to_datetime(frame[time_name], errors="coerce").dt.normalize()
                frame = frame[frame.date.between(max(start_ts, pd.Timestamp(year, 1, 1)), min(end_ts, pd.Timestamp(year, 12, 31)))][["station", "date", var]].rename(columns={"station":"station_id"})
                if frame.duplicated(["station_id", "date"]).any(): raise ValueError(f"Duplicate station-date in {year}/{var}")
                if var in {"tmmx", "tmmn"}:
                    frame[var], conversion = convert_temperature(frame[var], da.attrs)
                else:
                    conversion = "unchanged; source units retained"
                audit[f"{var}_{year}"] = {"source_units": da.attrs.get("units"), "silver_conversion": conversion}
                yearly = frame if yearly is None else yearly.merge(frame, on=["station_id", "date"], how="outer", validate="one_to_one")
            finally:
                ds.close()
        if yearly is not None: frames.append(yearly)
    if not frames: raise ValueError("No gridMET records extracted")
    combined = pd.concat(frames, ignore_index=True)
    combined["date"] = pd.to_datetime(combined.date, errors="coerce").dt.normalize()
    quality = apply_weather_quality(combined)
    if include_quarantine:
        return quality.data, audit, quality.quarantine
    return quality.data, audit

