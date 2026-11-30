"""Download and normalize NOAA HMS annual fire-point bundles (2023-2024).

NOAA HMS points are satellite hotspot/active-fire detections, not a complete
fire inventory. No detection must never be interpreted as confirmed no-fire.
"""
from pathlib import Path
import re
import zipfile
import tempfile
import pandas as pd
import geopandas as gpd

from .config import BRONZE, NOAA_HMS_DIR, NOAA_HMS_BASE_URL, START_DATE, END_DATE, MIN_LAT, MAX_LAT, MIN_LON, MAX_LON
from .common import ensure_dirs, download_file, safe_extract_zip, write_manifest

DATE_ALIASES = ["date", "acq_date", "obs_date", "observation_date", "fire_date", "datetime", "timestamp", "day"]
TIME_ALIASES = ["time", "acq_time", "obs_time", "observation_time", "utc_time"]
LAT_ALIASES = ["latitude", "lat", "y"]
LON_ALIASES = ["longitude", "lon", "long", "x"]


def _find_col(columns, aliases):
    lookup = {str(c).lower(): c for c in columns}
    for name in aliases:
        if name in lookup:
            return lookup[name]
    return None



def _normalize_frame(frame: gpd.GeoDataFrame, year: int) -> pd.DataFrame:
    """
    Normalize NOAA HMS annual fire-point Shapefile.

    NOAA HMS fields:
        Lon, Lat, YearDay, Time, Satellite, Method,
        Ecosystem, FRP, geometry

    YearDay format:
        YYYYDDD (year + day of year), e.g. 2023001 = 2023-01-01

    Time format:
        HHMM in UTC, e.g. 1530 = 15:30 UTC
    """

    output_columns = [
        "date",
        "latitude",
        "longitude",
        "source",
        "source_year",
    ]

    if frame.empty:
        return pd.DataFrame(columns=output_columns)

    # ---------------------------------------------------------
    # 1. Validate CRS and normalize coordinates
    # ---------------------------------------------------------
    if frame.crs is None:
        raise ValueError(
            "NOAA HMS shapefile has no CRS; "
            "cannot safely interpret coordinates"
        )

    gdf = frame.to_crs("EPSG:4326").copy()

    # Remove null or empty geometries
    gdf = gdf[
        gdf.geometry.notna()
        & ~gdf.geometry.is_empty
    ].copy()

    if gdf.empty:
        return pd.DataFrame(columns=output_columns)

    # Explode MultiPoint into individual Point records
    if gdf.geometry.geom_type.eq("MultiPoint").any():
        gdf = gdf.explode(index_parts=False).copy()

    # Convert non-Point geometry to representative points
    if not gdf.geometry.geom_type.eq("Point").all():
        gdf["geometry"] = gdf.geometry.representative_point()

    # Extract coordinates from geometry
    gdf["longitude"] = gdf.geometry.x
    gdf["latitude"] = gdf.geometry.y

    # ---------------------------------------------------------
    # 2. Identify NOAA HMS date and time fields
    # ---------------------------------------------------------
    date_col = _find_col(gdf.columns, DATE_ALIASES)
    time_col = _find_col(gdf.columns, TIME_ALIASES)

    # NOAA HMS annual bundles use YearDay = YYYYDDD
    yearday_col = _find_col(gdf.columns, ["yearday"])

    # Prefer YearDay when available because it is the actual
    # date representation in the NOAA HMS annual Shapefile.
    if yearday_col is not None:

        yearday_values = (
            gdf[yearday_col]
            .astype("string")
            .str.strip()
            .str.replace(r"\.0$", "", regex=True)
        )

        valid_yearday = yearday_values.str.fullmatch(
            r"\d{7}",
            na=False
        )

        # Convert YYYYDDD into calendar date
        date_parsed = pd.to_datetime(
            yearday_values.where(valid_yearday),
            format="%Y%j",
            errors="coerce",
            utc=True
        )

        # Verify that the year in YearDay matches the bundle year
        valid_year = date_parsed.dt.year.eq(year)
        date_parsed = date_parsed.where(valid_year)

    elif date_col is not None:

        # Fallback for other NOAA HMS date representations
        date_values = (
            gdf[date_col]
            .astype("string")
            .str.strip()
            .str.replace(r"\.0$", "", regex=True)
        )

        compact = date_values.str.replace(
            r"\D",
            "",
            regex=True
        )

        date_parsed = pd.to_datetime(
            date_values,
            errors="coerce",
            utc=True
        )

        # Handle YYYYMMDD
        compact_mask = (
            date_parsed.isna()
            & compact.str.fullmatch(r"\d{8}", na=False)
        )

        if compact_mask.any():
            date_parsed.loc[compact_mask] = pd.to_datetime(
                compact.loc[compact_mask],
                format="%Y%m%d",
                errors="coerce",
                utc=True
            )

    else:
        raise ValueError(
            "Cannot identify NOAA HMS date field. "
            f"Columns: {list(gdf.columns)}"
        )

    # ---------------------------------------------------------
    # 3. Combine date and observation time (UTC)
    # ---------------------------------------------------------
    if time_col is not None:

        time_values = (
            gdf[time_col]
            .astype("string")
            .str.strip()
            .str.replace(r"\.0$", "", regex=True)
        )

        # Normalize HHMM, e.g. 930 -> 0930
        time_values = time_values.str.zfill(4)

        valid_time = time_values.str.fullmatch(
            r"(?:[01]\d|2[0-3])[0-5]\d",
            na=False
        )

        datetime_text = (
            date_parsed.dt.strftime("%Y%m%d")
            + time_values
        )

        datetime_utc = pd.to_datetime(
            datetime_text.where(
                valid_time & date_parsed.notna()
            ),
            format="%Y%m%d%H%M",
            errors="coerce",
            utc=True
        )

    else:
        datetime_utc = date_parsed

    # Keep UTC datetime and derive daily date
    gdf["datetime_utc"] = datetime_utc
    gdf["date"] = datetime_utc.dt.tz_convert(None).dt.normalize()

    # ---------------------------------------------------------
    # 4. Build normalized output
    # ---------------------------------------------------------
    out = pd.DataFrame({
        "date": gdf["date"],
        "datetime_utc": gdf["datetime_utc"],
        "latitude": pd.to_numeric(
            gdf["latitude"],
            errors="coerce"
        ),
        "longitude": pd.to_numeric(
            gdf["longitude"],
            errors="coerce"
        ),
    })

    # Preserve original NOAA HMS attributes
    attribute_aliases = {
        "frp": ["frp", "fire_radiative_power", "power"],
        "satellite": ["satellite", "sat", "platform"],
        "method": ["method"],
        "ecosystem": ["ecosystem"],
        "confidence": ["confidence", "conf", "brightness_confidence"],
        "instrument": ["instrument", "sensor"],
        "daynight": ["daynight", "day_night", "dn"],
        "fire_id": ["fire_id", "objectid", "id"],
    }

    for target, aliases in attribute_aliases.items():
        col = _find_col(gdf.columns, aliases)

        if col is not None:
            out[target] = gdf[col].values

    # Numeric conversion for FRP
    if "frp" in out.columns:
        out["frp"] = pd.to_numeric(
            out["frp"],
            errors="coerce"
        )

    # Source metadata
    out["source"] = "NOAA_HMS"
    out["source_year"] = year

    # ---------------------------------------------------------
    # 5. Data quality filtering
    # ---------------------------------------------------------
    out = out.dropna(
        subset=["date", "latitude", "longitude"]
    )

    out = out[
        out["latitude"].between(MIN_LAT, MAX_LAT)
        & out["longitude"].between(MIN_LON, MAX_LON)
        & (out["date"].dt.year == year)
    ].copy()

    # Stable clean index
    out = out.reset_index(drop=True)

    return out



def _read_hms_archive(zip_path: Path, year: int) -> pd.DataFrame:
    frames = []
    with tempfile.TemporaryDirectory(prefix=f"hms_{year}_") as tmp:
        safe_extract_zip(zip_path, Path(tmp))
        root = Path(tmp)
        shp_files = list(root.rglob("*.shp"))
        csv_files = list(root.rglob("*.csv"))
        if shp_files:
            for shp in shp_files:
                print(f"[READ] {shp.name}")
                frames.append(_normalize_frame(gpd.read_file(shp), year))
        elif csv_files:
            for csv in csv_files:
                raw = pd.read_csv(csv)
                # Convert CSV to point GDF using explicit coordinate fields.
                lat_col = _find_col(raw.columns, LAT_ALIASES)
                lon_col = _find_col(raw.columns, LON_ALIASES)
                if not lat_col or not lon_col:
                    raise ValueError(f"No lat/lon columns in {csv}")
                gdf = gpd.GeoDataFrame(raw, geometry=gpd.points_from_xy(raw[lon_col], raw[lat_col]), crs="EPSG:4326")
                frames.append(_normalize_frame(gdf, year))
        else:
            raise RuntimeError(f"NOAA HMS ZIP has no shapefile or CSV: {zip_path}")
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True).drop_duplicates().reset_index(drop=True)


def main():
    ensure_dirs()
    NOAA_HMS_DIR.mkdir(parents=True, exist_ok=True)
    all_years = range(pd.Timestamp(START_DATE).year, pd.Timestamp(END_DATE).year + 1)
    for year in all_years:
        zip_path = NOAA_HMS_DIR / f"hms_fire{year}.zip"
        if not zip_path.exists() or zip_path.stat().st_size == 0:
            url = f"{NOAA_HMS_BASE_URL}/hms_fire{year}.zip"
            print(f"[DOWNLOAD] NOAA HMS {year}: {url}")
            download_file(url, zip_path, timeout=1200, expected_suffix=".zip")
            write_manifest(f"noaa_hms_{year}_archive", zip_path, url, {"year": year})
        else:
            print(f"[SKIP] Existing NOAA HMS archive: {zip_path.name}")
        parquet = NOAA_HMS_DIR / f"noaa_hms_{year}.parquet"
        if parquet.exists() and parquet.stat().st_size > 0:
            try:
                chk = pd.read_parquet(parquet)
                if {"date", "latitude", "longitude"}.issubset(chk.columns):
                    print(f"[SKIP] Existing normalized HMS: {parquet.name} ({len(chk):,} rows)")
                    continue
            except Exception:
                pass
        frame = _read_hms_archive(zip_path, year)
        if frame.empty:
            raise RuntimeError(f"NOAA HMS {year} normalized to zero records")
        tmp = parquet.with_suffix(".parquet.tmp")
        frame.to_parquet(tmp, index=False)
        tmp.replace(parquet)
        write_manifest(f"noaa_hms_{year}_normalized", parquet, str(zip_path), {"year": year, "rows": len(frame)})
        print(f"[OK] {parquet.name}: {len(frame):,} detections")
    print("[DONE] NOAA HMS Bronze assets ready")

if __name__ == "__main__":
    main()
