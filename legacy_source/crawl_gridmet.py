"""Download gridMET daily NetCDF assets by variable/year; safe to resume."""
from pathlib import Path
import xarray as xr
from .config import BRONZE, GRIDMET_BASE_URL, GRIDMET_VARIABLES, START_DATE, END_DATE
from .common import ensure_dirs, download_file, write_manifest


def validate_netcdf(path: Path, variable: str):
    with xr.open_dataset(path) as ds:
        if not ds.data_vars:
            raise RuntimeError(f"No data variables in {path}")
        if variable not in ds.data_vars and len(ds.data_vars) != 1:
            raise RuntimeError(f"Expected {variable} in {path}; found {list(ds.data_vars)}")
        coords = {c.lower() for c in ds.coords}
        if not ({"lat", "latitude", "y"} & coords and {"lon", "longitude", "x"} & coords):
            raise RuntimeError(f"Missing lat/lon coordinates in {path}: {list(ds.coords)}")


def main():
    ensure_dirs()
    for year in range(int(START_DATE[:4]), int(END_DATE[:4])+1):
        for var in GRIDMET_VARIABLES:
            out = BRONZE / "gridmet" / f"{var}_{year}.nc"
            if out.exists() and out.stat().st_size > 0:
                try:
                    validate_netcdf(out, var)
                    print(f"[SKIP] Valid existing {out.name}")
                    continue
                except Exception as exc:
                    print(f"[REPAIR] Existing {out.name} invalid: {exc}")
                    out.unlink(missing_ok=True)
            url = f"{GRIDMET_BASE_URL}/{var}_{year}.nc"
            print(f"[DOWNLOAD] {url}")
            download_file(url, out, timeout=900)
            validate_netcdf(out, var)
            write_manifest(f"gridmet_{var}_{year}", out, url, {"variable": var, "year": year})
            print(f"[OK] {out.name} ({out.stat().st_size:,} bytes)")
    print("[DONE] gridMET Bronze assets ready")

if __name__ == "__main__":
    main()
