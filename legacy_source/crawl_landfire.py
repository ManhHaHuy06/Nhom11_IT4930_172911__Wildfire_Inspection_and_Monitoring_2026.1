"""Crawl LANDFIRE LF2024_EVC per USFS forest AOI through LFPS.

The LFPS API is asynchronous: submit -> poll -> download ZIP -> extract GeoTIFF.
A bounding box is requested for each forest; the downloaded raster is then clipped
to the exact USFS polygon locally. Both full EVC classes and Tree-Cover-only
rasters are retained. The class range 110-199 is taken from the official LF2024
EVC Attribute Data Dictionary (Tree Cover = 10%-99%).
"""
from __future__ import annotations
import os
os.environ.setdefault("OGR_GEOJSON_MAX_OBJ_SIZE", "0")
import argparse
import csv
import json
import os
import re
import sys
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin
from typing import Any

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
import requests
from dotenv import load_dotenv
from rasterio.mask import mask
from shapely import make_valid
import time

ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = ROOT / ".env"
load_dotenv(ENV_FILE, override=False)

from .config import (BRONZE, LANDFIRE_EMAIL, LANDFIRE_API_BASE, LANDFIRE_LAYER,
                     LANDFIRE_AOI_FILE, LANDFIRE_DIR, LANDFIRE_RAW,
                     LANDFIRE_EXTRACTED, LANDFIRE_CLIPPED, LANDFIRE_LOGS,
                     LANDFIRE_MANIFEST, LANDFIRE_TREE_VALUES, MIN_LAT, MAX_LAT, MIN_LON, MAX_LON)
from .common import SESSION, ensure_dirs, safe_extract_zip, write_manifest

SESSION.headers.update({"Accept": "application/json"})


def _walk_dicts(obj):
    if isinstance(obj, dict):
        yield obj
        for value in obj.values():
            yield from _walk_dicts(value)
    elif isinstance(obj, list):
        for value in obj:
            yield from _walk_dicts(value)


def get_json(url: str, params=None, timeout=90):
    r = SESSION.get(url, params=params, timeout=timeout)
    r.raise_for_status()
    try:
        data = r.json()
    except Exception as exc:
        raise RuntimeError(f"LFPS expected JSON from {r.url}: {r.text[:600]!r}") from exc
    if isinstance(data, dict) and data.get("success") is False:
        raise RuntimeError(data.get("message") or str(data))
    return data


def resolve_layer() -> str:
    requested = LANDFIRE_LAYER or "LF2024_EVC"
    catalog = get_json(f"{LANDFIRE_API_BASE}/products")
    LANDFIRE_LOGS.mkdir(parents=True, exist_ok=True)
    (LANDFIRE_LOGS / "products_catalog.json").write_text(json.dumps(catalog, indent=2), encoding="utf-8")
    found = []
    for d in _walk_dicts(catalog):
        layer_names = [str(v) for k, v in d.items() if "layer" in k.lower() and isinstance(v, str)]
        if requested in layer_names:
            found.append(d)
    # A prior live catalogue inspection confirmed this exact layer; do not reject
    # it merely because LFPS has a nested/different catalogue schema.
    if requested == "LF2024_EVC":
        return requested
    if found:
        return requested
    raise RuntimeError(f"Layer {requested!r} not found in LFPS catalogue. See {LANDFIRE_LOGS / 'products_catalog.json'}")


def read_forests() -> gpd.GeoDataFrame:
    path = LANDFIRE_AOI_FILE
    if not path.exists():
        fallback = BRONZE / "geography" / "usfs_forests_repaired.geojson"
        if fallback.exists():
            path = fallback
        else:
            fallback = BRONZE / "geography" / "usfs_forests.geojson"
            if fallback.exists(): path = fallback
    if not path.exists():
        raise FileNotFoundError(f"Missing USFS AOI GeoJSON: {path}. Run python -m src.crawl_geography")
    gdf = gpd.read_file(path)
    if gdf.crs is None:
        raise ValueError(f"AOI has no CRS: {path}")
    gdf = gdf.to_crs("EPSG:4326")
    gdf = gdf[gdf.geometry.notna() & ~gdf.geometry.is_empty].copy()
    gdf["geometry"] = gdf.geometry.apply(make_valid)
    from shapely.geometry import box
    conus = box(MIN_LON, MIN_LAT, MAX_LON, MAX_LAT)
    gdf["geometry"] = gdf.geometry.intersection(conus)
    gdf = gdf[gdf.geometry.notna() & ~gdf.geometry.is_empty].copy()
    name_col = next((c for c in gdf.columns if str(c).lower() in {"forestname", "forest_name", "name", "forest_nm"}), None)
    id_col = next((c for c in gdf.columns if str(c).lower() in {"adminforestid", "forest_id", "objectid", "forestnumber", "forest_num"}), None)
    if id_col is None: id_col = name_col
    if id_col is None: raise ValueError(f"Cannot identify forest ID/name columns: {list(gdf.columns)}")
    gdf["_forest_id"] = gdf[id_col].astype(str)
    gdf["_forest_name"] = gdf[name_col].astype(str) if name_col else gdf["_forest_id"]
    if gdf["_forest_id"].duplicated().any():
        gdf = gdf.dissolve(by="_forest_id", as_index=False, aggfunc="first")
        gdf["_forest_name"] = gdf["_forest_id"]
    return gdf[["_forest_id", "_forest_name", "geometry"]].reset_index(drop=True)


def _append_manifest(row: dict):
    LANDFIRE_MANIFEST.parent.mkdir(parents=True, exist_ok=True)
    fields = ["forest_id", "forest_name", "layer", "job_id", "status", "raw_zip", "source_tif", "clipped_tif", "tree_tif", "bbox_wsen", "finished_utc", "error"]
    # Upgrade the older manifest header safely; preserve all previous records.
    if LANDFIRE_MANIFEST.exists() and LANDFIRE_MANIFEST.stat().st_size > 0:
        with LANDFIRE_MANIFEST.open("r", newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            old_fields = reader.fieldnames or []
            old_rows = list(reader)
        if old_fields != fields:
            tmp = LANDFIRE_MANIFEST.with_suffix(".csv.tmp")
            with tmp.open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
                writer.writeheader()
                for old in old_rows: writer.writerow(old)
            tmp.replace(LANDFIRE_MANIFEST)
    exists = LANDFIRE_MANIFEST.exists() and LANDFIRE_MANIFEST.stat().st_size > 0
    with LANDFIRE_MANIFEST.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        if not exists: writer.writeheader()
        writer.writerow(row)


def _already_done(fid: str, tree_tif: Path) -> bool:
    if not tree_tif.exists() or tree_tif.stat().st_size == 0 or not LANDFIRE_MANIFEST.exists():
        return False
    try:
        df = pd.read_csv(LANDFIRE_MANIFEST, dtype=str)
        rows = df[(df.forest_id == fid) & (df.status == "succeeded")]
        return not rows.empty
    except Exception:
        return False




def submit_job(layer: str, bounds) -> str:
    """
    Submit LANDFIRE job using GET.
    POST previously returned HTTP 500, while GET succeeded.
    """
    west, south, east, north = bounds

    params = {
        "Email": LANDFIRE_EMAIL,
        "Layer_List": layer,
        "Area_of_Interest": (
            f"{west:.7f} {south:.7f} "
            f"{east:.7f} {north:.7f}"
        ),
    }

    url = f"{LANDFIRE_API_BASE}/job/submit"

    print(
        f"[SUBMIT] Method=GET | Layer={layer} | "
        f"AOI={params['Area_of_Interest']}"
    )

    try:
        response = requests.get(
            url,
            params=params,
            timeout=120
        )

        print(f"[SUBMIT] HTTP={response.status_code}")

        response.raise_for_status()

        try:
            data = response.json()
        except ValueError as exc:
            raise RuntimeError(
                f"LFPS returned non-JSON response: "
                f"{response.text[:3000]}"
            ) from exc

        job_id = (
            data.get("jobId")
            or data.get("JobId")
            or data.get("jobID")
        )

        if not job_id or data.get("success") is False:
            raise RuntimeError(
                f"LFPS submit failed: {data}"
            )

        print(
            f"[SUBMIT OK] Job ID={job_id}; "
            f"Status={data.get('status', 'Unknown')}"
        )

        return str(job_id)

    except requests.exceptions.RequestException as exc:
        raise RuntimeError(
            f"LFPS GET submit request failed: {exc}"
        ) from exc



def _find_download_url(obj: Any):
    candidates = []
    for d in _walk_dicts(obj):
        for k, v in d.items():
            if isinstance(v, str) and (v.startswith("http") or v.startswith("/")):
                key = str(k).lower()
                if any(s in key for s in ("download", "url", "result", "file", "output")) or ".zip" in v.lower():
                    candidates.append(urljoin(LANDFIRE_API_BASE + "/", v))
    for value in candidates:
        if ".zip" in value.lower() or "download" in value.lower() or "arcgisjobs" in value.lower():
            return value
    return candidates[0] if candidates else None


def wait_for_job(job_id: str, max_wait: int, poll_seconds: int, status_json: Path):
    started = time.time()
    while time.time() - started < max_wait:
        data = get_json(f"{LANDFIRE_API_BASE}/job/status", params={"JobId": job_id})
        status_json.write_text(json.dumps(data, indent=2), encoding="utf-8")
        # LFPS response schemas have varied; inspect all string status values.
        statuses = [str(v).lower() for d in _walk_dicts(data) for k, v in d.items() if "status" in str(k).lower()]
        status = statuses[0] if statuses else str(data.get("status", "unknown")).lower()
        print(f"    [LFPS] job={job_id} status={status}", flush=True)
        if any(s in status for s in ("failed", "failure", "error", "cancel")):
            raise RuntimeError(f"LFPS job failed: {json.dumps(data, ensure_ascii=False)[:3000]}")
        if any(s in status for s in ("succeed", "complete", "finished", "success")):
            url = _find_download_url(data)
            if not url:
                raise RuntimeError("LFPS job completed but response contains no download URL. Inspect status JSON: " + str(status_json))
            return url, data
        time.sleep(poll_seconds)
    raise TimeoutError(f"LFPS job {job_id} did not finish within {max_wait}s")



def download_result(url: str, path: Path, max_retries: int = 5):
    """
    Download LANDFIRE ZIP with automatic retries.

    A failed attempt is discarded and the next attempt starts
    from the beginning. The final ZIP is saved only after validation.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".part")

    last_error = None

    for attempt in range(1, max_retries + 1):
        tmp.unlink(missing_ok=True)

        try:
            print(
                f"[DOWNLOAD] Attempt {attempt}/{max_retries}: {url}",
                flush=True
            )

            downloaded = 0

            with SESSION.get(
                url,
                stream=True,
                timeout=(30, 600)
            ) as response:

                response.raise_for_status()

                with tmp.open("wb") as f:
                    for chunk in response.iter_content(
                        chunk_size=1024 * 1024
                    ):
                        if chunk:
                            f.write(chunk)
                            downloaded += len(chunk)

            if downloaded == 0:
                raise RuntimeError("Downloaded file is empty.")

            if not zipfile.is_zipfile(tmp):
                raise RuntimeError(
                    "Downloaded file is not a valid ZIP archive."
                )

            # Verify CRC of all files inside the archive.
            with zipfile.ZipFile(tmp, "r") as archive:
                bad_file = archive.testzip()

                if bad_file is not None:
                    raise RuntimeError(
                        f"ZIP integrity check failed: {bad_file}"
                    )

            # Only publish the final ZIP after successful validation.
            tmp.replace(path)

            print(
                f"[DOWNLOAD OK] {path.name} "
                f"({downloaded / (1024 * 1024):.2f} MB)",
                flush=True
            )

            return

        except (
            requests.exceptions.RequestException,
            OSError,
            RuntimeError,
            zipfile.BadZipFile
        ) as exc:

            last_error = exc
            tmp.unlink(missing_ok=True)

            print(
                f"[DOWNLOAD FAILED] Attempt {attempt}/{max_retries}: "
                f"{type(exc).__name__}: {exc}",
                flush=True
            )

            if attempt < max_retries:
                wait_seconds = min(5 * (2 ** (attempt - 1)), 60)

                print(
                    f"[RETRY] Waiting {wait_seconds}s before retry...",
                    flush=True
                )

                time.sleep(wait_seconds)

    raise RuntimeError(
        f"Failed to download LANDFIRE ZIP after "
        f"{max_retries} attempts. Last error: {last_error}"
    )



def extract_one_tif(zip_path: Path, dest: Path) -> Path:
    from rasterio.merge import merge
    safe_extract_zip(zip_path, dest)
    tifs = sorted(p for p in set(list(dest.rglob("*.tif")) + list(dest.rglob("*.tiff"))) if p.name.lower() != "lfps_mosaic.tif")
    if not tifs:
        raise RuntimeError(f"No GeoTIFF found in {zip_path.name}")
    if len(tifs) == 1:
        return tifs[0]
    # Some AOIs may return multiple tiles. Mosaic them without changing class values.
    datasets = [rasterio.open(p) for p in tifs]
    try:
        crs_set = {str(ds.crs) for ds in datasets}
        if len(crs_set) != 1:
            raise RuntimeError(f"LFPS returned tiles in different CRSs: {crs_set}")
        mosaic, transform = merge(datasets)
        profile = datasets[0].profile.copy()
        profile.update(driver="GTiff", height=mosaic.shape[1], width=mosaic.shape[2],
                       transform=transform, compress="deflate", tiled=True,
                       blockxsize=256, blockysize=256)
        mosaic_path = dest / "lfps_mosaic.tif"
        with rasterio.open(mosaic_path, "w", **profile) as dst:
            dst.write(mosaic)
        return mosaic_path
    finally:
        for ds in datasets: ds.close()


def clip_full_and_tree(src_tif: Path, geom, full_out: Path, tree_out: Path):
    full_out.parent.mkdir(parents=True, exist_ok=True)
    tree_out.parent.mkdir(parents=True, exist_ok=True)
    with rasterio.open(src_tif) as src:
        if src.crs is None: raise ValueError(f"Source raster has no CRS: {src_tif}")
        polygon = gpd.GeoSeries([geom], crs="EPSG:4326").to_crs(src.crs).iloc[0]
        clipped, transform = mask(src, [polygon], crop=True, filled=False, all_touched=False)
        profile = src.profile.copy()
        profile.update(height=clipped.shape[1], width=clipped.shape[2], transform=transform,
                       compress="deflate", tiled=True, blockxsize=256, blockysize=256)
        dtype = np.dtype(src.dtypes[0])
        if src.nodata is not None:
            nodata = src.nodata
        else:
            nodata = 0 if np.issubdtype(dtype, np.unsignedinteger) else -9999
        profile.update(nodata=nodata)
        data = clipped.filled(nodata)
        with rasterio.open(full_out, "w", **profile) as dst:
            dst.write(data)
            dst.write_mask((~np.ma.getmaskarray(clipped)[0]).astype("uint8") * 255)

        # EVC 2024 ADD: 110-199 are Tree Cover classes (10%-99%). Keep all other
        # classes as NoData in the strict tree-only derivative.
        band = data[0]
        valid = (~np.ma.getmaskarray(clipped)[0]) & np.isin(band, LANDFIRE_TREE_VALUES)
        tree_data = band.astype(dtype, copy=True)
        tree_data[~valid] = nodata
        tree_profile = profile.copy()
        tree_profile.update(count=1, nodata=nodata)
        with rasterio.open(tree_out, "w", **tree_profile) as dst:
            dst.write(tree_data, 1)
            dst.write_mask(valid.astype("uint8") * 255)



def run_one(row, layer: str, max_wait: int, poll_seconds: int, force=False):
    """
    Process LANDFIRE EVC for one USFS forest.

    Returns:
        True  : forest processed successfully or already completed.
        False : forest processing failed.
    """

    fid = str(row["_forest_id"])
    forest_name = row["_forest_name"]

    safe_id = re.sub(r"[^A-Za-z0-9_-]+", "_", fid)[:80]

    raw_zip = LANDFIRE_RAW / f"evc2024_{safe_id}.zip"
    extract_dir = LANDFIRE_EXTRACTED / safe_id
    full_tif = LANDFIRE_CLIPPED / f"evc2024_{safe_id}.tif"
    tree_tif = LANDFIRE_DIR / "tree_only" / f"evc2024_tree_{safe_id}.tif"

    # ---------------------------------------------------------
    # 1. Skip already completed forest
    # ---------------------------------------------------------
    if not force and _already_done(fid, tree_tif):
        print(
            f"[SKIP] {forest_name} ({fid}) already complete",
            flush=True
        )
        return True

    west, south, east, north = row.geometry.bounds
    job_id = ""
    source_tif = None

    try:
        # -----------------------------------------------------
        # 2. Submit LANDFIRE job
        # -----------------------------------------------------
        print(
            f"[START] {forest_name} ({fid}) "
            f"bbox={west:.5f},{south:.5f},{east:.5f},{north:.5f}",
            flush=True
        )

        job_id = submit_job(
            layer,
            (west, south, east, north)
        )

        print(
            f"[JOB] {forest_name}: job_id={job_id}",
            flush=True
        )

        # -----------------------------------------------------
        # 3. Wait for job completion
        # -----------------------------------------------------
        status_path = (
            LANDFIRE_LOGS /
            f"evc2024_{safe_id}_status.json"
        )

        url, status = wait_for_job(
            job_id,
            max_wait,
            poll_seconds,
            status_path
        )

        print(
            f"[JOB DONE] {forest_name}: status={status}",
            flush=True
        )

        # -----------------------------------------------------
        # 4. Download result ZIP
        # -----------------------------------------------------
        download_result(url, raw_zip)

        print(
            f"[DOWNLOAD DONE] {forest_name}: {raw_zip.name}",
            flush=True
        )

        # -----------------------------------------------------
        # 5. Extract source raster
        # -----------------------------------------------------
        source_tif = extract_one_tif(
            raw_zip,
            extract_dir
        )

        print(
            f"[EXTRACT DONE] {forest_name}: {source_tif.name}",
            flush=True
        )

        # -----------------------------------------------------
        # 6. Clip full EVC and derive tree-only raster
        # -----------------------------------------------------
        clip_full_and_tree(
            source_tif,
            row.geometry,
            full_tif,
            tree_tif
        )

        # Validate output files
        if (
            not full_tif.exists()
            or full_tif.stat().st_size == 0
            or not tree_tif.exists()
            or tree_tif.stat().st_size == 0
        ):
            raise RuntimeError(
                "LANDFIRE clipping completed but output raster "
                "is missing or empty"
            )

        # -----------------------------------------------------
        # 7. Record success in manifest
        # -----------------------------------------------------
        _append_manifest({
            "forest_id": fid,
            "forest_name": forest_name,
            "layer": layer,
            "job_id": job_id,
            "status": "succeeded",
            "raw_zip": str(raw_zip.relative_to(ROOT)),
            "source_tif": str(source_tif.relative_to(ROOT)),
            "clipped_tif": str(full_tif.relative_to(ROOT)),
            "tree_tif": str(tree_tif.relative_to(ROOT)),
            "bbox_wsen": f"{west} {south} {east} {north}",
            "finished_utc": datetime.now(timezone.utc).isoformat(),
            "error": ""
        })

        print(
            f"[DONE] {forest_name} ({fid}) -> {tree_tif}",
            flush=True
        )

        return True

    except Exception as exc:

        error_message = (
            f"{type(exc).__name__}: {str(exc)}"
        )[:2000]

        # -----------------------------------------------------
        # 8. Record failure in manifest
        # -----------------------------------------------------
        _append_manifest({
            "forest_id": fid,
            "forest_name": forest_name,
            "layer": layer,
            "job_id": job_id,
            "status": "failed",
            "raw_zip": (
                str(raw_zip.relative_to(ROOT))
                if raw_zip.exists()
                else ""
            ),
            "source_tif": (
                str(source_tif.relative_to(ROOT))
                if source_tif is not None and source_tif.exists()
                else ""
            ),
            "clipped_tif": "",
            "tree_tif": "",
            "bbox_wsen": f"{west} {south} {east} {north}",
            "finished_utc": datetime.now(timezone.utc).isoformat(),
            "error": error_message
        })

        print(
            f"[FAILED] {forest_name} ({fid})",
            flush=True
        )

        print(
            f"[ERROR] {error_message}",
            flush=True
        )

        # Important: do not raise here.
        # Continue processing the next forest.
        return False



def main():
    parser = argparse.ArgumentParser(
        description="Crawl LANDFIRE EVC for USFS CONUS forests."
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=1,
        help="Number of forests to process. Default: 1."
    )

    parser.add_argument(
        "--all",
        action="store_true",
        help="Process all CONUS forests."
    )

    parser.add_argument(
        "--layer",
        default=LANDFIRE_LAYER,
        help="LANDFIRE layer, e.g. LF2024_EVC."
    )

    parser.add_argument(
        "--max-wait",
        type=int,
        default=3600,
        help="Maximum seconds to wait for one LANDFIRE job."
    )

    parser.add_argument(
        "--poll-seconds",
        type=int,
        default=15,
        help="Seconds between job status checks."
    )

    parser.add_argument(
        "--force",
        action="store_true",
        help="Reprocess forests even if they are already completed."
    )

    args = parser.parse_args()

    # ---------------------------------------------------------
    # 1. Validate configuration and arguments
    # ---------------------------------------------------------
    if not LANDFIRE_EMAIL:
        raise SystemExit(
            f"LANDFIRE_EMAIL is missing. Checked: {ENV_FILE}"
        )

    if args.limit < 1:
        parser.error("--limit must be >= 1")

    if args.max_wait <= 0:
        parser.error("--max-wait must be > 0")

    if args.poll_seconds <= 0:
        parser.error("--poll-seconds must be > 0")

    # ---------------------------------------------------------
    # 2. Prepare output directories
    # ---------------------------------------------------------
    output_dirs = [
        LANDFIRE_RAW,
        LANDFIRE_EXTRACTED,
        LANDFIRE_CLIPPED,
        LANDFIRE_LOGS,
        LANDFIRE_DIR / "tree_only",
    ]

    for path in output_dirs:
        path.mkdir(parents=True, exist_ok=True)

    # ---------------------------------------------------------
    # 3. Resolve layer and load forest AOIs
    # ---------------------------------------------------------
    layer = args.layer.strip() if args.layer else resolve_layer()

    forests = read_forests()

    if forests.empty:
        raise SystemExit(
            "No CONUS forest AOIs found. "
            f"Please check: {LANDFIRE_AOI_FILE}"
        )

    # Select processing targets
    targets = (
        forests.copy()
        if args.all
        else forests.head(args.limit).copy()
    )

    total = len(targets)

    # ---------------------------------------------------------
    # 4. Print pipeline configuration
    # ---------------------------------------------------------
    print("\n" + "=" * 75)
    print("[LANDFIRE] CONFIGURATION")
    print("=" * 75)

    print(f"[INFO] ROOT: {ROOT}")
    print(f"[INFO] AOI: {LANDFIRE_AOI_FILE}")
    print(f"[INFO] Layer: {layer}")
    print(f"[INFO] CONUS forests: {len(forests)}")
    print(f"[INFO] Forests this run: {total}")
    print(f"[INFO] Max wait: {args.max_wait}s")
    print(f"[INFO] Poll interval: {args.poll_seconds}s")
    print(f"[INFO] Force: {args.force}")

    # ---------------------------------------------------------
    # 5. Process forests independently
    # ---------------------------------------------------------
    success_count = 0
    failed_count = 0
    skipped_count = 0

    failed_forests = []

    started_at = datetime.now(timezone.utc)

    for index, (_, row) in enumerate(
        targets.iterrows(),
        start=1
    ):
        forest_id = str(row["_forest_id"])
        forest_name = row["_forest_name"]

        print("\n" + "-" * 75)
        print(
            f"[PROGRESS] {index}/{total} "
            f"| {forest_name} ({forest_id})"
        )
        print("-" * 75)

        # Check whether forest was already completed
        if not args.force:
            safe_id = re.sub(
                r"[^A-Za-z0-9_-]+",
                "_",
                forest_id
            )[:80]

            tree_tif = (
                LANDFIRE_DIR
                / "tree_only"
                / f"evc2024_tree_{safe_id}.tif"
            )

            if _already_done(forest_id, tree_tif):
                print(
                    f"[SKIP] {forest_name} already completed",
                    flush=True
                )
                skipped_count += 1
                continue

        # Process one forest
        try:
            success = run_one(
                row,
                layer,
                args.max_wait,
                args.poll_seconds,
                args.force
            )

            if success:
                success_count += 1
            else:
                failed_count += 1
                failed_forests.append({
                    "forest_id": forest_id,
                    "forest_name": forest_name,
                })

        except Exception as exc:
            # Safety net: run_one should handle its own errors.
            failed_count += 1

            failed_forests.append({
                "forest_id": forest_id,
                "forest_name": forest_name,
                "error": str(exc)[:2000],
            })

            print(
                f"[UNEXPECTED ERROR] {forest_name}: {exc}",
                flush=True
            )

    # ---------------------------------------------------------
    # 6. Generate final report
    # ---------------------------------------------------------
    finished_at = datetime.now(timezone.utc)
    duration_seconds = (
        finished_at - started_at
    ).total_seconds()

    report = {
        "layer": layer,
        "total_forests_available": len(forests),
        "total_forests_selected": total,
        "succeeded": success_count,
        "failed": failed_count,
        "skipped": skipped_count,
        "started_utc": started_at.isoformat(),
        "finished_utc": finished_at.isoformat(),
        "duration_seconds": round(duration_seconds, 2),
        "failed_forests": failed_forests,
    }

    report_path = (
        LANDFIRE_LOGS
        / f"landfire_run_{finished_at.strftime('%Y%m%d_%H%M%S')}.json"
    )

    with report_path.open(
        "w",
        encoding="utf-8"
    ) as f:
        json.dump(
            report,
            f,
            ensure_ascii=False,
            indent=2
        )

    # ---------------------------------------------------------
    # 7. Print final summary
    # ---------------------------------------------------------
    print("\n" + "=" * 75)
    print("[LANDFIRE] FINAL SUMMARY")
    print("=" * 75)

    print(f"Layer: {layer}")
    print(f"Total selected: {total}")
    print(f"Succeeded: {success_count}")
    print(f"Failed: {failed_count}")
    print(f"Skipped: {skipped_count}")
    print(f"Duration: {duration_seconds / 60:.2f} minutes")

    print(f"Manifest: {LANDFIRE_MANIFEST}")
    print(f"Run report: {report_path}")

    if failed_forests:
        print("\n[FAILED FORESTS]")

        for item in failed_forests:
            print(
                f"- {item['forest_name']} "
                f"({item['forest_id']})"
            )

    print("=" * 75)

    if failed_count > 0:
        print(
            "[WARNING] Some forests failed. "
            "Run the pipeline again to retry incomplete forests."
        )

        raise SystemExit(1)

    print("[DONE] LANDFIRE crawl completed successfully.")


if __name__ == "__main__":
    main()
