"""Prepare USFS forest and GACC boundaries in Bronze.

Existing repaired USFS GeoJSON is preserved and preferred. If absent, the
official USFS administrative-forest Shapefile ZIP is downloaded and repaired.
GACC is downloaded from the configured ArcGIS FeatureServer layer.
"""
import os
os.environ.setdefault("OGR_GEOJSON_MAX_OBJ_SIZE", "0")
import json
import time
import tempfile
import zipfile
from pathlib import Path

import geopandas as gpd
import requests
from shapely import make_valid

from .config import (BRONZE, FOREST_ARCGIS_URL, GACC_ARCGIS_URL, USFS_OFFICIAL_ZIP_URL,
                     USFS_RAW, USFS_REPAIRED, GACC_FILE, MIN_LAT, MAX_LAT, MIN_LON, MAX_LON)
from .common import SESSION, ensure_dirs, download_file, get_json, write_manifest


def _arcgis_features(layer_url: str) -> gpd.GeoDataFrame:
    meta = get_json(layer_url, params={"f": "json"})
    oid = meta.get("objectIdField") or meta.get("objectIdFieldName")
    if not oid:
        oid = next((f["name"] for f in meta.get("fields", []) if f.get("type") == "esriFieldTypeOID"), None)
    if not oid:
        raise RuntimeError(f"Cannot determine ObjectID field from {layer_url}")
    ids_data = get_json(layer_url + "/query", params={"where": "1=1", "returnIdsOnly": "true", "f": "json"})
    ids = sorted(ids_data.get("objectIds") or [])
    if not ids:
        raise RuntimeError(f"No ObjectIDs returned by {layer_url}")
    features = {}
    for i in range(0, len(ids), 50):
        batch = ids[i:i+50]
        params = {"objectIds": ",".join(map(str, batch)), "outFields": "*", "returnGeometry": "true", "outSR": "4326", "f": "geojson"}
        try:
            payload = get_json(layer_url + "/query", params=params)
            for feat in payload.get("features", []):
                props = feat.get("properties", {})
                key = props.get(oid) or props.get(oid.upper()) or props.get(oid.lower())
                if key is None:
                    key = len(features)
                features[str(key)] = feat
        except Exception as exc:
            # Split failed batches to isolate individual problematic features.
            if len(batch) == 1:
                print(f"[WARN] Skip ArcGIS ObjectID {batch[0]}: {exc}")
                continue
            mid = len(batch)//2
            for sub in (batch[:mid], batch[mid:]):
                try:
                    payload = get_json(layer_url + "/query", params={"objectIds": ",".join(map(str, sub)), "outFields": "*", "returnGeometry": "true", "outSR": "4326", "f": "geojson"})
                    for feat in payload.get("features", []):
                        props = feat.get("properties", {})
                        key = props.get(oid) or props.get(oid.upper()) or props.get(oid.lower()) or len(features)
                        features[str(key)] = feat
                except Exception as sub_exc:
                    print(f"[WARN] ArcGIS sub-batch {sub[0]}..{sub[-1]} failed: {sub_exc}")
        print(f"[PROGRESS] {layer_url}: {min(i+len(batch),len(ids))}/{len(ids)}; received={len(features)}")
        time.sleep(0.2)
    if not features:
        raise RuntimeError(f"No features downloaded from {layer_url}")
    gdf = gpd.GeoDataFrame.from_features(list(features.values()), crs="EPSG:4326")
    return gdf


def _download_usfs_official():
    zip_path = BRONZE / "geography" / "usfs_administrative_forest_official.zip"
    if not zip_path.exists():
        print("[DOWNLOAD] Official USFS administrative forest shapefile")
        download_file(USFS_OFFICIAL_ZIP_URL, zip_path, timeout=900, expected_suffix=".zip")
        write_manifest("usfs_official_shapefile", zip_path, USFS_OFFICIAL_ZIP_URL)
    with tempfile.TemporaryDirectory(prefix="usfs_") as tmp:
        with zipfile.ZipFile(zip_path) as zf:
            bad = zf.testzip()
            if bad:
                raise RuntimeError(f"USFS ZIP corrupt member: {bad}")
            zf.extractall(tmp)
        shp_files = list(Path(tmp).rglob("*.shp"))
        if not shp_files:
            raise RuntimeError("Official USFS ZIP contains no .shp file")
        gdf = gpd.read_file(shp_files[0])
    if gdf.crs is None:
        raise ValueError("USFS shapefile has no CRS")
    gdf = gdf.to_crs("EPSG:4326")
    gdf["geometry"] = gdf.geometry.apply(lambda g: make_valid(g) if g is not None and not g.is_valid else g)
    gdf = gdf[gdf.geometry.notna() & ~gdf.geometry.is_empty].copy()
    gdf.to_file(USFS_REPAIRED, driver="GeoJSON")
    print(f"[OK] USFS repaired features: {len(gdf)} -> {USFS_REPAIRED}")


def main():
    ensure_dirs()
    # Do not overwrite the user's already repaired 112-feature layer.
    if USFS_REPAIRED.exists() and USFS_REPAIRED.stat().st_size > 0:
        print(f"[SKIP] Existing repaired USFS layer preserved: {USFS_REPAIRED}")
    elif USFS_RAW.exists() and USFS_RAW.stat().st_size > 0:
        print(f"[INFO] Reusing existing USFS raw layer: {USFS_RAW}")
        gdf = gpd.read_file(USFS_RAW)
        if gdf.crs is None:
            raise ValueError("Existing USFS raw GeoJSON has no CRS")
        gdf = gdf.to_crs("EPSG:4326")
        gdf["geometry"] = gdf.geometry.apply(lambda g: make_valid(g) if g is not None and not g.is_valid else g)
        gdf = gdf[gdf.geometry.notna() & ~gdf.geometry.is_empty].copy()
        gdf.to_file(USFS_REPAIRED, driver="GeoJSON")
    else:
        _download_usfs_official()

    if GACC_FILE.exists() and GACC_FILE.stat().st_size > 0:
        print(f"[SKIP] Existing GACC layer preserved: {GACC_FILE}")
    else:
        print("[DOWNLOAD] GACC boundaries")
        gacc = _arcgis_features(GACC_ARCGIS_URL)
        if gacc.crs is None:
            raise ValueError("GACC layer has no CRS")
        gacc = gacc.to_crs("EPSG:4326")
        gacc.to_file(GACC_FILE, driver="GeoJSON")
        write_manifest("gacc_boundaries", GACC_FILE, GACC_ARCGIS_URL, {"features": len(gacc)})
        print(f"[OK] GACC features: {len(gacc)}")

    # Verify canonical USFS layer after preparation.
    check = gpd.read_file(USFS_REPAIRED)
    if check.crs is None or len(check) == 0:
        raise RuntimeError("Canonical USFS repaired layer is empty or missing CRS")
    invalid = int((~check.geometry.is_valid).sum())
    if invalid:
        raise RuntimeError(f"USFS repaired layer still has {invalid} invalid geometries")
    print(f"[DONE] Geography ready: USFS={len(check)}; invalid={invalid}; GACC={GACC_FILE.exists()}")

if __name__ == "__main__":
    main()
