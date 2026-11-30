"""V3 LANDFIRE ETL: manually uploaded ZIPs to derived rasters."""

from pathlib import Path
import re

from .landfire_processing import (
    read_forests,
    extract_one_tif,
    clip_full_and_tree,
)


def prepare(root: Path):
    bronze = root / "data" / "bronze"
    lf = bronze / "landfire"

    forests = read_forests(bronze)

    if len(forests) != 109:
        raise ValueError(
            f"Expected 109 CONUS forest records, got {len(forests)}"
        )

    raw = lf / "raw"
    extracted = lf / "extracted"
    clipped = lf / "clipped"
    tree = lf / "tree_only"

    tree.mkdir(parents=True, exist_ok=True)

    # Validate all inputs before expensive raster processing.
    for _, forest in forests.iterrows():
        fid = str(forest["_forest_id"])
        safe = re.sub(r"[^A-Za-z0-9_-]+", "_", fid)[:80]

        archive = raw / f"evc2024_{safe}.zip"

        if not archive.is_file():
            raise FileNotFoundError(
                f"LANDFIRE ZIP missing for {fid}: {archive}"
            )

    processed = 0
    skipped = 0

    for _, forest in forests.iterrows():
        fid = str(forest["_forest_id"])
        safe = re.sub(r"[^A-Za-z0-9_-]+", "_", fid)[:80]

        archive = raw / f"evc2024_{safe}.zip"
        destination = tree / f"evc2024_tree_{safe}.tif"

        if destination.is_file():
            import rasterio
            with rasterio.open(destination) as ds:
                if ds.crs is not None and ds.count == 1:
                    skipped += 1
                    continue

        print(f"Processing LANDFIRE: {fid}", flush=True)

        source = extract_one_tif(
            archive,
            extracted / safe
        )

        clip_full_and_tree(
            source,
            forest.geometry,
            clipped / f"evc2024_{safe}.tif",
            destination
        )

        processed += 1

    return {
        "expected_forests": len(forests),
        "processed": processed,
        "skipped": skipped,
        "tree_only_directory": str(tree)
    }
