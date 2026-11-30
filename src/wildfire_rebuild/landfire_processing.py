"""V3 LANDFIRE processing from manually uploaded Bronze files only."""

import os
os.environ.setdefault("OGR_GEOJSON_MAX_OBJ_SIZE", "0")

import re
import shutil
import zipfile
from pathlib import Path

import geopandas as gpd
import numpy as np
import rasterio
from rasterio.mask import mask
from rasterio.merge import merge
from shapely import make_valid
from shapely.geometry import box


TREE_VALUES = np.arange(110, 200)


def read_forests(bronze: Path):
    source = bronze / "geography" / "usfs_forests_repaired.geojson"

    if not source.is_file():
        raise FileNotFoundError(source)

    gdf = gpd.read_file(source)

    if gdf.crs is None:
        raise ValueError("USFS GeoJSON has no CRS")

    gdf = gdf.to_crs("EPSG:4326")
    gdf = gdf[gdf.geometry.notna() & ~gdf.geometry.is_empty].copy()
    gdf["geometry"] = gdf.geometry.apply(make_valid)

    conus = box(-125.0, 24.0, -66.5, 49.5)
    gdf["geometry"] = gdf.geometry.intersection(conus)
    gdf = gdf[gdf.geometry.notna() & ~gdf.geometry.is_empty].copy()

    name_col = next(
        (c for c in gdf.columns if str(c).lower()
         in {"forestname", "forest_name", "name", "forest_nm"}),
        None
    )

    if name_col is None:
        raise ValueError("Forest name column not found")

    gdf["_forest_name"] = gdf[name_col].astype(str)
    gdf["_forest_id"] = gdf["_forest_name"]

    if gdf["_forest_id"].duplicated().any():
        gdf = gdf.dissolve(
            by="_forest_id",
            as_index=False,
            aggfunc="first"
        )
        gdf["_forest_name"] = gdf["_forest_id"]

    return gdf[
        ["_forest_id", "_forest_name", "geometry"]
    ].reset_index(drop=True)


def extract_one_tif(zip_path: Path, dest: Path):
    dest.mkdir(parents=True, exist_ok=True)
    dest_root = dest.resolve()

    with zipfile.ZipFile(zip_path) as archive:
        for member in archive.infolist():
            if member.is_dir():
                continue

            name = member.filename.replace("\\", "/")
            relative = Path(name)

            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError(f"Unsafe ZIP member: {name}")

            if relative.suffix.lower() not in {".tif", ".tiff"}:
                continue

            output = (dest / relative).resolve()

            if not output.is_relative_to(dest_root):
                raise ValueError(f"Unsafe ZIP path: {name}")

            output.parent.mkdir(parents=True, exist_ok=True)

            if not output.exists() or output.stat().st_size != member.file_size:
                with archive.open(member) as src, output.open("wb") as dst:
                    shutil.copyfileobj(src, dst)

    tifs = sorted(
        p for p in dest.rglob("*")
        if p.is_file()
        and p.suffix.lower() in {".tif", ".tiff"}
        and p.name.lower() != "lfps_mosaic.tif"
    )

    if not tifs:
        raise RuntimeError(f"No GeoTIFF in {zip_path.name}")

    if len(tifs) == 1:
        return tifs[0]

    datasets = [rasterio.open(p) for p in tifs]

    try:
        crs_set = {str(ds.crs) for ds in datasets}

        if len(crs_set) != 1:
            raise ValueError(f"Inconsistent raster CRS: {crs_set}")

        output = dest / "lfps_mosaic.tif"

        # Write the merged raster directly to disk.
        merge(datasets, dst_path=str(output), method="first")

        return output
    finally:
        for ds in datasets:
            ds.close()



def clip_full_and_tree(src_tif, geom, full_out, tree_out):
    from rasterio.features import geometry_window, geometry_mask
    from rasterio.windows import Window, transform as window_transform
    from shapely.geometry import mapping

    full_out = Path(full_out)
    tree_out = Path(tree_out)
    full_out.parent.mkdir(parents=True, exist_ok=True)
    tree_out.parent.mkdir(parents=True, exist_ok=True)

    with rasterio.open(src_tif) as src:
        if src.crs is None:
            raise ValueError(f"Missing raster CRS: {src_tif}")

        polygon = gpd.GeoSeries(
            [geom], crs="EPSG:4326"
        ).to_crs(src.crs).iloc[0]

        shape = mapping(polygon)
        crop = geometry_window(src, [shape])

        width = int(crop.width)
        height = int(crop.height)

        if width <= 0 or height <= 0:
            raise ValueError("Empty crop window")

        dtype = np.dtype(src.dtypes[0])
        nodata = src.nodata

        if nodata is None:
            nodata = (
                0 if np.issubdtype(dtype, np.unsignedinteger)
                else -9999
            )

        profile = src.profile.copy()
        profile.update(
            driver="GTiff",
            count=1,
            height=height,
            width=width,
            transform=window_transform(crop, src.transform),
            nodata=nodata,
            compress="deflate",
            tiled=True,
            blockxsize=256,
            blockysize=256,
            BIGTIFF="IF_SAFER"
        )

        with rasterio.open(full_out, "w", **profile) as full_dst, \
             rasterio.open(tree_out, "w", **profile) as tree_dst:

            for row in range(0, height, 512):
                for col in range(0, width, 512):
                    h = min(512, height - row)
                    w = min(512, width - col)

                    source_window = Window(
                        int(crop.col_off) + col,
                        int(crop.row_off) + row,
                        w, h
                    )

                    dest_window = Window(col, row, w, h)

                    data = src.read(
                        1,
                        window=source_window,
                        masked=True
                    )

                    inside = geometry_mask(
                        [shape],
                        out_shape=(h, w),
                        transform=window_transform(
                            source_window, src.transform
                        ),
                        invert=True,
                        all_touched=False
                    )

                    valid = (
                        inside
                        & ~np.ma.getmaskarray(data)
                    )

                    band = np.asarray(
                        data.filled(nodata),
                        dtype=dtype
                    )
                    band[~valid] = nodata

                    full_dst.write(
                        band, 1, window=dest_window
                    )
                    full_dst.write_mask(
                        valid.astype("uint8") * 255,
                        window=dest_window
                    )

                    tree_valid = (
                        valid
                        & (band >= 110)
                        & (band <= 199)
                    )

                    tree_data = band.copy()
                    tree_data[~tree_valid] = nodata

                    tree_dst.write(
                        tree_data, 1, window=dest_window
                    )
                    tree_dst.write_mask(
                        tree_valid.astype("uint8") * 255,
                        window=dest_window
                    )

        print(
            f"RASTER DONE: {tree_out.name} "
            f"({width}x{height})",
            flush=True
        )
