"""Geospatial Silver rules ported from the existing GeoPandas scripts."""
from __future__ import annotations

import pandas as pd


def _geo():
    try:
        import geopandas as gpd
    except ImportError as exc:
        raise RuntimeError("Spatial transformations require the V2 geopandas extra") from exc
    return gpd


def assign_polygons(points, polygons, id_column: str, name_column: str, row_id: str = "_row_id") -> pd.DataFrame:
    """Left sjoin `within`, sort ID ascending, retain first hit; unmatched stays null."""
    gpd = _geo()
    out = pd.DataFrame(points.drop(columns="geometry")).copy()
    out[id_column] = pd.NA
    out[name_column] = pd.NA
    if polygons is None or polygons.empty or points.empty:
        return out
    if row_id not in points:
        raise ValueError(f"points need stable {row_id} for deterministic legacy tie resolution")
    joined = gpd.sjoin(points, polygons[[id_column, name_column, "geometry"]], how="left", predicate="within")
    joined = joined.sort_values([id_column], na_position="last").drop_duplicates(subset=[row_id], keep="first")
    lookup = joined.set_index(row_id)[[id_column, name_column]]
    out[id_column] = out[row_id].map(lookup[id_column])
    out[name_column] = out[row_id].map(lookup[name_column])
    return out


def assign_hms_spatial(detections: pd.DataFrame, stations: pd.DataFrame, forests, gacc=None) -> pd.DataFrame:
    """HMS `within` attribution + EPSG:5070 nearest station left join capped at 2km."""
    gpd = _geo()
    if forests.crs is None or forests.crs.to_epsg() != 4326:
        raise ValueError("HMS forest attribution requires forest polygons normalized to EPSG:4326")
    if gacc is not None and (gacc.crs is None or gacc.crs.to_epsg() != 4326):
        raise ValueError("HMS GACC attribution requires polygons normalized to EPSG:4326")
    raw = detections.copy().reset_index(drop=True)
    if "_row_id" in raw:
        raise ValueError("reserved _row_id already exists")
    raw["_row_id"] = range(len(raw))
    points = gpd.GeoDataFrame(raw, geometry=gpd.points_from_xy(raw.longitude, raw.latitude), crs="EPSG:4326")
    fj = gpd.sjoin(points, forests[["forest_id", "geometry"]], how="left", predicate="within")
    fj = fj.sort_values("forest_id", na_position="last").loc[lambda x: ~x.index.duplicated(keep="first")]
    points = fj.drop(columns="index_right", errors="ignore")
    points["gacc_id"] = pd.NA
    if gacc is not None and not gacc.empty:
        gj = gpd.sjoin(points, gacc[["gacc_id", "geometry"]].rename(columns={"gacc_id": "_gacc_join_id"}), how="left", predicate="within")
        gj = gj.sort_values("_gacc_join_id", na_position="last").loc[lambda x: ~x.index.duplicated(keep="first")]
        gj["gacc_id"] = gj["_gacc_join_id"]
        points = gj.drop(columns=["index_right", "_gacc_join_id"], errors="ignore")
    station_points = gpd.GeoDataFrame(stations[["station_id", "longitude", "latitude"]].copy(), geometry=gpd.points_from_xy(stations.longitude, stations.latitude), crs="EPSG:4326")
    nearest = gpd.sjoin_nearest(points.to_crs("EPSG:5070"), station_points.to_crs("EPSG:5070")[["station_id", "geometry"]], how="left", max_distance=2000, distance_col="distance_m")
    nearest = nearest.sort_values("distance_m", na_position="last").loc[lambda x: ~x.index.duplicated(keep="first")]
    result = pd.DataFrame(nearest.drop(columns=["geometry", "index_right", "_row_id"], errors="ignore"))
    result["source"] = "NOAA_HMS"
    result["station_match_method"] = "nearest_station_within_2000m"
    result["station_match_status"] = result.station_id.notna().map({True: "matched", False: "unmatched_within_2km"})
    return result


def build_forest_gacc_bridge(forests, gaccs) -> pd.DataFrame:
    """Positive-area polygon intersections in EPSG:5070; preserves many-to-many."""
    gpd = _geo()
    if forests.crs is None or gaccs.crs is None:
        raise ValueError("Both polygon inputs require explicit CRS")
    f = forests.to_crs("EPSG:5070")
    g = gaccs.to_crs("EPSG:5070")
    inter = gpd.overlay(f, g, how="intersection", keep_geom_type=False)
    inter = inter[inter.geometry.notna() & ~inter.geometry.is_empty].copy()
    inter["intersection_area_m2"] = inter.geometry.area
    areas = f.set_index("forest_id").geometry.area.to_dict()
    inter["forest_area_m2"] = inter.forest_id.map(areas)
    inter["forest_area_share"] = inter.intersection_area_m2 / inter.forest_area_m2
    bridge = pd.DataFrame(inter.drop(columns="geometry"))
    bridge = bridge[bridge.intersection_area_m2 > 0].copy()
    bridge["bridge_method"] = "polygon_intersection_epsg5070"
    if bridge.duplicated(["forest_id", "gacc_id"]).any():
        bridge = bridge.groupby(["forest_id", "gacc_id"], as_index=False).agg({"forest_name":"first", "gacc_name":"first", "intersection_area_m2":"sum", "forest_area_m2":"first", "forest_area_share":"sum", "bridge_method":"first"})
    return bridge


def assign_station_gacc(stations: pd.DataFrame, forests: pd.DataFrame, gaccs):
    """Port dashboard extension station mapping; invalid/unmatched retained null."""
    gpd = _geo()
    if gaccs is not None and not gaccs.empty and (gaccs.crs is None or gaccs.crs.to_epsg() != 4326):
        raise ValueError("Station-to-GACC assignment requires GACC polygons normalized to EPSG:4326")
    cols = ["station_id", "forest_id", "latitude", "longitude"]
    if "forest_name" in stations: cols.append("forest_name")
    source = stations[cols].copy()
    if "forest_name" not in source:
        source["forest_name"] = source.forest_id.map(forests.set_index("forest_id").forest_name)
    source["latitude"] = pd.to_numeric(source.latitude, errors="coerce")
    source["longitude"] = pd.to_numeric(source.longitude, errors="coerce")
    valid = source.latitude.between(-90, 90) & source.longitude.between(-180, 180)
    valid = valid.fillna(False)
    good, bad = source[valid].copy(), source[~valid].copy()
    points = gpd.GeoDataFrame(good, geometry=gpd.points_from_xy(good.longitude, good.latitude), crs="EPSG:4326").reset_index(drop=True)
    points["_station_row"] = points.index
    if gaccs is not None and not gaccs.empty:
        joined = gpd.sjoin(points, gaccs[["gacc_id", "gacc_name", "geometry"]], how="left", predicate="within")
        counts = joined.groupby("_station_row").gacc_id.count().reindex(points._station_row).fillna(0).astype("int8")
        chosen = joined.sort_values(["_station_row", "gacc_id"], na_position="last").drop_duplicates("_station_row").set_index("_station_row")
        mapped = points.drop(columns="geometry").set_index("_station_row")
        mapped["gacc_id"] = chosen.gacc_id
        mapped["gacc_name"] = chosen.gacc_name
        mapped["gacc_match_count"] = counts
        mapped = mapped.reset_index(drop=True)
    else:
        mapped = good.copy().reset_index(drop=True)
        mapped["gacc_id"] = None; mapped["gacc_name"] = None; mapped["gacc_match_count"] = 0
    mapped["gacc_assignment_method"] = "point_within_gacc"
    mapped.loc[mapped.gacc_id.isna(), "gacc_assignment_method"] = "unassigned"
    if not bad.empty:
        bad["gacc_id"] = None; bad["gacc_name"] = None; bad["gacc_match_count"] = 0
        bad["gacc_assignment_method"] = "invalid_coordinates"
        mapped = pd.concat([mapped, bad], ignore_index=True)
    if mapped.station_id.duplicated().any():
        raise ValueError("Station-to-GACC map contains duplicated station_id")
    return mapped

