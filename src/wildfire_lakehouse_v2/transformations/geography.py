"""USFS/GACC geometry normalization ported from src/build_silver.py."""
from __future__ import annotations

import hashlib
import pandas as pd

from .spatial import _geo


def _hash(*values, length=16):
    text="|".join("" if pd.isna(v) else str(v) for v in values)
    return hashlib.sha1(text.encode("utf-8")).hexdigest()[:length].upper()


def _prepare(gdf, bounds, source_name):
    gpd=_geo()
    from shapely.geometry import box
    if gdf.crs is None: raise ValueError(f"{source_name}: CRS is missing")
    out=gdf.copy()
    null_empty=out.geometry.isna() | out.geometry.is_empty
    invalid=(~null_empty) & (~out.geometry.is_valid)
    if invalid.any():
        try:
            from shapely import make_valid
            out.loc[invalid,"geometry"]=out.loc[invalid,"geometry"].map(make_valid)
        except Exception:
            out.loc[invalid,"geometry"]=out.loc[invalid,"geometry"].buffer(0)
    bad=out.geometry.isna() | out.geometry.is_empty | (~out.geometry.is_valid)
    quarantine=pd.DataFrame(out.loc[bad].drop(columns="geometry")).copy()
    if len(quarantine): quarantine["invalid_reason"]="null_empty_or_invalid_geometry_after_repair"
    out=out.loc[~bad].to_crs("EPSG:4326")
    min_lon,max_lon,min_lat,max_lat=bounds
    conus=box(min_lon,min_lat,max_lon,max_lat)
    out=out[out.geometry.intersects(conus)].copy()
    out["geometry"]=out.geometry.intersection(conus)
    out=out[out.geometry.notna() & ~out.geometry.is_empty].copy()
    return out,quarantine


def _repair_dissolved(frame):
    invalid=(frame.geometry.notna() & ~frame.geometry.is_empty & ~frame.geometry.is_valid)
    if invalid.any():
        try:
            from shapely import make_valid
            frame.loc[invalid,"geometry"]=frame.loc[invalid,"geometry"].map(make_valid)
        except Exception:
            frame.loc[invalid,"geometry"]=frame.loc[invalid,"geometry"].buffer(0)
    bad=frame.geometry.isna() | frame.geometry.is_empty | ~frame.geometry.is_valid
    q=pd.DataFrame(frame.loc[bad].drop(columns="geometry")).copy()
    if len(q): q["invalid_reason"]="null_empty_or_invalid_geometry_after_repair"
    return frame.loc[~bad].copy(),q


def transform_usfs(source, bounds):
    """Return dissolved forests and non-geometric invalid-ID quarantine."""
    gpd=_geo()
    forests,geometry_quarantine=_prepare(source,bounds,"usfs")
    lookup={str(c).lower():c for c in forests.columns}
    id_col=next((lookup[k.lower()] for k in ("ADMINFORESTID","adminforestid","forest_id","OBJECTID","FORESTNAME","FORESTNUMB","FORESTORGC") if k.lower() in lookup),None)
    name_col=next((lookup[k.lower()] for k in ("FORESTNAME","forestname","forest_name","NAME") if k.lower() in lookup),None)
    if id_col is None: raise ValueError(f"Cannot identify USFS forest ID field: {list(forests.columns)}")
    if name_col is None: name_col=id_col
    forests["forest_id"]=forests[id_col].astype("string").str.strip()
    forests["forest_name"]=forests[name_col].astype("string").str.strip()
    missing=forests.forest_id.isna() | forests.forest_id.eq("")
    q=pd.DataFrame(forests.loc[missing].drop(columns="geometry")).copy()
    if len(q): q["invalid_reason"]="missing_forest_id"
    forests=forests.loc[~missing,["forest_id","forest_name","geometry"]].dissolve(by="forest_id",as_index=False,aggfunc={"forest_name":"first"})
    forests,q2=_repair_dissolved(forests)
    forests=forests.sort_values("forest_id").reset_index(drop=True)
    if forests.forest_id.duplicated().any(): raise ValueError("USFS dimension contains duplicate forest IDs")
    return forests, pd.concat([geometry_quarantine,q,q2],ignore_index=True,sort=False)


def transform_gacc(source, bounds):
    """Return dissolved GACC polygons; missing optional layer is represented by None input."""
    if source is None: return None,pd.DataFrame()
    gpd=_geo()
    gacc,quarantine=_prepare(source,bounds,"gacc")
    lookup={str(c).lower():c for c in gacc.columns}
    id_col=next((lookup[k.lower()] for k in ("GACC_ID","GACCID","OBJECTID","ID","GACC") if k.lower() in lookup),None)
    name_col=next((lookup[k.lower()] for k in ("GACC_NAME","GACCNAME","NAME","GACC") if k.lower() in lookup),None)
    gacc["gacc_name"]=gacc[name_col].astype("string").str.strip() if name_col else "UNKNOWN"
    if id_col:
        gacc["gacc_id"]=gacc[id_col].astype("string").str.strip()
    else:
        gacc["gacc_id"]=gacc.apply(lambda r:"GACC_"+_hash(r.gacc_name,r.geometry.wkb_hex),axis=1)
    missing=gacc.gacc_id.isna() | gacc.gacc_id.eq("")
    gacc.loc[missing,"gacc_id"]=gacc.loc[missing].apply(lambda r:"GACC_"+_hash(r.gacc_name,r.geometry.wkb_hex),axis=1)
    gacc=gacc[["gacc_id","gacc_name","geometry"]].dissolve(by="gacc_id",as_index=False,aggfunc={"gacc_name":"first"})
    gacc,q2=_repair_dissolved(gacc)
    gacc=gacc.sort_values("gacc_id").reset_index(drop=True)
    if gacc.gacc_id.duplicated().any(): raise ValueError("GACC dimension contains duplicate gacc_id values")
    return gacc,pd.concat([quarantine,q2],ignore_index=True,sort=False)

