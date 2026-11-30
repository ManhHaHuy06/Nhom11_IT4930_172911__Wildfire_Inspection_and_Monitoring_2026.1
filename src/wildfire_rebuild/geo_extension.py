"""Small geometry transforms retained outside Spark; geodesic area via EPSG:5070."""
from pathlib import Path

def build(root: Path):
    import geopandas as gpd
    import pandas as pd
    silver=root/'data'/'silver'
    forest=gpd.read_file(silver/'dimensions'/'dim_forest.geojson').to_crs('EPSG:4326')
    gacc=gpd.read_file(silver/'dimensions'/'dim_gacc.geojson').to_crs('EPSG:4326')
    stations=pd.read_parquet(silver/'dimensions'/'dim_station.parquet')
    for gdf, id_col, name_col in ((forest,'forest_id','forest_name'),(gacc,'gacc_id','gacc_name')):
        if id_col not in gdf or name_col not in gdf:
            raise ValueError(f'Missing {id_col}/{name_col} in geometry')
        if gdf[id_col].duplicated().any(): raise ValueError('Duplicate geometry key: '+id_col)
    points=gpd.GeoDataFrame(stations[['station_id','longitude','latitude']].copy(),
        geometry=gpd.points_from_xy(stations.longitude,stations.latitude),crs='EPSG:4326')
    joined=gpd.sjoin(points,gacc[['gacc_id','gacc_name','geometry']],how='left',predicate='within')
    mapping=(joined.sort_values(['station_id','gacc_id'],na_position='last')
             .drop_duplicates('station_id')[['station_id','gacc_id','gacc_name']])
    if len(mapping)!=len(stations): raise AssertionError('Station/GACC mapping fanout')
    overlay=gpd.overlay(forest.to_crs('EPSG:5070'),gacc.to_crs('EPSG:5070'),how='intersection',keep_geom_type=False)
    overlay=overlay[overlay.geometry.notna() & ~overlay.geometry.is_empty].copy()
    overlay['overlap_area_m2']=overlay.area
    bridge=overlay.loc[overlay.overlap_area_m2>0,['forest_id','gacc_id','overlap_area_m2']]
    bridge=bridge.groupby(['forest_id','gacc_id'],as_index=False).overlap_area_m2.sum()
    base=silver/'dashboard_v2';base.mkdir(parents=True,exist_ok=True)
    mapping.to_parquet(base/'dim_station_region_map.parquet',index=False)
    gacc.to_file(base/'dim_region.geojson',driver='GeoJSON')
    forest.to_file(base/'dim_forest.geojson',driver='GeoJSON')
    bridge.to_parquet(base/'bridge_forest_gacc.parquet',index=False)
    pd.DataFrame(gacc.drop(columns='geometry')).to_parquet(base/'dim_region.parquet',index=False)
    return {'stations':len(mapping),'forest_gacc_pairs':len(bridge)}
