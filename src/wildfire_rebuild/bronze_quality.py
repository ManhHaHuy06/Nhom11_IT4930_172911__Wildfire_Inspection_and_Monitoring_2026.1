"""Read-only structural Bronze checks on staged sources; expensive row-level DQ is in Silver."""
from pathlib import Path

def validate(root:Path,start_year:int,end_year:int):
    import pyarrow.parquet as pq
    import xarray as xr
    import geopandas as gpd
    import rasterio
    import zipfile
    from .bronze import VARS
    bronze=root/'data'/'bronze'
    checks=[]
    for name in ('gacc.geojson','usfs_forests_repaired.geojson'):
        path=bronze/'geography'/name
        if name.startswith('usfs') and not path.exists():path=bronze/'geography'/'usfs_forests.geojson'
        gdf=gpd.read_file(path)
        if gdf.empty or gdf.crs is None:raise ValueError(f'GeoJSON empty or CRS missing: {path}')
        checks.append(str(path.relative_to(bronze)))
    for year in range(start_year,end_year+1):
        path=bronze/'noaa_hms'/f'noaa_hms_{year}.parquet'
        pf=pq.ParquetFile(path)
        req={'date','datetime_utc','latitude','longitude','frp','source_year'}
        if req-set(pf.schema_arrow.names):raise ValueError(f'HMS schema mismatch: {path}')
        if pf.metadata.num_rows==0:raise ValueError(f'HMS empty: {path}')
        checks.append(str(path.relative_to(bronze)))
        for var in VARS:
            path=bronze/'gridmet'/f'{var}_{year}.nc'
            with xr.open_dataset(path) as ds:
                if var not in ds.data_vars and len(ds.data_vars)!=1:
                    raise ValueError(f'gridMET variable mismatch: {path}: {list(ds.data_vars)}')
                if not any(n in ds.coords or n in ds.dims for n in ('lat','latitude')):
                    raise ValueError('gridMET latitude coordinate absent: '+str(path))
                if not any(n in ds.coords or n in ds.dims for n in ('lon','longitude')):
                    raise ValueError('gridMET longitude coordinate absent: '+str(path))
            checks.append(str(path.relative_to(bronze)))
    raster_files=list((bronze/'landfire'/'tree_only').glob('*.tif'))
    raw_files=list((bronze/'landfire'/'raw').glob('*.zip'))
    if not raster_files and not raw_files:raise ValueError('LANDFIRE input missing')
    for path in raster_files:
        with rasterio.open(path) as tif:
            if tif.crs is None or tif.count<1:raise ValueError(f'Invalid LANDFIRE raster: {path}')
    for path in raw_files:
        with zipfile.ZipFile(path) as z:
            if not any(x.lower().endswith(('.tif','.tiff')) for x in z.namelist()):
                raise ValueError(f'LANDFIRE ZIP lacks GeoTIFF: {path}')
    return {'validated_files':len(checks)+len(raster_files)+len(raw_files), 'years':[start_year,end_year]}
