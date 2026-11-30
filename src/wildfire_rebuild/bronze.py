"""Manual Bronze discovery and read-only staging for the proven spatial/netCDF adapter."""
from __future__ import annotations
import json, os, re
from datetime import datetime, timezone
from pathlib import Path
from .storage import client,objects,json_object,SOURCES
VARS=('tmmx','tmmn','pr','rmax','rmin','sph','srad','vs','bi','fm100','fm1000','erc','etr','pet','vpd')

def inventory(start_year:int,end_year:int):
    s3=client(); records=[]
    for prefix in SOURCES:
        for obj in objects(s3,'wildfire-bronze',prefix):
            key=obj['Key']
            if any(segment in key.split('/') for segment in ('legacy_import','mtbs','_temporary','_staging')):
                raise ValueError(f'Legacy/retired prefixes are not allowed: {key}')
            records.append({'key':key,'size':obj['Size'],'etag':obj.get('ETag',''),'last_modified':str(obj.get('LastModified',''))})
    keys={item['key'] for item in records}
    need={f'gridmet/{var}_{year}.nc' for year in range(start_year,end_year+1) for var in VARS}
    for year in range(start_year,end_year+1):
        if not ({f'noaa_hms/noaa_hms_{year}.parquet',f'noaa_hms/hms_fire{year}.zip'} & keys):
            need.add(f'noaa_hms/noaa_hms_{year}.parquet OR hms_fire{year}.zip')
    need.update({'geography/gacc.geojson'})
    missing=sorted(need-keys)
    if not ({'geography/usfs_forests_repaired.geojson','geography/usfs_forests.geojson'} & keys):
        missing.append('geography/usfs_forests[_repaired].geojson')
    if not any(k.startswith('landfire/tree_only/') and k.endswith('.tif') for k in keys) and not any(k.startswith('landfire/raw/') and k.endswith('.zip') for k in keys):
        missing.append('landfire/tree_only/*.tif or landfire/raw/evc2024_<forest_id>.zip')
    if missing:
        raise FileNotFoundError('Bronze incomplete: '+', '.join(missing[:50]))
    if any(x['size'] == 0 for x in records):
        raise ValueError('Zero-byte Bronze objects found')
    run=os.getenv('AIRFLOW_CTX_DAG_RUN_ID','manual').replace('/','_')
    report={'run':run,'created':datetime.now(timezone.utc).isoformat(),'start_year':start_year,'end_year':end_year,
            'objects':records,'object_count':len(records),'total_bytes':sum(x['size'] for x in records)}
    json_object(s3,'wildfire-metadata',f'inventory/bronze/{run}.json',report)
    print(json.dumps({'objects':len(records),'bytes':report['total_bytes'],'missing':0}))
    return report

def stage(path:Path,start_year:int,end_year:int):
    """Stage input files inside Docker shared scratch; no Windows bootstrap and no network crawling."""
    inventory(start_year,end_year)
    s3=client(); dest=path/'data'/'bronze'; dest.mkdir(parents=True,exist_ok=True)
    from .storage import sha
    copied=[]
    for prefix in SOURCES:
        for obj in objects(s3,'wildfire-bronze',prefix):
            key=obj['Key']; target=dest/key
            if '..' in Path(key).parts or not str(target.resolve()).startswith(str(dest.resolve())+os.sep):
                raise ValueError('Unsafe object key: '+key)
            target.parent.mkdir(parents=True,exist_ok=True)
            if target.exists() and target.stat().st_size == obj['Size']:
                copied.append({'key':key,'sha256':sha(target),'bytes':obj['Size']})
                continue
            tmp=target.with_suffix(target.suffix+'.part')
            s3.download_file('wildfire-bronze',key,str(tmp))
            if tmp.stat().st_size != obj['Size']:
                raise IOError('Download size mismatch '+key)
            tmp.replace(target)
            copied.append({'key':key,'sha256':sha(target),'bytes':obj['Size']})
    json_object(s3,'wildfire-metadata','manifests/bronze_staged.json',{'files':copied})
    return dest
