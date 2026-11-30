"""Resolve current verified MinIO Gold/Silver objects into container-only DuckDB cache.
No legacy_import JSONL and no Windows upload: source is MinIO current data folders.
"""
from __future__ import annotations
import os,json,hashlib,tempfile
from pathlib import Path
from .storage import client,objects

RELATIONS={
 'system':'serving_v2/gold_system_overview',
 'region_overview':'serving_v2/gold_region_overview',
 'forest_overview':'serving_v2/gold_forest_overview',
 'region_daily':'serving_v2/gold_region_daily',
 'forest_daily':'serving_v2/gold_forest_daily',
 'region_monthly':'serving_v2/gold_region_monthly',
 'station_latest':'serving_v2/gold_station_latest',
 'prediction_region':'serving_v2/gold_prediction_region',
 'prediction_forest':'serving_v2/gold_prediction_forest',
 'prediction_station':'serving_v2/prediction/gold_prediction_station_historical',
 'hms_hotspots':'dashboard/gold_fire_hotspots',
 'station_daily':'integrated/mart_station_daily',
}

def prepare_dashboard_cache():
    import duckdb
    s3=client()
    pointer=json.loads(s3.get_object(Bucket='wildfire-metadata',Key='published/current.json')['Body'].read())
    if pointer.get('status')!='validated':raise RuntimeError('Gold has not been published with passing quality gates')
    root=Path(os.getenv('REBUILD_DASHBOARD_CACHE','/workspace/dashboard_cache'))
    run_id=pointer['run_id']
    destination=root/'snapshots'/run_id
    if (destination/'_READY').exists():return destination
    if destination.exists():
        raise RuntimeError('Existing dashboard cache for published run is incomplete; inspect and repair before retry')
    incoming=root/'incoming'/run_id
    incoming.mkdir(parents=True,exist_ok=True)
    # A full serving dataset is not guaranteed to be one object in Spark output;
    # merge its partitions using DuckDB with strict 2 GB memory cap.
    conn=duckdb.connect(database=':memory:')
    conn.execute("SET memory_limit='2GB'")
    conn.execute('SET threads=3')
    try:
        for label,relation in RELATIONS.items():
            bucket='wildfire-silver' if label=='station_daily' else 'wildfire-gold'
            parts=[o['Key'] for o in objects(s3,bucket,relation+'/') if o['Key'].endswith('.parquet')]
            if not parts:raise FileNotFoundError(f'Missing published Gold table: {relation}')
            source_root=incoming/'parts'/label
            source_root.mkdir(parents=True,exist_ok=True)
            for i,key in enumerate(parts):
                raw=source_root/f'part-{i:05}.parquet'
                if not raw.exists() or raw.stat().st_size==0:
                    s3.download_file(bucket,key,str(raw))
                remote=s3.head_object(Bucket=bucket,Key=key)
                expected=remote.get('Metadata',{}).get('sha256')
                if expected:
                    digest=hashlib.sha256()
                    with raw.open('rb') as stream:
                        for chunk in iter(lambda:stream.read(8*1024*1024),b''):digest.update(chunk)
                    if digest.hexdigest()!=expected:raise RuntimeError('Dashboard source SHA256 mismatch: '+key)
            if label=='station_daily':relative='data/silver/integrated/mart_station_daily.parquet'
            elif label=='hms_hotspots':relative='data/gold/dashboard/gold_fire_hotspots.parquet'
            elif label=='prediction_station':relative='data/gold/serving_v2/prediction/gold_prediction_station_historical.parquet'
            else:relative=f'data/gold/serving_v2/gold_{label}.parquet'
            # Map names with nontrivial legacy names.
            path=incoming/relative
            path.parent.mkdir(parents=True,exist_ok=True)
            source_pattern=str(source_root/'*.parquet').replace("'","''")
            target=str(path).replace("'","''")
            conn.execute(f"COPY (SELECT * FROM read_parquet('{source_pattern}', union_by_name=true)) TO '{target}' (FORMAT PARQUET, COMPRESSION ZSTD)")
        for name in ('region','forest'):
            key=f'dashboard_v2/dim_{name}.geojson'
            destination_geo=incoming/'data'/'silver'/'dashboard_v2'/f'dim_{name}.geojson'
            destination_geo.parent.mkdir(parents=True,exist_ok=True)
            s3.download_file('wildfire-silver',key,str(destination_geo))
        (incoming/'_READY').write_text(run_id)
        destination.parent.mkdir(parents=True,exist_ok=True)
        if not destination.exists():incoming.replace(destination)
    finally:
        conn.close()
    return destination
