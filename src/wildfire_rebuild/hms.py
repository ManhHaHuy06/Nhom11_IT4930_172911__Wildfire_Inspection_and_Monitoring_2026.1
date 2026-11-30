"""Offline NOAA HMS normalization for manually uploaded annual archive ZIPs."""
from pathlib import Path

def normalize(root:Path,start_year:int,end_year:int):
    import pandas as pd
    from legacy_source.crawl_noaa_hms import _read_hms_archive
    folder=root/'data'/'bronze'/'noaa_hms'
    converted=[]
    for year in range(start_year,end_year+1):
        result=folder/f'noaa_hms_{year}.parquet'
        if result.exists():continue
        archive=folder/f'hms_fire{year}.zip'
        if not archive.exists():
            raise FileNotFoundError(f'Missing HMS normalized Parquet or original bundle: {result} / {archive}')
        frame=_read_hms_archive(archive,year)
        if frame.empty:raise RuntimeError(f'Empty HMS normalized from {archive}')
        frame.to_parquet(result,index=False)
        converted.append({'year':year,'rows':len(frame),'source':archive.name})
    return {'normalized_in_scratch_only':converted}
