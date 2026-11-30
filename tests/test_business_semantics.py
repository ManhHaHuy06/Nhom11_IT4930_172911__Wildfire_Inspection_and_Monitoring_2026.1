from pathlib import Path
import sys
import pandas as pd
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from wildfire_lakehouse_v2.transformations.silver import WEATHER_COLUMNS,apply_weather_quality,build_fire_station_daily

def test_weather_hard_domain_nulls_measurement_but_preserves_row():
    frame=pd.DataFrame([{**{c:1.0 for c in WEATHER_COLUMNS},'station_id':'a','date':'2024-01-01'},
                        {**{c:2.0 for c in WEATHER_COLUMNS},'station_id':'a','date':'2024-01-02'}])
    frame.loc[0,'pr']=-1
    result=apply_weather_quality(frame)
    assert len(result.data)==2
    assert pd.isna(result.data.loc[0,'pr'])
    assert len(result.quarantine)>=1
    assert result.data.loc[0,'weather_missing_count']>=1

def test_hms_unmatched_retained_in_fact_but_excluded_station_daily():
    observations=pd.DataFrame([
        {'detection_id':'d1','station_id':'a','date':'2024-01-01','frp':4.5},
        {'detection_id':'d2','station_id':None,'date':'2024-01-01','frp':3.0}])
    daily=build_fire_station_daily(observations)
    assert len(observations)==2
    assert len(daily)==1
    assert daily.iloc[0].hms_detection_count==1
    assert daily.iloc[0].hms_total_frp==4.5
