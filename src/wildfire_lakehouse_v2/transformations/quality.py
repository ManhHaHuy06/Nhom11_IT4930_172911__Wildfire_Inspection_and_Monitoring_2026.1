"""Cross-table quality assertions that report without silently changing data."""
from __future__ import annotations


def validate_silver_relations(tables: dict[str, object]) -> dict[str, dict[str, int]]:
    """Validate observed keys/grain; null and unmatched HMS rows remain allowed."""
    report: dict[str, dict[str, int]] = {}
    if "dim_station" in tables:
        d=tables["dim_station"]
        report["dim_station"]={"rows":len(d),"null_station_id":int(d.station_id.isna().sum()),"duplicate_station_id":int(d.station_id.duplicated().sum())}
    if "fact_weather_daily" in tables:
        d=tables["fact_weather_daily"]
        report["fact_weather_daily"]={"rows":len(d),"duplicate_station_date":int(d.duplicated(["station_id","date"]).sum()),"null_station_id":int(d.station_id.isna().sum()),"null_date":int(d.date.isna().sum())}
    if "fact_fire_detection" in tables:
        d=tables["fact_fire_detection"]
        report["fact_fire_detection"]={"rows":len(d),"duplicate_detection_id":int(d.detection_id.duplicated().sum()),"unmatched_station_id":int(d.station_id.isna().sum()),"null_forest_id":int(d.forest_id.isna().sum()),"null_gacc_id":int(d.gacc_id.isna().sum())}
    if "fact_fire_station_daily" in tables:
        d=tables["fact_fire_station_daily"]
        report["fact_fire_station_daily"]={"rows":len(d),"duplicate_station_date":int(d.duplicated(["station_id","date"]).sum())}
    if "fact_landcover_station" in tables:
        d=tables["fact_landcover_station"]
        report["fact_landcover_station"]={"rows":len(d),"duplicate_station_id":int(d.station_id.duplicated().sum())}
    if "mart_station_daily" in tables:
        d=tables["mart_station_daily"]
        report["mart_station_daily"]={"rows":len(d),"duplicate_station_date":int(d.duplicated(["station_id","date"]).sum())}
        if "fact_weather_daily" in tables:
            w=tables["fact_weather_daily"]
            left=set(zip(w.station_id,w.date)); right=set(zip(d.station_id,d.date))
            report["mart_weather_coverage"]={"weather_keys":len(left),"mart_keys":len(right),"weather_keys_missing_from_mart":len(left-right),"mart_keys_without_weather":len(right-left)}
    if "bridge_forest_gacc" in tables:
        d=tables["bridge_forest_gacc"]
        report["bridge_forest_gacc"]={"rows":len(d),"duplicate_forest_gacc_pair":int(d.duplicated(["forest_id","gacc_id"]).sum()),"forest_count":int(d.forest_id.nunique()),"gacc_count":int(d.gacc_id.nunique())}
    return report


def validate_foreign_key(child, child_column: str, parent, parent_column: str):
    """Port legacy orphan handling: null remains, non-null orphan is quarantined/dropped."""
    if child.empty or child_column not in child.columns:
        return child.copy(), child.iloc[0:0].copy()
    valid=set(parent[parent_column].dropna().astype(str))
    orphan_mask=child[child_column].notna() & ~child[child_column].astype(str).isin(valid)
    quarantine=child.loc[orphan_mask].copy()
    if not quarantine.empty: quarantine["invalid_reason"]=f"orphan_foreign_key_{child_column}"
    kept=child.loc[~orphan_mask].copy()
    return kept,quarantine


def build_station_date_quality(stations, weather, start: str, end: str, weather_columns):
    """Port coverage profile: expected daily dates, gaps and per-variable missing counts."""
    import json
    import pandas as pd
    expected=pd.date_range(start,end,freq="D")
    expected_set=set(expected)
    grouped={sid:g for sid,g in weather.groupby("station_id",sort=False)}
    result=[]
    for row in stations.itertuples(index=False):
        group=grouped.get(row.station_id)
        observed=set(pd.DatetimeIndex(pd.to_datetime(group.date).dropna().unique()).normalize()) if group is not None and len(group) else set()
        missing=len(expected_set-observed)
        mask=[d not in observed for d in expected]
        run=best=0
        for value in mask:
            run=run+1 if value else 0; best=max(best,run)
        complete=int(group.weather_complete.sum()) if group is not None and len(group) else 0
        by_variable={c:(int(group[c].isna().sum()) if group is not None and len(group) else len(expected)) for c in weather_columns}
        result.append({"station_id":row.station_id,"forest_id":getattr(row,"forest_id",None),"expected_days":len(expected),"observed_station_days":len(observed),"missing_station_days":missing,"station_day_coverage_pct":round(100*(len(expected)-missing)/len(expected),4),"longest_consecutive_missing_gap_days":best,"complete_weather_days":complete,"missing_by_variable_json":json.dumps(by_variable,ensure_ascii=False),"qc_status":"no_weather" if not observed else ("review" if missing else "complete")})
    return pd.DataFrame(result)

