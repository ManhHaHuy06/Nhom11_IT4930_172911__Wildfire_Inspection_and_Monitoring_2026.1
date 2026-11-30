"""DuckDB Silver-to-Gold transformations ported from gold_pipeline.py."""
from __future__ import annotations

from typing import Mapping


WEATHER_COLUMNS = ("tmmx", "tmmn", "pr", "rmax", "rmin", "sph", "srad", "vs", "bi", "fm100", "fm1000", "erc", "etr", "pet", "vpd")


def _duckdb():
    try:
        import duckdb
    except ImportError as exc:
        raise RuntimeError("Gold transformations require DuckDB") from exc
    return duckdb


def _build_gold_pandas(silver: Mapping[str, object], feature_allowlist):
    """Small-data parity backend used when DuckDB is unavailable (principally fixtures)."""
    import numpy as np
    import pandas as pd

    mart = silver["mart_station_daily"].copy()
    det = silver["fact_fire_detection"].copy()
    # Dashboard serving tables are direct translations of the legacy GROUP BYs.
    out = {"gold_fire_hotspots": det[["detection_id", "datetime_utc", "date", "latitude", "longitude", "frp", "station_id", "distance_m", "station_match_method", "station_match_status", "forest_id", "gacc_id", "source", "satellite", "method", "ecosystem", "source_year"]].copy()}
    def agg_detection(keys):
        grp = det.groupby(keys, dropna=True, sort=True)
        rows=[]
        for key, g in grp:
            key = key if isinstance(key, tuple) else (key,)
            matched = g.station_id.notna() & g.station_match_status.fillna("").str.lower().eq("matched")
            row = dict(zip(keys, key))
            row.update(hms_detection_count=len(g), matched_detection_count=int(matched.sum()), unmatched_detection_count=int((~matched).sum()), stations_with_detection=int(g.station_id.nunique(dropna=True)), total_frp=g.frp.sum(min_count=1), mean_frp=g.frp.mean(), max_frp=g.frp.max())
            rows.append(row)
        return pd.DataFrame(rows)
    out["gold_fire_daily"] = agg_detection(["date"])
    def simple_fire(keys, blank_excluded=False):
        rows=[]
        mask = det[keys[-1]].notna()
        if blank_excluded: mask &= det[keys[-1]].astype(str).str.strip().ne("")
        for key, g in det[mask].groupby(keys, dropna=True, sort=True):
            key = key if isinstance(key, tuple) else (key,)
            row=dict(zip(keys,key)); row.update(hms_detection_count=len(g), stations_with_detection=int(g.station_id.nunique(dropna=True)), total_frp=g.frp.sum(min_count=1), mean_frp=g.frp.mean(), max_frp=g.frp.max()); rows.append(row)
        return pd.DataFrame(rows)
    out["gold_fire_forest_daily"] = simple_fire(["date","forest_id"], blank_excluded=True)
    out["gold_fire_gacc_daily"] = simple_fire(["date","gacc_id"])
    daily=[]
    for (date, forest), g in mart.groupby(["date","forest_id"], dropna=False, sort=True):
        r={"date":date,"forest_id":forest,"station_count":len(g)}
        for col, stat in (("tmmx","avg"),("tmmx","max"),("tmmn","avg"),("pr","avg"),("pr","sum"),("rmax","avg"),("rmin","avg"),("vs","avg"),("vpd","avg"),("erc","avg"),("erc","max"),("bi","avg"),("fm100","avg"),("fm1000","avg"),("tree_cover_pct","avg"),("weather_qc_flag_count","avg")):
            vals=g[col]
            name=f"{stat}_{col}"
            r[name]=vals.mean() if stat=="avg" else (vals.max() if stat=="max" else vals.sum(min_count=1))
        r["complete_station_days"]=int(g.weather_complete.fillna(False).sum()); daily.append(r)
    out["gold_weather_forest_daily"]=pd.DataFrame(daily)
    monthly=[]
    mart["_year"]=pd.to_datetime(mart.date).dt.year; mart["_month"]=pd.to_datetime(mart.date).dt.month
    for (year, month, forest), g in mart.groupby(["_year","_month","forest_id"],dropna=False,sort=True):
        r={"year":year,"month":month,"forest_id":forest,"station_day_rows":len(g),"station_count":g.station_id.nunique()}
        for col,stat in (("tmmx","avg"),("tmmx","max"),("pr","avg"),("pr","sum"),("vpd","avg"),("erc","avg"),("erc","max"),("bi","avg")):
            vals=g[col]; r[f"{stat}_{col}"]=vals.mean() if stat=="avg" else (vals.max() if stat=="max" else vals.sum(min_count=1))
        r["hms_detection_count"]=g.hms_detection_count.fillna(0).astype("int64").sum(); r["hms_total_frp"]=g.hms_total_frp.fillna(0).sum(); monthly.append(r)
    out["gold_forest_monthly"]=pd.DataFrame(monthly)

    feature_rows=[]
    for station_id, group in mart.sort_values(["station_id","date"]).groupby("station_id",sort=False):
        group=group.reset_index(drop=True)
        count=pd.to_numeric(group.hms_detection_count,errors="coerce").fillna(0) if "hms_detection_count" in group else pd.Series(0,index=group.index)
        fire=count.gt(0).astype(int)
        fire_dates=pd.to_datetime(group.date).where(fire.eq(1)).ffill()
        for i,row in group.iterrows():
            if i < 6 or len(group)-i-1 < 7: continue
            record={"station_id":station_id,"date":pd.Timestamp(row.date).date(),"forest_id":row.forest_id,"latitude":row.latitude,"longitude":row.longitude,"landfire_value":row.landfire_value,"tree_cover_pct":row.tree_cover_pct,"landfire_year":row.landfire_year,"weather_complete":row.weather_complete,"weather_missing_count":row.weather_missing_count,"weather_qc_flag_count":row.weather_qc_flag_count}
            hist=group.iloc[i-6:i+1]; fut=group.iloc[i+1:i+8]
            for col in WEATHER_COLUMNS:
                vals=pd.to_numeric(group[col],errors="coerce")
                for lag in range(6,0,-1): record[f"{col}_day_{lag}"]=vals.iloc[i-lag]
                record[f"{col}_day_0"]=vals.iloc[i]
                win=vals.iloc[i-6:i+1]
                record.update({f"{col}_mean7":win.mean(),f"{col}_min7":win.min(),f"{col}_max7":win.max(),f"{col}_std7":win.std(ddof=0),f"{col}_last":vals.iloc[i],f"{col}_delta7":vals.iloc[i]-vals.iloc[i-6]})
            month=pd.Timestamp(row.date).month
            record["month_sin"]=np.sin(2*np.pi*month/12.0); record["month_cos"]=np.cos(2*np.pi*month/12.0)
            record["fire_days_7d"]=int(fire.iloc[i-6:i+1].sum()); record["fire_any_7d"]=int(fire.iloc[i-6:i+1].max())
            record["last_fire_date_asof_t"]=fire_dates.iloc[i]
            record["hms_detection_count_at_t"]=count.iloc[i]
            frp=pd.to_numeric(group.hms_total_frp,errors="coerce") if "hms_total_frp" in group else pd.Series(float("nan"),index=group.index)
            record["hms_total_frp_at_t"]=frp.iloc[i] if pd.notna(frp.iloc[i]) else 0
            fc=count.iloc[i+1:i+8]
            record["target_fire_days_7d"]=int(fire.iloc[i+1:i+8].sum())
            record["target_hms_detection_count_7d"]=int(fc.sum())
            record["future_days_available"]=len(fut); record["history_days_available"]=len(hist)
            record["y_fire_next_7d"]=int(fire.iloc[i+1:i+8].max())
            last=fire_dates.iloc[i]
            record["days_since_fire_asof_t"]=(pd.Timestamp(row.date).normalize()-pd.Timestamp(last).normalize()).days if pd.notna(last) else None
            feature_rows.append(record)
    features=pd.DataFrame(feature_rows)
    missing=[c for c in feature_allowlist if c not in features]
    if missing: raise ValueError(f"feature allowlist columns missing from generated feature contract: {missing}")
    out["gold_ml_station_day_features"]=features
    label=features[["station_id","date","forest_id","y_fire_next_7d","target_fire_days_7d","target_hms_detection_count_7d","history_days_available","future_days_available"]].copy()
    label["y_fire_next_7d"]=label.y_fire_next_7d.astype("int32")
    for column in ("target_fire_days_7d","target_hms_detection_count_7d"):
        label[column]=label[column].astype("int64")
    out["gold_ml_label_index"]=label
    out["gold_ml_model_matrix"]=features.loc[:,list(feature_allowlist)].astype("float32")
    return out


def build_gold_frames(silver: Mapping[str, object], feature_allowlist: tuple[str, ...] | list[str]):
    """Return Gold DataFrames from registered in-memory/fixture Silver frames.

    Uses the legacy expressions and grain; does not write any files. `silver`
    must include mart_station_daily and fact_fire_detection. This API deliberately
    requires an explicit allowlist from the versioned training contract.
    """
    if not feature_allowlist or len(feature_allowlist) != 207:
        raise ValueError("Expected the verified ordered 207-feature training allowlist")
    forbidden={"y_fire_next_7d","target_fire_days_7d","target_hms_detection_count_7d","future_days_available","_future_n","history_days_available","_history_n","station_id","date","forest_id"}
    if forbidden.intersection(feature_allowlist):
        raise ValueError(f"feature allowlist contains label/support/identifier columns: {sorted(forbidden.intersection(feature_allowlist))}")
    required = {"mart_station_daily", "fact_fire_detection"}
    if not required.issubset(silver):
        raise ValueError(f"missing Silver relations: {sorted(required - set(silver))}")
    mart_input=silver["mart_station_daily"]
    if mart_input.duplicated(["station_id","date"]).any():
        raise ValueError("mart_station_daily violates station_id + date grain")
    if "detection_id" not in silver["fact_fire_detection"] or silver["fact_fire_detection"].detection_id.duplicated().any():
        raise ValueError("fact_fire_detection requires unique detection_id")
    try:
        duckdb = _duckdb()
    except RuntimeError:
        # Local fixture tests may run without optional DuckDB; no full-data fallback.
        total = sum(len(v) for v in silver.values() if hasattr(v, "__len__"))
        if total > 100_000:
            raise RuntimeError("DuckDB is required for non-fixture Gold processing")
        return _build_gold_pandas(silver, feature_allowlist)
    db = duckdb.connect(":memory:")
    try:
        for name, frame in silver.items():
            if not name.replace("_", "").isalnum():
                raise ValueError("unsafe relation name")
            db.register(name, frame)
        mart, det = "mart_station_daily", "fact_fire_detection"
        sqls = {
            "gold_fire_hotspots": f"""SELECT detection_id, datetime_utc, CAST(date AS DATE) date, latitude, longitude, frp, station_id, distance_m, station_match_method, station_match_status, forest_id, gacc_id, source, satellite, method, ecosystem, source_year FROM {det}""",
            "gold_fire_daily": f"""SELECT CAST(date AS DATE) date, COUNT(*) hms_detection_count, COUNT(*) FILTER (WHERE station_id IS NOT NULL AND lower(coalesce(station_match_status,''))='matched') matched_detection_count, COUNT(*) FILTER (WHERE station_id IS NULL OR lower(coalesce(station_match_status,''))<>'matched') unmatched_detection_count, COUNT(DISTINCT station_id) FILTER (WHERE station_id IS NOT NULL) stations_with_detection, SUM(frp) total_frp, AVG(frp) mean_frp, MAX(frp) max_frp FROM {det} GROUP BY 1 ORDER BY 1""",
            "gold_fire_forest_daily": f"""SELECT CAST(date AS DATE) date, forest_id, COUNT(*) hms_detection_count, COUNT(DISTINCT station_id) FILTER (WHERE station_id IS NOT NULL) stations_with_detection, SUM(frp) total_frp, AVG(frp) mean_frp, MAX(frp) max_frp FROM {det} WHERE forest_id IS NOT NULL AND trim(CAST(forest_id AS VARCHAR))<>'' GROUP BY 1,2 ORDER BY 1,2""",
            "gold_fire_gacc_daily": f"""SELECT CAST(date AS DATE) date, CAST(gacc_id AS VARCHAR) gacc_id, COUNT(*) hms_detection_count, COUNT(DISTINCT station_id) FILTER (WHERE station_id IS NOT NULL) stations_with_detection, SUM(frp) total_frp, AVG(frp) mean_frp, MAX(frp) max_frp FROM {det} WHERE gacc_id IS NOT NULL GROUP BY 1,2 ORDER BY 1,2""",
            "gold_weather_forest_daily": f"""SELECT CAST(date AS DATE) date, forest_id, COUNT(*) station_count, AVG(tmmx) avg_tmmx, MAX(tmmx) max_tmmx, AVG(tmmn) avg_tmmn, AVG(pr) avg_pr, SUM(pr) total_pr, AVG(rmax) avg_rmax, AVG(rmin) avg_rmin, AVG(vs) avg_vs, AVG(vpd) avg_vpd, AVG(erc) avg_erc, MAX(erc) max_erc, AVG(bi) avg_bi, AVG(fm100) avg_fm100, AVG(fm1000) avg_fm1000, AVG(tree_cover_pct) avg_tree_cover_pct, AVG(weather_qc_flag_count) avg_weather_qc_flag_count, COUNT(*) FILTER (WHERE weather_complete) complete_station_days FROM {mart} GROUP BY 1,2 ORDER BY 1,2""",
            "gold_forest_monthly": f"""SELECT year(CAST(date AS DATE)) AS \"year\", month(CAST(date AS DATE)) AS \"month\", forest_id, COUNT(*) station_day_rows, COUNT(DISTINCT station_id) station_count, AVG(tmmx) avg_tmmx, MAX(tmmx) max_tmmx, AVG(pr) avg_pr, SUM(pr) total_pr, AVG(vpd) avg_vpd, AVG(erc) avg_erc, MAX(erc) max_erc, AVG(bi) avg_bi, SUM(coalesce(CAST(hms_detection_count AS BIGINT),0)) hms_detection_count, SUM(coalesce(hms_total_frp,0)) hms_total_frp FROM {mart} GROUP BY 1,2,3 ORDER BY 1,2,3""",
        }
        out = {name: db.execute(sql).df() for name, sql in sqls.items()}
        parts = ["station_id", "CAST(date AS DATE) AS date", "forest_id", "latitude", "longitude", "landfire_value", "tree_cover_pct", "landfire_year", "weather_complete", "weather_missing_count", "weather_qc_flag_count"]
        for col in WEATHER_COLUMNS:
            for lag in range(6, 0, -1): parts.append(f'LAG("{col}", {lag}) OVER (PARTITION BY station_id ORDER BY CAST(date AS DATE)) AS "{col}_day_{lag}"')
            parts.append(f'"{col}" AS "{col}_day_0"')
            frame = f'PARTITION BY station_id ORDER BY CAST(date AS DATE) ROWS BETWEEN 6 PRECEDING AND CURRENT ROW'
            parts += [f'AVG("{col}") OVER ({frame}) AS "{col}_mean7"', f'MIN("{col}") OVER ({frame}) AS "{col}_min7"', f'MAX("{col}") OVER ({frame}) AS "{col}_max7"', f'STDDEV_POP("{col}") OVER ({frame}) AS "{col}_std7"', f'"{col}" AS "{col}_last"', f'("{col}" - LAG("{col}", 6) OVER (PARTITION BY station_id ORDER BY CAST(date AS DATE))) AS "{col}_delta7"']
        parts += ["SIN(2*pi()*MONTH(CAST(date AS DATE))/12.0) AS month_sin", "COS(2*pi()*MONTH(CAST(date AS DATE))/12.0) AS month_cos", "SUM(CASE WHEN coalesce(hms_detection_count,0)>0 THEN 1 ELSE 0 END) OVER (PARTITION BY station_id ORDER BY CAST(date AS DATE) ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) fire_days_7d", "MAX(CASE WHEN coalesce(hms_detection_count,0)>0 THEN 1 ELSE 0 END) OVER (PARTITION BY station_id ORDER BY CAST(date AS DATE) ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) fire_any_7d", "MAX(CASE WHEN coalesce(hms_detection_count,0)>0 THEN CAST(date AS DATE) ELSE NULL END) OVER (PARTITION BY station_id ORDER BY CAST(date AS DATE) ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) last_fire_date_asof_t", "coalesce(hms_detection_count,0) hms_detection_count_at_t", "coalesce(hms_total_frp,0) hms_total_frp_at_t", "SUM(CASE WHEN hms_count_for_label>0 THEN 1 ELSE 0 END) OVER (PARTITION BY station_id ORDER BY CAST(date AS DATE) ROWS BETWEEN 1 FOLLOWING AND 7 FOLLOWING) target_fire_days_7d", "SUM(coalesce(hms_detection_count,0)) OVER (PARTITION BY station_id ORDER BY CAST(date AS DATE) ROWS BETWEEN 1 FOLLOWING AND 7 FOLLOWING) target_hms_detection_count_7d", "COUNT(*) OVER (PARTITION BY station_id ORDER BY CAST(date AS DATE) ROWS BETWEEN 1 FOLLOWING AND 7 FOLLOWING) future_days_available", "COUNT(*) OVER (PARTITION BY station_id ORDER BY CAST(date AS DATE) ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) history_days_available"]
        feature_sql = f"""WITH base AS (SELECT m.*, coalesce(CAST(m.hms_detection_count AS BIGINT),0) hms_count_for_label FROM {mart} m), windowed AS (SELECT {', '.join(parts)}, MAX(CASE WHEN hms_count_for_label>0 THEN 1 ELSE 0 END) OVER (PARTITION BY station_id ORDER BY CAST(date AS DATE) ROWS BETWEEN 1 FOLLOWING AND 7 FOLLOWING) y_fire_next_7d, COUNT(*) OVER (PARTITION BY station_id ORDER BY CAST(date AS DATE) ROWS BETWEEN 1 FOLLOWING AND 7 FOLLOWING) _future_n, COUNT(*) OVER (PARTITION BY station_id ORDER BY CAST(date AS DATE) ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) _history_n FROM base) SELECT *, date_diff('day',last_fire_date_asof_t,date) days_since_fire_asof_t FROM windowed WHERE _history_n=7 AND _future_n=7"""
        feat = db.execute(feature_sql).df()
        missing = [c for c in feature_allowlist if c not in feat.columns]
        if missing:
            raise ValueError(f"feature allowlist columns missing from generated feature contract: {missing}")
        out["gold_ml_station_day_features"] = feat
        label=feat[["station_id", "date", "forest_id", "y_fire_next_7d", "target_fire_days_7d", "target_hms_detection_count_7d", "history_days_available", "future_days_available"]].copy()
        label["y_fire_next_7d"]=label.y_fire_next_7d.astype("int32")
        for column in ("target_fire_days_7d","target_hms_detection_count_7d"):
            label[column]=label[column].astype("int64")
        out["gold_ml_label_index"] = label
        # Same ordered float32 casting used by legacy training script.
        out["gold_ml_model_matrix"] = feat.loc[:, list(feature_allowlist)].astype("float32")
        if list(out["gold_ml_model_matrix"].columns) != list(feature_allowlist):
            raise AssertionError("feature order changed")
        return out
    finally:
        db.close()


def build_serving_frames(relations: Mapping[str, object]):
    """Port `build_gold_serving.py` Gold serving tables; no MTBS path or output."""
    required = {"mart_station_daily", "fact_fire_detection", "dim_date", "dim_region", "dim_forest", "dim_station_region_map", "bridge_forest_gacc"}
    missing = required - set(relations)
    if missing:
        raise ValueError(f"missing serving inputs: {sorted(missing)}")
    if "dim_station_region_map" in relations and relations["dim_station_region_map"].station_id.duplicated().any():
        raise ValueError("dim_station_region_map must have one row per station_id")
    for relation, key in (("dim_date","date"),("dim_region","gacc_id"),("dim_forest","forest_id")):
        if relations[relation][key].duplicated().any():
            raise ValueError(f"{relation}.{key} must be unique to prevent serving row multiplication")
    bridge=relations["bridge_forest_gacc"]
    if bridge.duplicated(["forest_id","gacc_id"]).any():
        raise ValueError("bridge_forest_gacc must be unique by forest_id + gacc_id; many-to-many pair rows remain valid")
    if relations["mart_station_daily"].duplicated(["station_id","date"]).any():
        raise ValueError("mart_station_daily must retain station_id + date grain before Gold serving")
    duckdb = _duckdb()
    db = duckdb.connect(":memory:")
    try:
        for name, frame in relations.items(): db.register(name, frame)
        for c in ("station_id","date","forest_id",*WEATHER_COLUMNS,"weather_complete","weather_qc_flag_count"):
            if c not in relations["mart_station_daily"].columns: raise ValueError(f"mart missing {c}")
        for c in ("date","latitude","longitude","frp","forest_id","gacc_id","station_id"):
            if c not in relations["fact_fire_detection"].columns: raise ValueError(f"detections missing {c}")
        weather_stats = ", ".join(f"AVG(m.{c}) avg_{c}, MIN(m.{c}) min_{c}, MAX(m.{c}) max_{c}" for c in WEATHER_COLUMNS)
        region_weather = f"SELECT sm.gacc_id, CAST(m.date AS DATE) date, COUNT(*) station_day_rows, COUNT(DISTINCT m.station_id) station_count, COUNT(*) FILTER(WHERE coalesce(m.weather_complete,false)) complete_station_days, AVG(m.weather_qc_flag_count) avg_weather_qc_flag_count, {weather_stats} FROM mart_station_daily m JOIN dim_station_region_map sm USING(station_id) WHERE sm.gacc_id IS NOT NULL GROUP BY 1,2"
        region_fire = "SELECT CAST(date AS DATE) date, CAST(gacc_id AS VARCHAR) gacc_id, COUNT(*) hms_detection_count, COUNT(DISTINCT station_id) FILTER(WHERE station_id IS NOT NULL) stations_with_detection, COUNT(*) FILTER(WHERE station_id IS NULL) unmatched_station_detections, COUNT(frp) frp_observed_count, SUM(frp) total_frp, AVG(frp) mean_frp, MAX(frp) max_frp FROM fact_fire_detection WHERE gacc_id IS NOT NULL GROUP BY 1,2"
        region_columns = ", ".join(f"rw.avg_{c}, rw.min_{c}, rw.max_{c}" for c in WEATHER_COLUMNS)
        queries = {}
        queries["gold_region_daily"] = f"""WITH rw AS ({region_weather}), rf AS ({region_fire}), spine AS (SELECT r.gacc_id,r.gacc_name,d.date FROM dim_region r CROSS JOIN (SELECT CAST(date AS DATE) date FROM dim_date) d) SELECT s.gacc_id,s.gacc_name,s.date,coalesce(rw.station_day_rows,0) station_day_rows,coalesce(rw.station_count,0) station_count,coalesce(rw.complete_station_days,0) complete_station_days,rw.avg_weather_qc_flag_count,{region_columns},coalesce(rf.hms_detection_count,0) hms_detection_count,coalesce(rf.stations_with_detection,0) stations_with_detection,coalesce(rf.unmatched_station_detections,0) unmatched_station_detections,coalesce(rf.frp_observed_count,0) frp_observed_count,rf.total_frp,rf.mean_frp,rf.max_frp FROM spine s LEFT JOIN rw ON s.gacc_id=rw.gacc_id AND s.date=rw.date LEFT JOIN rf ON s.gacc_id=rf.gacc_id AND s.date=rf.date ORDER BY s.gacc_id,s.date"""
        forest_weather = f"SELECT m.forest_id,CAST(m.date AS DATE) date,COUNT(*) station_day_rows,COUNT(DISTINCT m.station_id) station_count,COUNT(*) FILTER(WHERE coalesce(m.weather_complete,false)) complete_station_days,AVG(m.weather_qc_flag_count) avg_weather_qc_flag_count,{weather_stats} FROM mart_station_daily m WHERE m.forest_id IS NOT NULL GROUP BY 1,2"
        forest_fire = "SELECT CAST(date AS DATE) date,forest_id,COUNT(*) hms_detection_count,COUNT(DISTINCT station_id) FILTER(WHERE station_id IS NOT NULL) stations_with_detection,COUNT(*) FILTER(WHERE station_id IS NULL) unmatched_station_detections,COUNT(frp) frp_observed_count,SUM(frp) total_frp,AVG(frp) mean_frp,MAX(frp) max_frp FROM fact_fire_detection WHERE forest_id IS NOT NULL GROUP BY 1,2"
        forest_columns = ", ".join(f"fw.avg_{c},fw.min_{c},fw.max_{c}" for c in WEATHER_COLUMNS)
        queries["gold_forest_daily"] = f"""WITH fw AS ({forest_weather}),ff AS ({forest_fire}),spine AS (SELECT f.forest_id,f.forest_name,d.date FROM dim_forest f CROSS JOIN (SELECT CAST(date AS DATE) date FROM dim_date) d) SELECT s.forest_id,s.forest_name,s.date,coalesce(fw.station_day_rows,0) station_day_rows,coalesce(fw.station_count,0) station_count,coalesce(fw.complete_station_days,0) complete_station_days,fw.avg_weather_qc_flag_count,{forest_columns},coalesce(ff.hms_detection_count,0) hms_detection_count,coalesce(ff.stations_with_detection,0) stations_with_detection,coalesce(ff.unmatched_station_detections,0) unmatched_station_detections,coalesce(ff.frp_observed_count,0) frp_observed_count,ff.total_frp,ff.mean_frp,ff.max_frp FROM spine s LEFT JOIN fw ON s.forest_id=fw.forest_id AND s.date=fw.date LEFT JOIN ff ON s.forest_id=ff.forest_id AND s.date=ff.date ORDER BY s.forest_id,s.date"""
        weather_projection = ", ".join(f"m.{c}" for c in WEATHER_COLUMNS)
        queries["gold_station_latest"] = f"""WITH latest AS (SELECT *,ROW_NUMBER() OVER(PARTITION BY station_id ORDER BY CAST(date AS DATE) DESC) rn FROM mart_station_daily) SELECT m.station_id,m.forest_id,sm.gacc_id,sm.gacc_name,m.latitude,m.longitude,CAST(m.date AS DATE) latest_data_date,{weather_projection},m.weather_complete,m.weather_missing_count,m.weather_qc_flag_count FROM latest m LEFT JOIN dim_station_region_map sm USING(station_id) WHERE rn=1"""
        queries["gold_region_overview"] = "SELECT gacc_id,gacc_name,MAX(date) snapshot_date,SUM(hms_detection_count) hms_detections_period,MAX(station_count) station_count,SUM(stations_with_detection) station_detection_days,AVG(avg_erc) avg_erc_period,MAX(max_erc) max_erc_period,AVG(avg_vpd) avg_vpd_period,AVG(avg_tmmx) avg_tmmx_period,AVG(avg_pr) avg_pr_period,AVG(complete_station_days*1.0/NULLIF(station_day_rows,0)) weather_completeness_ratio FROM gold_region_daily GROUP BY 1,2"
        queries["gold_forest_overview"] = "SELECT forest_id,forest_name,MAX(date) snapshot_date,MAX(station_count) station_count,SUM(hms_detection_count) hms_detections_period,AVG(avg_erc) avg_erc_period,MAX(max_erc) max_erc_period,AVG(avg_vpd) avg_vpd_period,AVG(avg_tmmx) avg_tmmx_period,AVG(complete_station_days*1.0/NULLIF(station_day_rows,0)) weather_completeness_ratio FROM gold_forest_daily GROUP BY 1,2"
        queries["gold_system_overview"] = "WITH station_totals AS (SELECT SUM(station_count) station_count FROM (SELECT gacc_id,MAX(station_count) station_count FROM gold_region_daily GROUP BY gacc_id)) SELECT MAX(date) snapshot_date,COUNT(DISTINCT gacc_id) gacc_count,SUM(hms_detection_count) hms_detections_period,SUM(stations_with_detection) station_detection_days,(SELECT station_count FROM station_totals) assigned_station_count,AVG(avg_erc) avg_erc_period,MAX(max_erc) max_erc_period,AVG(avg_vpd) avg_vpd_period,AVG(avg_tmmx) avg_tmmx_period,AVG(avg_pr) avg_pr_period FROM gold_region_daily"
        queries["gold_region_monthly"] = 'SELECT gacc_id,gacc_name,YEAR(date) AS "year",MONTH(date) AS "month",SUM(hms_detection_count) hms_detection_count,MAX(station_count) station_count,AVG(avg_tmmx) avg_tmmx,MAX(max_tmmx) max_tmmx,AVG(avg_pr) avg_pr,SUM(avg_pr) monthly_sum_of_daily_station_means,AVG(avg_erc) avg_erc,MAX(max_erc) max_erc,AVG(avg_vpd) avg_vpd FROM gold_region_daily GROUP BY 1,2,3,4'
        out={}
        for name, sql in queries.items():
            out[name]=db.execute(sql).df()
            db.register(name,out[name])
        if "predictions" in relations:
            db.register("predictions",relations["predictions"])
            pred_cols=set(relations["predictions"].columns)
            if "gacc_id" in pred_cols:
                out["gold_prediction_region"]=db.execute("SELECT gacc_id,prediction_as_of_date,prediction_run_id,model_version,prediction_horizon_days,COUNT(*) station_count,AVG(risk_score) mean_risk_score,MEDIAN(risk_score) median_risk_score,QUANTILE_CONT(risk_score,0.90) p90_risk_score,MAX(risk_score) max_risk_score,COUNT(*) FILTER(WHERE risk_flag_at_validation_threshold) stations_over_threshold,COUNT(*) FILTER(WHERE risk_level_display_band='Very High') very_high_station_count FROM predictions GROUP BY 1,2,3,4,5").df()
            out["gold_prediction_forest"]=db.execute("SELECT forest_id,prediction_as_of_date,prediction_run_id,model_version,prediction_horizon_days,COUNT(*) station_count,AVG(risk_score) mean_risk_score,MEDIAN(risk_score) median_risk_score,QUANTILE_CONT(risk_score,0.90) p90_risk_score,MAX(risk_score) max_risk_score,COUNT(*) FILTER(WHERE risk_flag_at_validation_threshold) stations_over_threshold,COUNT(*) FILTER(WHERE risk_level_display_band='Very High') very_high_station_count FROM predictions WHERE forest_id IS NOT NULL GROUP BY 1,2,3,4,5").df()
        return out
    finally:
        db.close()

