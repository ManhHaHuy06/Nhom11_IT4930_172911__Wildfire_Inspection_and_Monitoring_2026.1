# -*- coding: utf-8 -*-
"""
Wildfire Monitoring Dashboard - Streamlit MVP
Version: 2.6
Based on WILDFIRE_DASHBOARD_SPECIFICATION.md FINAL 1.1

Run:
    pip install streamlit duckdb pandas pyarrow plotly pydeck
    streamlit run wildfire_dashboard.py

Expected project layout:
    project/
      wildfire_dashboard.py
      data/
        gold/serving_v2/...
        silver/dashboard_v2/...

This application is READ-ONLY. It does not modify Gold/Silver data.
It queries Parquet with DuckDB and never loads the 26M-row ML feature table.
"""
from __future__ import annotations

import json
import os
import sys
from datetime import date
from pathlib import Path
from typing import Any, Optional

import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

try:
    import pydeck as pdk
    HAS_PYDECK = True
except Exception:
    HAS_PYDECK = False


# ---------------------------------------------------------------------
# 1. APP CONFIGURATION
# ---------------------------------------------------------------------
APP_TITLE = "Wildfire Monitoring"
APP_VERSION = "2.6"
RISK_BANDS = ["Thấp", "Trung bình", "Cao", "Rất cao"]
RISK_COLORS = {
    "Thấp": "#2E8B57",
    "Trung bình": "#E3B341",
    "Cao": "#E87932",
    "Rất cao": "#C83E4D",
    "Không xác định": "#8A929C",
}
RISK_EDGES = [(0.0, 0.20, "Thấp"), (0.20, 0.40, "Trung bình"),
              (0.40, 0.70, "Cao"), (0.70, 1.000001, "Rất cao")]

st.set_page_config(
    page_title=APP_TITLE,
    page_icon="🌲",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Resolve the immutable legacy_import Gold/Silver snapshot into a local,
# checksum-verified cache. Dashboard calculations and UI code below are copied
# unchanged from the legacy application.
HERE = Path(__file__).resolve().parent
V2_ROOT = HERE
V2_SRC = V2_ROOT / "src"
if str(V2_SRC) not in sys.path:
    sys.path.insert(0, str(V2_SRC))
from dotenv import load_dotenv
load_dotenv(HERE / ".env", override=False)
if os.environ.get('WILDFIRE_FRESH_DASHBOARD') == '1':
    from wildfire_rebuild.dashboard_cache import prepare_dashboard_cache
else:
    from wildfire_lakehouse_v2.dashboard_cache import prepare_dashboard_cache

PROJECT_ROOT = prepare_dashboard_cache()
GOLD_ROOT = PROJECT_ROOT / "data" / "gold" / "serving_v2"
SILVER_DASH_ROOT = PROJECT_ROOT / "data" / "silver" / "dashboard_v2"

FILES = {
    "system": GOLD_ROOT / "gold_system_overview.parquet",
    "region_overview": GOLD_ROOT / "gold_region_overview.parquet",
    "forest_overview": GOLD_ROOT / "gold_forest_overview.parquet",
    "region_daily": GOLD_ROOT / "gold_region_daily.parquet",
    "forest_daily": GOLD_ROOT / "gold_forest_daily.parquet",
    "region_monthly": GOLD_ROOT / "gold_region_monthly.parquet",
    "station_latest": GOLD_ROOT / "gold_station_latest.parquet",
    "prediction_region": GOLD_ROOT / "gold_prediction_region.parquet",
    "prediction_forest": GOLD_ROOT / "gold_prediction_forest.parquet",
    "prediction_station": GOLD_ROOT / "prediction" / "gold_prediction_station_historical.parquet",
    "hms_hotspots": PROJECT_ROOT / "data" / "gold" / "dashboard" / "gold_fire_hotspots.parquet",
}
GEO_FILES = {
    "region": SILVER_DASH_ROOT / "dim_region.geojson",
    "forest": SILVER_DASH_ROOT / "dim_forest.geojson",
}


# ---------------------------------------------------------------------
# 2. DATA ACCESS
# ---------------------------------------------------------------------
def sql_path(path: Path) -> str:
    """Safely quote a local path for DuckDB SQL."""
    return "'" + str(path.resolve()).replace("\\", "/").replace("'", "''") + "'"


@st.cache_data(show_spinner=False, ttl=300)
def inspect_data_files() -> dict[str, Any]:
    result: dict[str, Any] = {"files": {}, "missing": []}
    for key, path in FILES.items():
        exists = path.is_file()
        result["files"][key] = {"path": str(path), "exists": exists}
        if not exists:
            result["missing"].append((key, str(path)))
    for key, path in GEO_FILES.items():
        result["files"][f"geo_{key}"] = {"path": str(path), "exists": path.is_file()}
    return result


@st.cache_data(show_spinner=False, ttl=300)
def parquet_columns(path_string: str) -> list[str]:
    path = Path(path_string)
    if not path.exists():
        return []
    con = duckdb.connect(database=":memory:")
    try:
        desc = con.execute(f"DESCRIBE SELECT * FROM read_parquet({sql_path(path)})").df()
        return desc["column_name"].tolist()
    finally:
        con.close()


@st.cache_data(show_spinner=False, ttl=180)
def read_parquet_sql(query: str, params: tuple = ()) -> pd.DataFrame:
    """Run a read-only DuckDB query. Query text is authored by this app."""
    con = duckdb.connect(database=":memory:")
    try:
        con.execute("SET memory_limit='2GB'")
        con.execute("SET threads=4")
        # DuckDB DATE comparisons require date-typed bind values; the legacy
        # dashboard supplies ISO strings in some date-range filters.
        bound_params = []
        for value in params:
            if isinstance(value, str) and len(value) == 10:
                try:
                    value = date.fromisoformat(value)
                except ValueError:
                    pass
            bound_params.append(value)
        return con.execute(query, bound_params).df()
    finally:
        con.close()


def read_small_table(key: str, limit: Optional[int] = None) -> pd.DataFrame:
    path = FILES[key]
    if not path.exists():
        return pd.DataFrame()
    lim = f" LIMIT {int(limit)}" if limit else ""
    return read_parquet_sql(f"SELECT * FROM read_parquet({sql_path(path)}){lim}")


def require_columns(key: str, required: list[str]) -> tuple[bool, list[str]]:
    cols = parquet_columns(str(FILES[key]))
    missing = [c for c in required if c not in cols]
    return not missing, missing


@st.cache_data(show_spinner=False, ttl=600)
def load_geojson(kind: str) -> Optional[dict]:
    path = GEO_FILES[kind]
    if not path.exists():
        return None
    try:
        # Dashboard extension GeoJSON is expected to be a manageable boundary layer.
        with path.open("r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def date_bounds(key: str, column: str = "date") -> tuple[Optional[pd.Timestamp], Optional[pd.Timestamp]]:
    path = FILES[key]
    if not path.exists():
        return None, None
    try:
        q = f"""
        SELECT MIN(CAST({column} AS DATE)) AS min_date,
               MAX(CAST({column} AS DATE)) AS max_date
        FROM read_parquet({sql_path(path)})
        """
        df = read_parquet_sql(q)
        if df.empty:
            return None, None
        return pd.to_datetime(df.iloc[0]["min_date"]), pd.to_datetime(df.iloc[0]["max_date"])
    except Exception:
        return None, None


def fmt_int(value: Any) -> str:
    if value is None or pd.isna(value):
        return "—"
    try:
        return f"{int(round(float(value))):,}".replace(",", ".")
    except Exception:
        return str(value)


def fmt_num(value: Any, digits: int = 2) -> str:
    if value is None or pd.isna(value):
        return "—"
    try:
        return f"{float(value):,.{digits}f}".replace(",", "X").replace(".", ",").replace("X", ".")
    except Exception:
        return str(value)


def fmt_date(value: Any) -> str:
    if value is None or pd.isna(value):
        return "—"
    return pd.to_datetime(value).strftime("%d/%m/%Y")


def show_kpis(items: list[tuple[str, Any, Optional[str]]]) -> None:
    cols = st.columns(len(items))
    for col, (label, value, help_text) in zip(cols, items):
        with col:
            st.metric(label, value)
            if help_text:
                st.caption(help_text)


def risk_band_expr(sql_col: str = "risk_score") -> str:
    return f"""CASE
        WHEN {sql_col} < 0.20 THEN 'Thấp'
        WHEN {sql_col} < 0.40 THEN 'Trung bình'
        WHEN {sql_col} < 0.70 THEN 'Cao'
        ELSE 'Rất cao' END"""


def add_risk_band(df: pd.DataFrame, col: str = "risk_score") -> pd.DataFrame:
    if df.empty or col not in df.columns:
        return df
    out = df.copy()
    out["Mức rủi ro"] = pd.cut(
        pd.to_numeric(out[col], errors="coerce"),
        bins=[-0.000001, 0.20, 0.40, 0.70, 1.000001],
        labels=RISK_BANDS,
        right=False,
        include_lowest=True,
    ).astype("string")
    return out


def get_prediction_runs() -> pd.DataFrame:
    path = FILES["prediction_station"]
    if not path.exists():
        return pd.DataFrame()
    q = f"""
    SELECT DISTINCT prediction_as_of_date, prediction_run_id, model_version,
           prediction_horizon_days
    FROM read_parquet({sql_path(path)})
    ORDER BY prediction_as_of_date DESC, prediction_run_id DESC
    """
    return read_parquet_sql(q)


def prediction_filter_sql(alias: str = "") -> str:
    p = f"{alias}." if alias else ""
    return (
        f"{p}prediction_as_of_date = ? AND {p}prediction_run_id = ? "
        f"AND {p}model_version = ? AND {p}prediction_horizon_days = ?"
    )


def get_region_names() -> pd.DataFrame:
    return read_small_table("region_overview")


def get_forest_names(gacc_id: Optional[str] = None) -> pd.DataFrame:
    if not FILES["forest_overview"].exists():
        return pd.DataFrame()
    # Forest overview does not carry GACC ID in the audited schema.
    # Filter forest membership through the station dimension when needed.
    df = read_small_table("forest_overview")
    if gacc_id and FILES["station_latest"].exists():
        q = f"""
        SELECT DISTINCT forest_id
        FROM read_parquet({sql_path(FILES['station_latest'])})
        WHERE gacc_id = ?
        """
        ids = read_parquet_sql(q, (gacc_id,))
        if not ids.empty:
            df = df[df["forest_id"].isin(ids["forest_id"])]
        else:
            df = df.iloc[0:0]
    return df


def query_station_predictions(run: dict, gacc_id: Optional[str] = None,
                              forest_id: Optional[str] = None,
                              bands: Optional[list[str]] = None,
                              search: Optional[str] = None,
                              limit: Optional[int] = 100000) -> pd.DataFrame:
    path = FILES["prediction_station"]
    if not path.exists():
        return pd.DataFrame()
    conditions = [prediction_filter_sql()]
    params: list[Any] = [run["as_of"], run["run_id"], run["model"], int(run["horizon"])]
    if gacc_id and gacc_id != "Tất cả":
        conditions.append("gacc_id = ?")
        params.append(gacc_id)
    if forest_id and forest_id != "Tất cả":
        conditions.append("forest_id = ?")
        params.append(forest_id)
    if bands and len(bands) < 4:
        conditions.append(f"{risk_band_expr()} IN ({','.join(['?'] * len(bands))})")
        params.extend(bands)
    if search:
        conditions.append("LOWER(station_id) LIKE ?")
        params.append(f"%{search.lower()}%")
    lim = f" LIMIT {int(limit)}" if limit else ""
    q = f"""
    SELECT station_id, date, forest_id, latitude, longitude, gacc_id, gacc_name,
           prediction_run_id, prediction_as_of_date, prediction_horizon_days,
           model_version, risk_score, threshold, risk_flag_at_validation_threshold,
           risk_level_display_band
    FROM read_parquet({sql_path(path)})
    WHERE {' AND '.join(conditions)}
    ORDER BY risk_score DESC
    {lim}
    """
    return read_parquet_sql(q, tuple(params))


def get_selected_run(date_only: bool = False) -> Optional[dict]:
    runs = get_prediction_runs()
    if runs.empty:
        return None

    options = []
    for row in runs.itertuples(index=False):
        options.append({
            "label": f"{row.prediction_as_of_date} | {row.model_version} | {row.prediction_horizon_days} ngày | {row.prediction_run_id}",
            "as_of": str(row.prediction_as_of_date),
            "run_id": str(row.prediction_run_id),
            "model": str(row.model_version),
            "horizon": int(row.prediction_horizon_days),
        })

    if date_only:
        # One visible option per as-of date. For dates with multiple runs,
        # keep the first row from the descending run list as the default run.
        by_date = {}
        for item in options:
            by_date.setdefault(item["as_of"], item)
        dates = list(by_date.keys())
        selected_date = st.selectbox(
            "Chọn ngày xem thông tin",
            options=dates,
            index=0,
            key="overview_prediction_date",
        )
        return by_date[selected_date]

    selected_label = st.selectbox(
        "Chọn lần chạy dự đoán",
        options=[x["label"] for x in options],
        index=0,
        key=f"prediction_run_selector_{st.session_state.get('page', 'default')}",
    )
    return next(x for x in options if x["label"] == selected_label)


def render_prediction_notice(run: Optional[dict]) -> None:
    if not run:
        st.warning("Chưa tìm thấy dữ liệu dự đoán. Kiểm tra file historical station prediction.")
        return
    st.caption(
        f"Ngày as-of: {run['as_of']} · Model: {run['model']} · "
        f"Horizon: T+1 đến T+{run['horizon']} · Run: {run['run_id']}"
    )


def get_selected_run_7day(prefix: str) -> Optional[dict]:
    """Select a prediction as-of date by year/month and show its T+1..T+7 window."""
    runs = get_prediction_runs()
    if runs.empty:
        return None
    runs = runs.copy()
    runs["prediction_as_of_date"] = pd.to_datetime(runs["prediction_as_of_date"])
    runs["year"] = runs["prediction_as_of_date"].dt.year
    runs["month"] = runs["prediction_as_of_date"].dt.month
    c1, c2, c3 = st.columns([1, 1, 2])
    years = sorted(runs["year"].dropna().unique().tolist())
    with c1:
        year = st.selectbox("Năm dự đoán", years, index=len(years)-1, key=f"{prefix}_year")
    month_rows = runs[runs["year"] == year]
    months = sorted(month_rows["month"].dropna().unique().tolist())
    with c2:
        month = st.selectbox("Tháng dự đoán", months, index=len(months)-1, key=f"{prefix}_month")
    month_rows = month_rows[month_rows["month"] == month].sort_values("prediction_as_of_date", ascending=False)
    date_map = {}
    for row in month_rows.itertuples(index=False):
        as_of = row.prediction_as_of_date.date()
        end = as_of + pd.Timedelta(days=int(row.prediction_horizon_days))
        label = f"{(as_of + pd.Timedelta(days=1)).strftime('%d/%m')}–{end.strftime('%d/%m/%Y')}"
        date_map.setdefault(label, {
            "as_of": as_of.strftime("%Y-%m-%d"),
            "run_id": str(row.prediction_run_id),
            "model": str(row.model_version),
            "horizon": int(row.prediction_horizon_days),
        })
    labels = list(date_map)
    with c3:
        chosen = st.selectbox("Khoảng 7 ngày dự đoán (T+1 đến T+7)", labels, key=f"{prefix}_period")
    return date_map[chosen]


def query_prediction_summary(run: dict, gacc: str) -> pd.DataFrame:
    """Aggregate station predictions in DuckDB; never transfer raw station rows."""
    path = FILES["prediction_station"]
    conditions = [prediction_filter_sql()]
    params: list[Any] = [run["as_of"], run["run_id"], run["model"], int(run["horizon"])]
    if gacc != "Tất cả":
        conditions.append("gacc_id = ?")
        params.append(gacc)
    group_cols = "gacc_id, gacc_name"
    if gacc != "Tất cả":
        group_cols += ", forest_id"
    q = f"""
      SELECT {group_cols}, COUNT(DISTINCT station_id) AS station_count,
             AVG(risk_score) AS mean_score,
             QUANTILE_CONT(risk_score, 0.90) AS p90_score,
             MAX(risk_score) AS max_score,
             MAX(threshold) AS validation_threshold,
             COUNT(DISTINCT CASE WHEN risk_score >= threshold THEN station_id END) AS above_threshold_count,
             COUNT(DISTINCT CASE WHEN COALESCE(risk_flag_at_validation_threshold, FALSE) THEN station_id END) AS validation_count,
             COUNT(DISTINCT CASE WHEN risk_score >= 0.70 THEN station_id END) AS very_high_count
      FROM read_parquet({sql_path(path)})
      WHERE {' AND '.join(conditions)}
      GROUP BY {group_cols}
      ORDER BY mean_score DESC
    """
    return read_parquet_sql(q, tuple(params))


def find_station_daily_source() -> Optional[Path]:
    """Find a Silver station-day parquet without assuming a fixed filename."""
    root = PROJECT_ROOT / "data" / "silver"
    if not root.exists():
        return None
    required = {"station_id", "date", "latitude", "longitude"}
    for candidate in root.rglob("*.parquet"):
        if "dashboard_v2" in candidate.parts:
            continue
        try:
            cols = set(parquet_columns(str(candidate)))
            if required.issubset(cols) and ({"tmmx", "erc", "vpd", "fm100"} & cols):
                return candidate
        except Exception:
            continue
    return None


def classify_station_record(row: pd.Series) -> str:
    """Conservative QA checks for impossible/inconsistent daily weather records."""
    numeric_ranges = {
        "latitude": (-90, 90), "longitude": (-180, 180),
        "rmin": (0, 100), "rmax": (0, 100), "pr": (0, 1000),
        "fm100": (0, 100), "fm1000": (0, 100), "vpd": (0, 20),
        "tmmn": (-90, 60), "tmmx": (-90, 65),
    }
    for col, (lo, hi) in numeric_ranges.items():
        if col in row.index and pd.notna(row[col]):
            try:
                value = float(row[col])
                if not lo <= value <= hi:
                    return "Không hợp lệ"
            except Exception:
                return "Không hợp lệ"
    if {"tmmn", "tmmx"}.issubset(row.index) and pd.notna(row.get("tmmn")) and pd.notna(row.get("tmmx")):
        if float(row["tmmn"]) > float(row["tmmx"]):
            return "Không hợp lệ"
    if {"rmin", "rmax"}.issubset(row.index) and pd.notna(row.get("rmin")) and pd.notna(row.get("rmax")):
        if float(row["rmin"]) > float(row["rmax"]):
            return "Không hợp lệ"
    measured = [c for c in ["tmmx", "tmmn", "pr", "rmin", "rmax", "erc", "vpd", "fm100", "fm1000"] if c in row.index]
    if not any(pd.notna(row.get(c)) for c in measured):
        return "Không hợp lệ"
    return "Hợp lệ"


# ---------------------------------------------------------------------
# 3. SHARED UI
# ---------------------------------------------------------------------
st.markdown("""
<style>
.block-container {padding-top: 1.35rem; padding-bottom: 2.5rem; max-width: 1600px;}
[data-testid="stMetric"] {background: #F7F9FC; border: 1px solid #E6EAF0; padding: 14px 16px; border-radius: 12px;}
[data-testid="stMetricLabel"] {color: #526174; font-size: 0.82rem;}
[data-testid="stMetricValue"] {font-size: 1.55rem; color: #172B4D;}
h1, h2, h3 {color: #172B4D;}
.small-muted {color: #64748B; font-size: 0.85rem;}
div[data-testid="stDataFrame"] {border: 1px solid #E6EAF0; border-radius: 10px;}
</style>
""", unsafe_allow_html=True)

with st.sidebar:
    st.markdown("## 🌲 Wildfire Monitor")
    st.caption("Hệ thống giám sát và phân tích nguy cơ cháy rừng")
    page = st.radio(
        "Điều hướng",
        [
            "Tổng quan khu vực",
            "Bản đồ dự đoán",
            "Quản lý trạm",
            "Phân tích môi trường",
        ],
        label_visibility="collapsed",
    )
    st.divider()
    st.caption("Phạm vi dữ liệu lịch sử: 2023–2024")



# Global file validation
file_status = inspect_data_files()
missing_core = [x for x in file_status["missing"] if x[0] not in ("prediction_station", "hms_hotspots")]
if missing_core:
    st.error("Thiếu một hoặc nhiều bảng Gold Serving bắt buộc. Vui lòng kiểm tra đường dẫn dữ liệu.")
    for key, path in missing_core:
        st.write(f"- `{key}`: `{path}`")
    st.stop()

# Read common dimensions
regions = get_region_names()
if regions.empty:
    st.error("Không đọc được gold_region_overview.parquet.")
    st.stop()

region_label_map = {}
if {"gacc_id", "gacc_name"}.issubset(regions.columns):
    region_label_map = dict(zip(regions["gacc_id"].astype(str), regions["gacc_name"].astype(str)))
region_options = ["Tất cả"] + sorted(regions["gacc_id"].dropna().astype(str).unique().tolist())

def gacc_display(value: str) -> str:
    if value == "Tất cả":
        return "Tất cả khu vực"
    return region_label_map.get(str(value), str(value))

def forest_display_map(forests: pd.DataFrame) -> dict[str, str]:
    if forests.empty:
        return {}
    return dict(zip(forests["forest_id"].astype(str), forests["forest_name"].astype(str)))

def forest_display(value: str, names: dict[str, str]) -> str:
    if value == "Tất cả":
        return "Tất cả khu rừng"
    return names.get(str(value), str(value))


# ---------------------------------------------------------------------
# 4. MODULE 1 - REGIONAL OVERVIEW
# ---------------------------------------------------------------------
def page_overview() -> None:
    st.title("Tổng quan các khu vực GACC")
    st.caption("Theo dõi tình hình chung, vị trí HMS detection theo ngày và các chỉ số môi trường trọng yếu.")

    system = read_small_table("system")
    overview = read_small_table("region_overview")

    # The overview exposes only the prediction date, not technical run metadata.
    run = get_selected_run(date_only=True)
    if run:
        st.caption(f"Thông tin dự đoán đang xem: {run['as_of']}")
    else:
        st.warning("Chưa có dữ liệu dự đoán để chọn ngày.")

    if not system.empty:
        s = system.iloc[0]
        show_kpis([
            ("Khu vực GACC", fmt_int(s.get("gacc_count")), "Số khu vực trong hệ thống"),
            ("Khu rừng", fmt_int(len(read_small_table("forest_overview"))), "Danh mục Forest"),
            ("Trạm", fmt_int(s.get("assigned_station_count")), "Station đã được gán khu vực"),
            ("HMS detection", fmt_int(s.get("hms_detections_period")), "Detection được ghi nhận trong kỳ dữ liệu"),
        ])

    st.divider()
    st.subheader("Tình hình dự đoán theo khu vực")
    pred_run = get_selected_run_7day("overview_prediction_period")
    if pred_run:
        selected_region = st.selectbox(
            "Khu vực xem xếp hạng", region_options,
            format_func=gacc_display, key="overview_prediction_region",
        )
        summary = query_prediction_summary(pred_run, selected_region)
        if summary.empty:
            st.info("Không có dữ liệu dự đoán trong khoảng thời gian đã chọn.")
        else:
            if selected_region == "Tất cả":
                summary["chart_label"] = summary["gacc_name"].fillna(summary["gacc_id"].astype(str))
                chart_title = "Điểm dự đoán trung bình theo khu vực GACC"
                table_name = summary["chart_label"]
            else:
                forest_names = get_forest_names(selected_region)
                name_map = forest_display_map(forest_names)
                summary["chart_label"] = summary["forest_id"].astype(str).map(name_map).fillna(summary["forest_id"].astype(str))
                chart_title = f"Xếp hạng điểm dự đoán các khu rừng – {gacc_display(selected_region)}"
                table_name = summary["gacc_name"].fillna(gacc_display(selected_region))
            chart_df = summary.sort_values("mean_score", ascending=True)
            fig = px.bar(chart_df, x="mean_score", y="chart_label", orientation="h",
                         title=chart_title,
                         labels={"mean_score": "Điểm dự đoán trung bình", "chart_label": "Khu vực / Khu rừng"})
            fig.update_layout(height=max(380, min(760, 32 * len(chart_df))), margin=dict(l=10, r=20, t=45, b=10))
            st.plotly_chart(fig, use_container_width=True)
            shown = summary.copy()
            shown.insert(0, "Khu vực", table_name.values)
            if "forest_id" in shown.columns:
                shown["Khu rừng"] = shown["chart_label"]
            shown = shown.rename(columns={
                "station_count": "Station có dự đoán", "mean_score": "Điểm trung bình",
                "p90_score": "P90", "max_score": "Điểm cao nhất",
                "above_threshold_count": "Vượt ngưỡng validation",
                "validation_threshold": "Ngưỡng validation",
                "validation_count": "Validate", "very_high_count": "Rất cao",
            })
            cols = ["Khu vực"] + (["Khu rừng"] if "Khu rừng" in shown.columns else []) + [
                "Station có dự đoán", "Điểm trung bình", "P90", "Điểm cao nhất",
                "Vượt ngưỡng validation", "Ngưỡng validation", "Validate", "Rất cao"
            ]
            st.dataframe(shown[cols].sort_values("Điểm trung bình", ascending=False),
                         use_container_width=True, hide_index=True)
            st.caption(
                f"Khoảng dự đoán: {pred_run['as_of']} → "
                f"{(pd.to_datetime(pred_run['as_of']) + pd.Timedelta(days=pred_run['horizon'])).strftime('%Y-%m-%d')}. "
                "‘Vượt ngưỡng validation’ đếm station có risk_score ≥ threshold lưu trong prediction; "
                "‘Validate’ là cờ risk_flag_at_validation_threshold. ‘Rất cao’ dùng mức hiển thị ≥ 0,70."
            )

    st.divider()
    st.subheader("Vị trí HMS detection theo ngày")
    hotspots_path = FILES["hms_hotspots"]
    if not hotspots_path.exists():
        st.warning(
            "Không tìm thấy dữ liệu vị trí HMS. Cần có file "
            "`data/gold/dashboard/gold_fire_hotspots.parquet`."
        )
    else:
        hms_min, hms_max = date_bounds("hms_hotspots")
        if hms_min is not None and hms_max is not None:
            hms_date = st.date_input(
                "Chọn ngày HMS",
                value=hms_max.date(),
                min_value=hms_min.date(),
                max_value=hms_max.date(),
                key="overview_hms_date",
            )
            hms_region = st.selectbox(
                "Lọc theo khu vực GACC", region_options,
                format_func=gacc_display, key="overview_hms_gacc",
            )
            hms_forests = get_forest_names(None if hms_region == "Tất cả" else hms_region)
            hms_forest_names = forest_display_map(hms_forests)
            hms_forest_options = ["Tất cả"] + sorted(hms_forest_names.keys())
            hms_forest = st.selectbox(
                "Lọc theo khu rừng", hms_forest_options,
                format_func=lambda x: "Tất cả khu rừng" if x == "Tất cả" else hms_forest_names.get(x, x),
                key="overview_hms_forest",
            )
            hms_forest_id = {v: k for k, v in hms_forest_names.items()}.get(hms_forest) if hms_forest != "Tất cả" else None
            conditions = ["CAST(date AS DATE) = ?"]
            params: list[Any] = [str(hms_date)]
            if hms_region != "Tất cả":
                conditions.append("gacc_id = ?")
                params.append(hms_region)
            if hms_forest_id:
                conditions.append("forest_id = ?")
                params.append(hms_forest_id)
            hms_query = f"""
                SELECT detection_id, datetime_utc, date, latitude, longitude, frp,
                       station_id, forest_id, gacc_id, source, satellite
                FROM read_parquet({sql_path(hotspots_path)})
                WHERE {' AND '.join(conditions)}
                  AND forest_id IS NOT NULL
                  AND TRIM(CAST(forest_id AS VARCHAR)) <> ''
                  AND latitude BETWEEN -90 AND 90
                  AND longitude BETWEEN -180 AND 180
                ORDER BY frp DESC NULLS LAST
            """
            hms = read_parquet_sql(hms_query, tuple(params))
            # Lớp bảo vệ thứ hai: tuyệt đối không hiển thị detection thiếu forest_id.
            if not hms.empty:
                hms = hms[
                    hms["forest_id"].notna()
                    & hms["forest_id"].astype(str).str.strip().ne("")
                ].copy()
                # Hiển thị tên GACC thay cho mã kỹ thuật trên tooltip bản đồ.
                hms["gacc_name_display"] = hms["gacc_id"].astype(str).map(
                    region_label_map
                ).fillna(hms["gacc_id"].astype(str))
            if hms.empty:
                st.info(f"Không có HMS detection phù hợp vào ngày {hms_date.strftime('%d/%m/%Y')}.")
            else:
                show_kpis([
                    ("HMS detection trên bản đồ", fmt_int(len(hms)), "Toàn bộ điểm hợp lệ sau lọc"),
                    ("Station được ghép", fmt_int(hms["station_id"].nunique()), None),
                    ("Forest có detection", fmt_int(hms["forest_id"].nunique()), None),
                    ("Tổng FRP", fmt_num(hms["frp"].sum()), "Theo các điểm đang hiển thị"),
                ])
                st.caption(
                    f"Ngày được chọn: {hms_date.strftime('%d/%m/%Y')} · "
                    "Đây là các điểm HMS detection đã ghi nhận."
                )
                if HAS_PYDECK:
                    hms["frp_size"] = pd.to_numeric(hms["frp"], errors="coerce").fillna(0).clip(lower=0)
                    layer = pdk.Layer(
                        "ScatterplotLayer",
                        data=hms,
                        get_position="[longitude, latitude]",
                        get_fill_color=[211, 65, 70, 190],
                        get_line_color=[255, 255, 255, 180],
                        get_radius=1800,
                        radius_min_pixels=3,
                        radius_max_pixels=10,
                        pickable=True,
                        auto_highlight=True,
                    )
                    view = pdk.ViewState(
                        latitude=float(hms["latitude"].median()),
                        longitude=float(hms["longitude"].median()),
                        zoom=3.3,
                        pitch=0,
                    )
                    tooltip = {
                        "html": "<b>Detection:</b> {detection_id}<br/>"
                                "<b>Ngày:</b> {date}<br/>"
                                "<b>FRP:</b> {frp}<br/>"
                                "<b>Station:</b> {station_id}<br/>"
                                "<b>Forest:</b> {forest_id}<br/>"
                                "<b>GACC:</b> {gacc_name_display}<br/>"
                                "<b>Satellite:</b> {satellite}",
                        "style": {"backgroundColor": "#172B4D", "color": "white"},
                    }
                    st.pydeck_chart(
                        pdk.Deck(layers=[layer], initial_view_state=view, tooltip=tooltip),
                        use_container_width=True,
                    )
                else:
                    st.map(hms.rename(columns={"latitude": "lat", "longitude": "lon"})[["lat", "lon"]])

                # Biểu đồ phân bố HMS theo phạm vi lọc hiện tại.
                # Tất cả GACC: thống kê theo từng GACC.
                # Một GACC + tất cả khu rừng: thống kê theo từng forest.
                st.markdown("**Phân bố số lượng HMS detection**")
                if hms_region == "Tất cả":
                    gacc_counts = (
                        hms.groupby("gacc_id", dropna=False)
                        .size()
                        .reset_index(name="hms_detection_count")
                    )
                    gacc_counts["region_name"] = (
                        gacc_counts["gacc_id"].astype(str)
                        .map(region_label_map)
                        .fillna(gacc_counts["gacc_id"].astype(str))
                    )
                    gacc_counts = gacc_counts.sort_values(
                        "hms_detection_count", ascending=True
                    )
                    if not gacc_counts.empty:
                        fig_gacc = px.bar(
                            gacc_counts,
                            x="hms_detection_count",
                            y="region_name",
                            orientation="h",
                            text="hms_detection_count",
                            labels={
                                "hms_detection_count": "Số lượng HMS detection",
                                "region_name": "Khu vực GACC",
                            },
                            title="Số lượng HMS detection theo từng khu vực GACC",
                        )
                        fig_gacc.update_layout(
                            height=max(350, 42 * len(gacc_counts)),
                            yaxis={"categoryorder": "total ascending"},
                            margin=dict(l=10, r=20, t=55, b=10),
                        )
                        st.plotly_chart(fig_gacc, use_container_width=True)
                elif hms_forest == "Tất cả":
                    forest_counts = (
                        hms.groupby("forest_id", dropna=False)
                        .size()
                        .reset_index(name="hms_detection_count")
                    )
                    forest_counts["forest_name"] = (
                        forest_counts["forest_id"].astype(str)
                        .map(hms_forest_names)
                        .fillna(forest_counts["forest_id"].astype(str))
                    )
                    forest_counts = forest_counts.sort_values(
                        "hms_detection_count", ascending=True
                    )
                    if not forest_counts.empty:
                        fig_forest = px.bar(
                            forest_counts,
                            x="hms_detection_count",
                            y="forest_name",
                            orientation="h",
                            text="hms_detection_count",
                            labels={
                                "hms_detection_count": "Số lượng HMS detection",
                                "forest_name": "Khu rừng",
                            },
                            title="Số lượng HMS detection theo từng khu rừng",
                        )
                        fig_forest.update_layout(
                            height=max(350, 32 * len(forest_counts)),
                            yaxis={"categoryorder": "total ascending"},
                            margin=dict(l=10, r=20, t=55, b=10),
                        )
                        st.plotly_chart(fig_forest, use_container_width=True)
        else:
            st.warning("Không xác định được khoảng ngày trong bảng HMS hotspots.")

    st.divider()
    st.subheader("Xu hướng HMS detection")
    daily_path = FILES["region_daily"]
    min_d, max_d = date_bounds("region_daily")
    if min_d is not None and max_d is not None:
        c1, c2 = st.columns(2)
        with c1:
            start = st.date_input(
                "Từ ngày", min_d.date(), min_value=min_d.date(), max_value=max_d.date(),
                key="overview_start",
            )
        with c2:
            end = st.date_input(
                "Đến ngày", max_d.date(), min_value=min_d.date(), max_value=max_d.date(),
                key="overview_end",
            )
        trend_gacc = st.selectbox(
            "Khu vực dùng để phân tích xu hướng", region_options,
            format_func=gacc_display, key="overview_trend_gacc",
        )
        trend_forests = get_forest_names(None if trend_gacc == "Tất cả" else trend_gacc)
        trend_forest_names = forest_display_map(trend_forests)
        trend_forest_options = ["Tất cả"] + sorted(trend_forest_names.keys())
        trend_forest = st.selectbox(
            "Khu rừng dùng để phân tích xu hướng", trend_forest_options,
            format_func=lambda x: "Tất cả khu rừng" if x == "Tất cả" else trend_forest_names.get(x, x),
            key="overview_trend_forest",
        )
        trend_forest_id = {v: k for k, v in trend_forest_names.items()}.get(trend_forest) if trend_forest != "Tất cả" else None
        if start > end:
            st.error("Ngày bắt đầu phải nhỏ hơn hoặc bằng ngày kết thúc.")
            return
        # Dùng forest_daily cho mọi lựa chọn để chỉ cộng detection đã
        # được gán vào một forest; region_daily có thể bao gồm detection
        # không thuộc khu rừng nào.
        where = "CAST(date AS DATE) BETWEEN ? AND ?"
        params = [str(start), str(end)]
        trend_path = FILES["forest_daily"]

        if trend_forest_id:
            where += " AND forest_id = ?"
            params.append(trend_forest_id)
        elif trend_gacc != "Tất cả":
            # forest_daily không có gacc_id, nên xác định danh sách forest
            # thuộc GACC qua bảng forest/station rồi lọc theo forest_id.
            gacc_forests = get_forest_names(trend_gacc)
            gacc_forest_ids = (
                gacc_forests["forest_id"].dropna().astype(str).unique().tolist()
                if not gacc_forests.empty and "forest_id" in gacc_forests.columns
                else []
            )
            if gacc_forest_ids:
                placeholders = ", ".join(["?"] * len(gacc_forest_ids))
                where += f" AND CAST(forest_id AS VARCHAR) IN ({placeholders})"
                params.extend(gacc_forest_ids)
            else:
                where += " AND 1 = 0"
        trend_query = f"""
            SELECT date,
                   SUM(hms_detection_count) AS hms_detection_count
            FROM read_parquet({sql_path(trend_path)})
            WHERE {where}
            GROUP BY date
            ORDER BY date
        """
        hms_trend = read_parquet_sql(trend_query, tuple(params))
        st.markdown("**Số lượng HMS detection theo ngày**")
        if not hms_trend.empty:
            fig = px.bar(
                hms_trend, x="date", y="hms_detection_count",
                labels={"date": "Ngày", "hms_detection_count": "HMS detection"},
            )
            fig.update_layout(height=350, margin=dict(l=10, r=10, t=20, b=10))
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Không có dữ liệu HMS trong khoảng thời gian đã chọn.")

        st.divider()
        st.subheader("Xu hướng các biến môi trường quan trọng")
        st.caption(
            "Chọn một biến để xem riêng biểu đồ. Các chỉ số được trình bày lần lượt theo chiều dọc "
            "để dễ quan sát và không đặt cạnh nhau trong dạng lưới."
        )
        env_choices = {k: v[0] for k, v in ENV_METRIC_LABELS.items() if k in parquet_columns(str(daily_path))}
        env_key = st.selectbox(
            "Chọn biến môi trường",
            list(env_choices.keys()),
            format_func=lambda x: env_choices[x],
            key="overview_environment_variable",
        )
        env_label = env_choices[env_key]
        # Dùng đúng bộ lọc và đúng cấp dữ liệu đã chọn cho biểu đồ HMS.
        # Điều kiện forest_id/gacc_id đã được thêm vào `where` ở phía trên.
        env_where = where
        env_params = list(params)
        env_path = trend_path
        env_query = f"""
            SELECT date, AVG({env_key}) AS metric_value
            FROM read_parquet({sql_path(env_path)})
            WHERE {env_where}
            GROUP BY date
            ORDER BY date
        """
        env_trend = read_parquet_sql(env_query, tuple(env_params))
        st.markdown(f"**{env_label}**")
        if not env_trend.empty:
            fig = px.line(
                env_trend, x="date", y="metric_value",
                labels={"date": "Ngày", "metric_value": env_label},
            )
            direction = ENV_METRIC_LABELS.get(env_key, ("", "", "high"))[2]
            if env_key in ("avg_erc", "max_erc"):
                # Hai chỉ số ERC giữ cách xác định ngưỡng P90 như phiên bản cũ.
                threshold = float(env_trend["metric_value"].quantile(.90))
            else:
                # ENV_FIXED_THRESHOLDS lưu tuple (giá trị, chiều nguy hiểm, ghi chú),
                # không phải một số đơn. Chỉ lấy phần tử đầu để so sánh với metric_value.
                threshold_config = ENV_FIXED_THRESHOLDS.get(env_key)
                if threshold_config is not None:
                    threshold, direction, _threshold_note = threshold_config
                    threshold = float(threshold)
                else:
                    threshold = None
                if threshold is None and not env_trend["metric_value"].dropna().empty:
                    qtile = .90 if direction == "high" else .10
                    threshold = float(env_trend["metric_value"].quantile(qtile))
            if threshold is not None:
                danger = env_trend["metric_value"] >= threshold if direction == "high" else env_trend["metric_value"] <= threshold
                fig.update_traces(line=dict(width=2.5, color="#2E9D62"), marker=dict(color=["#D64545" if x else "#2E9D62" for x in danger], size=7))
                fig.add_hline(y=threshold, line_dash="dash", line_color="#D64545", annotation_text=f"Ngưỡng {threshold:.3g}")
                if danger.any():
                    fig.add_scatter(x=env_trend.loc[danger, "date"], y=env_trend.loc[danger, "metric_value"], mode="lines+markers", name="Vượt ngưỡng", line=dict(color="#D64545", width=3))
            fig.update_layout(height=380, margin=dict(l=10, r=10, t=20, b=10))
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info(f"Không có dữ liệu {env_label} trong khoảng thời gian đã chọn.")


# ---------------------------------------------------------------------
# 5. MODULE 2 - PREDICTION MAP
# ---------------------------------------------------------------------
def draw_station_map(df: pd.DataFrame, geo_kind: Optional[str] = None) -> int:
    """
    Interactive geographic station map.
    Uses all rows passed from the filtered prediction query. It deliberately
    does NOT load the forest GeoJSON: that boundary file can be very large and
    is unrelated to the station point layer.
    """
    if df.empty:
        st.info("Không có station phù hợp với bộ lọc hiện tại.")
        return 0
    if not HAS_PYDECK:
        st.error("Chưa cài pydeck. Chạy: pip install pydeck")
        return 0

    points = df.copy()
    for col in ("latitude", "longitude", "risk_score"):
        points[col] = pd.to_numeric(points[col], errors="coerce")
    valid = (
        points["latitude"].notna()
        & points["longitude"].notna()
        & points["risk_score"].notna()
        & points["latitude"].between(-90, 90)
        & points["longitude"].between(-180, 180)
    )
    points = points.loc[valid, ["station_id", "latitude", "longitude", "risk_score"]].copy()
    if points.empty:
        st.warning("Không có station có tọa độ và điểm rủi ro hợp lệ để hiển thị.")
        return 0

    points["risk_band"] = pd.cut(
        points["risk_score"],
        bins=[-0.000001, 0.20, 0.40, 0.70, 1.000001],
        labels=RISK_BANDS,
        right=False,
        include_lowest=True,
    ).astype("string")

    # Compact point payload: only the four fields needed by the map and tooltip.
    points["fill_color"] = points["risk_band"].map({
        "Thấp": [46, 139, 87, 190],
        "Trung bình": [227, 179, 65, 210],
        "Cao": [232, 121, 50, 220],
        "Rất cao": [200, 62, 77, 230],
    }).apply(lambda x: x if isinstance(x, list) else [120, 120, 120, 180])

    center_lat = float(points["latitude"].median())
    center_lon = float(points["longitude"].median())
    layer = pdk.Layer(
        "ScatterplotLayer",
        data=points,
        get_position="[longitude, latitude]",
        get_fill_color="fill_color",
        get_radius=1800,
        radius_min_pixels=2,
        radius_max_pixels=8,
        pickable=True,
        auto_highlight=True,
        stroked=False,
    )
    view_state = pdk.ViewState(
        latitude=center_lat,
        longitude=center_lon,
        zoom=4,
        min_zoom=1,
        max_zoom=14,
        pitch=0,
        bearing=0,
    )
    deck = pdk.Deck(
        layers=[layer],
        initial_view_state=view_state,
        map_style="https://basemaps.cartocdn.com/gl/positron-gl-style/style.json",
        tooltip={
            "html": (
                "<b>Station:</b> {station_id}<br/>"
                "<b>Điểm rủi ro:</b> {risk_score}<br/>"
                "<b>Mức rủi ro:</b> {risk_band}"
            ),
            "style": {"backgroundColor": "#202938", "color": "white"},
        },
    )
    st.pydeck_chart(deck, use_container_width=True)
    return len(points)


def page_prediction_map() -> None:
    st.title("Bản đồ dự đoán rủi ro")
    st.caption("Chỉ hiển thị bản đồ station; khoảng dự đoán được chọn theo 7 ngày cố định.")
    run = get_selected_run_7day("prediction_map_period")
    render_prediction_notice(run)
    if not run:
        return
    c1, c2, c3 = st.columns([1, 1, 1])
    with c1:
        gacc = st.selectbox("Khu vực GACC", region_options, format_func=gacc_display, key="map_gacc")
    forest_df = get_forest_names(None if gacc == "Tất cả" else gacc)
    forest_names = forest_display_map(forest_df)
    forest_opts = ["Tất cả"] + sorted(forest_names.keys())
    forest_ids_by_name = {v: k for k, v in forest_names.items()}
    with c2:
        forest_label = st.selectbox("Khu rừng", forest_opts,
                                    format_func=lambda x: "Tất cả khu rừng" if x == "Tất cả" else x,
                                    key="map_forest")
    forest = forest_ids_by_name.get(forest_label) if forest_label != "Tất cả" else "Tất cả"
    with c3:
        bands = st.multiselect("Mức rủi ro", RISK_BANDS, default=RISK_BANDS, key="map_bands")
    # Query the complete filtered station set. No LIMIT, sampling, or ORDER BY:
    # DuckDB applies run/GACC/forest/risk filters directly to Parquet.
    conditions = [prediction_filter_sql()]
    params: list[Any] = [run["as_of"], run["run_id"], run["model"], int(run["horizon"])]
    if gacc != "Tất cả":
        conditions.append("gacc_id = ?")
        params.append(gacc)
    if forest != "Tất cả":
        conditions.append("forest_id = ?")
        params.append(forest)
    if bands and len(bands) < 4:
        conditions.append(f"{risk_band_expr()} IN ({','.join(['?'] * len(bands))})")
        params.extend(bands)
    if not bands:
        st.info("Hãy chọn ít nhất một mức rủi ro.")
        return

    q = f"""
      SELECT station_id, latitude, longitude, risk_score
      FROM read_parquet({sql_path(FILES['prediction_station'])})
      WHERE {' AND '.join(conditions)}
    """
    stats_q = f"""
      SELECT
        COUNT(*) AS total_stations,
        COUNT(*) FILTER (
          WHERE latitude IS NULL OR longitude IS NULL
             OR latitude NOT BETWEEN -90 AND 90
             OR longitude NOT BETWEEN -180 AND 180
        ) AS invalid_coordinates,
        COUNT(*) FILTER (
          WHERE risk_score IS NOT NULL
            AND latitude BETWEEN -90 AND 90
            AND longitude BETWEEN -180 AND 180
        ) AS plottable_stations,
        AVG(risk_score) AS mean_risk_score
      FROM read_parquet({sql_path(FILES['prediction_station'])})
      WHERE {' AND '.join(conditions)}
    """
    with st.spinner("Đang truy vấn toàn bộ station của lần dự đoán đã chọn..."):
        stats = read_parquet_sql(stats_q, tuple(params))
        df = read_parquet_sql(q, tuple(params))

    if stats.empty or int(stats.iloc[0]["total_stations"] or 0) == 0:
        st.info("Không có station phù hợp với lựa chọn.")
        return

    total_stations = int(stats.iloc[0]["total_stations"])
    invalid_coordinates = int(stats.iloc[0]["invalid_coordinates"])
    plottable_stations = int(stats.iloc[0]["plottable_stations"])
    mean_risk = stats.iloc[0]["mean_risk_score"]

    show_kpis([
        ("Tổng station theo bộ lọc", fmt_int(total_stations), "Toàn bộ bản ghi phù hợp"),
        ("Station có thể hiển thị", fmt_int(plottable_stations), "Có tọa độ và điểm rủi ro hợp lệ"),
        ("Không thể đặt lên bản đồ", fmt_int(total_stations - plottable_stations), "Thiếu/sai tọa độ hoặc điểm rủi ro"),
        ("Điểm rủi ro trung bình", fmt_num(mean_risk), "Không phải xác suất hiệu chuẩn"),
    ])
    st.subheader("Bản đồ station dự đoán")
    # No LIMIT, sampling, aggregation, or forest boundary GeoJSON.
    shown = draw_station_map(df, None)
    if shown != plottable_stations:
        st.warning(
            f"Số station thống kê có thể hiển thị ({plottable_stations:,}) và số điểm trên bản đồ "
            f"({shown:,}) chưa khớp. Hãy kiểm tra bản ghi thiếu điểm rủi ro hoặc tọa độ."
        )
    


# ---------------------------------------------------------------------
# 6. MODULE 3 - FOREST DETAIL
# ---------------------------------------------------------------------
def page_forest_detail() -> None:
    st.title("Chi tiết khu rừng")
    st.caption("Theo dõi điều kiện môi trường, HMS detection và điểm rủi ro station trong Forest.")
    gacc = st.selectbox("Khu vực GACC", region_options, format_func=gacc_display, key="forest_detail_gacc")
    forests = get_forest_names(None if gacc == "Tất cả" else gacc)
    if forests.empty:
        st.warning("Không tìm thấy danh mục Forest phù hợp.")
        return
    forest_map = dict(zip(forests["forest_id"].astype(str), forests["forest_name"].astype(str)))
    forest_ids = sorted(forest_map.keys())
    forest_labels = {forest_map[fid]: fid for fid in forest_ids}
    selected_forest_name = st.selectbox(
        "Chọn khu rừng",
        options=list(forest_labels.keys()),
        key="forest_detail_name",
    )
    selected_forest = forest_labels[selected_forest_name]
    overview = read_parquet_sql(
        f"SELECT * FROM read_parquet({sql_path(FILES['forest_overview'])}) WHERE forest_id = ?",
        (selected_forest,),
    )
    daily = read_parquet_sql(
        f"""SELECT * FROM read_parquet({sql_path(FILES['forest_daily'])})
            WHERE forest_id = ? ORDER BY date""",
        (selected_forest,),
    )
    if not overview.empty:
        r = overview.iloc[0]
        show_kpis([
            ("Số station", fmt_int(r.get("station_count")), None),
            ("HMS detection", fmt_int(r.get("hms_detections_period")), "Trong snapshot period"),
            ("ERC trung bình", fmt_num(r.get("avg_erc_period")), None),
            ("ERC cao nhất", fmt_num(r.get("max_erc_period")), None),
            ("Hoàn thiện dữ liệu thời tiết", f"{fmt_num(float(r.get('weather_completeness_ratio')) * 100, 1)}%" if pd.notna(r.get("weather_completeness_ratio")) else "—", None),
        ])
    run = get_selected_run()
    if run:
        pred = read_parquet_sql(
            f"""SELECT * FROM read_parquet({sql_path(FILES['prediction_forest'])})
                WHERE forest_id = ? AND {prediction_filter_sql()}""",
            (selected_forest, run["as_of"], run["run_id"], run["model"], run["horizon"]),
        )
        if not pred.empty:
            p = pred.iloc[0]
            st.markdown("**Dự đoán của Forest trong run đang chọn**")
            show_kpis([
                ("Điểm trung bình", fmt_num(p.get("mean_risk_score")), None),
                ("P90", fmt_num(p.get("p90_risk_score")), None),
                ("Điểm cao nhất", fmt_num(p.get("max_risk_score")), None),
                ("Station rất cao", fmt_int(p.get("very_high_station_count")), None),
            ])
    if daily.empty:
        st.info("Chưa có dữ liệu lịch sử theo ngày cho Forest này.")
        return
    st.divider()
    st.subheader("Diễn biến môi trường và HMS")
    min_date, max_date = pd.to_datetime(daily["date"].min()).date(), pd.to_datetime(daily["date"].max()).date()
    c1, c2 = st.columns(2)
    with c1:
        start = st.date_input("Từ ngày", min_date, min_value=min_date, max_value=max_date, key="forest_start")
    with c2:
        end = st.date_input("Đến ngày", max_date, min_value=min_date, max_value=max_date, key="forest_end")
    filtered = daily[(pd.to_datetime(daily["date"]).dt.date >= start) &
                     (pd.to_datetime(daily["date"]).dt.date <= end)]
    metric_options = {
        "avg_erc": "ERC trung bình", "avg_vpd": "VPD trung bình",
        "avg_bi": "BI trung bình", "avg_fm100": "FM100 trung bình",
        "avg_fm1000": "FM1000 trung bình", "avg_tmmx": "Nhiệt độ tối đa trung bình",
        "avg_pr": "Lượng mưa trung bình",
    }
    available_metrics = [k for k in metric_options if k in filtered.columns]
    metric = st.selectbox("Chỉ số môi trường", available_metrics,
                          format_func=lambda x: metric_options[x], key="forest_metric")
    a, b = st.columns(2)
    with a:
        fig = px.line(filtered, x="date", y=metric, title=metric_options[metric],
                      labels={"date": "Ngày", metric: metric_options[metric]})
        fig.update_layout(height=340)
        st.plotly_chart(fig, use_container_width=True)
    with b:
        if "hms_detection_count" in filtered.columns:
            fig = px.bar(filtered, x="date", y="hms_detection_count",
                         title="HMS detection đã ghi nhận",
                         labels={"date": "Ngày", "hms_detection_count": "Detection"})
            fig.update_layout(height=340)
            st.plotly_chart(fig, use_container_width=True)
    st.subheader("Station thuộc Forest")
    if run:
        stations = query_station_predictions(run, forest_id=selected_forest, limit=50000)
        if not stations.empty:
            stations = add_risk_band(stations)
            st.dataframe(
                stations[["station_id", "risk_score", "Mức rủi ro", "latitude", "longitude"]]
                .rename(columns={"station_id": "Station ID", "risk_score": "Điểm rủi ro",
                                 "latitude": "Latitude", "longitude": "Longitude"}),
                use_container_width=True, hide_index=True,
            )
        else:
            st.info("Không có prediction station trong run đang chọn.")
    else:
        st.info("Chưa có prediction run để hiển thị điểm rủi ro station.")


# ---------------------------------------------------------------------
# 7. MODULE 4 - STATION MANAGEMENT
# ---------------------------------------------------------------------
def page_station_management() -> None:
    st.title("Quản lý trạm")
    st.caption("Theo dõi trạng thái gửi dữ liệu, kiểm tra chất lượng bản ghi và vị trí trạm theo ngày.")
    source = find_station_daily_source()
    if source is None:
        st.error("Không tìm thấy Silver station-day parquet có station_id, date, latitude, longitude và các biến thời tiết. Không thể xác định trạm mất bản ghi theo ngày chỉ từ bảng gold_station_latest (bảng này chỉ là snapshot mới nhất).")
        st.info("Kiểm tra thư mục data/silver; file station-date cần có tối thiểu station_id, date, latitude, longitude và một số cột thời tiết như tmmx, erc, vpd hoặc fm100.")
        return
    cols = parquet_columns(str(source))
    c1, c2, c3 = st.columns([1, 1, 1])
    with c1:
        gacc = st.selectbox("Khu vực GACC", region_options, format_func=gacc_display, key="station_gacc")
    forest_df = get_forest_names(None if gacc == "Tất cả" else gacc)
    forest_names = forest_display_map(forest_df)
    forest_opts = ["Tất cả"] + sorted(forest_names.keys())
    with c2:
        forest_label = st.selectbox("Khu rừng", forest_opts, key="station_forest")
    forest = {v:k for k,v in forest_names.items()}.get(forest_label) if forest_label != "Tất cả" else None
    min_d, max_d = date_bounds_for_path(source, "date")
    if min_d is None:
        st.warning("Không xác định được ngày trong bảng station-day.")
        return
    with c3:
        selected_date = st.date_input("Ngày kiểm tra", value=max_d.date(), min_value=min_d.date(), max_value=max_d.date(), key="station_date")
    dim = FILES["station_latest"]
    filters = ["CAST(d.date AS DATE) = ?"]
    params: list[Any] = [str(selected_date)]
    if gacc != "Tất cả":
        filters.append("d.gacc_id = ?"); params.append(gacc)
    if forest:
        filters.append("d.forest_id = ?"); params.append(forest)
    # Station universe from dimension; left join the selected day's records to identify missing stations.
    weather_cols = [c for c in ["tmmx", "tmmn", "pr", "rmax", "rmin", "fm100", "fm1000", "erc", "vpd", "bi"] if c in cols]
    select_weather = ", ".join([f"d.{c}" for c in weather_cols])
    if select_weather:
        select_weather = ", " + select_weather
    q = f"""
      WITH universe AS (
        SELECT station_id, forest_id, gacc_id, latitude, longitude
        FROM read_parquet({sql_path(dim)})
        WHERE (? = 'Tất cả' OR gacc_id = ?) AND (? IS NULL OR forest_id = ?)
      ), daily AS (
        SELECT * FROM read_parquet({sql_path(source)}) WHERE CAST(date AS DATE) = ?
      )
      SELECT u.station_id, u.forest_id, u.gacc_id, u.latitude, u.longitude,
             d.date {select_weather},
             CASE WHEN d.station_id IS NULL THEN 'Không có bản ghi' ELSE 'Có bản ghi' END AS record_status
      FROM universe u LEFT JOIN daily d ON u.station_id = d.station_id
      ORDER BY u.station_id
    """
    # Use positional filters in CTEs (region, forest, date).
    args = [gacc, gacc, forest, forest, str(selected_date)]
    records = read_parquet_sql(q, tuple(args))
    if records.empty:
        st.info("Không có station trong phạm vi đã chọn.")
        return
    records["quality_status"] = records.apply(
        lambda r: "Không có bản ghi" if r["record_status"] == "Không có bản ghi" else classify_station_record(r), axis=1
    )
    valid_n = int((records["quality_status"] == "Hợp lệ").sum())
    missing_n = int((records["quality_status"] == "Không có bản ghi").sum())
    invalid_n = int((records["quality_status"] == "Không hợp lệ").sum())
    show_kpis([
        ("Tổng số trạm", fmt_int(len(records)), None),
        ("Có bản ghi hợp lệ", fmt_int(valid_n), None),
        ("Không có bản ghi", fmt_int(missing_n), "Không gửi dữ liệu trong ngày"),
        ("Bản ghi bất thường", fmt_int(invalid_n), "Sai miền giá trị hoặc mâu thuẫn logic"),
    ])
    st.subheader("Bản đồ trạng thái trạm")
    mapped = records.dropna(subset=["latitude", "longitude"]).copy()
    mapped["color"] = mapped["quality_status"].map({
        "Hợp lệ": [46, 160, 90, 210], "Không có bản ghi": [235, 185, 55, 220], "Không hợp lệ": [210, 55, 65, 230]
    })
    if HAS_PYDECK and not mapped.empty:
        layer = pdk.Layer("ScatterplotLayer", data=mapped, get_position="[longitude, latitude]",
                          get_fill_color="color", get_radius=3000, radius_min_pixels=3,
                          radius_max_pixels=10, pickable=True)
        view = pdk.ViewState(latitude=float(mapped.latitude.median()), longitude=float(mapped.longitude.median()), zoom=3.2)
        tip = {"html":"<b>Station:</b> {station_id}<br/><b>Forest:</b> {forest_id}<br/><b>Trạng thái:</b> {quality_status}",
               "style":{"backgroundColor":"#172B4D","color":"white"}}
        st.pydeck_chart(pdk.Deck(layers=[layer], initial_view_state=view, tooltip=tip), use_container_width=True)
    elif not mapped.empty:
        st.map(mapped.rename(columns={"latitude":"lat","longitude":"lon"})[["lat","lon"]])
    st.subheader("Các bản ghi bất thường trong ngày")
    invalid = records[records.quality_status == "Không hợp lệ"].copy()
    if invalid.empty:
        st.success("Không phát hiện bản ghi bất thường theo các luật kiểm tra hiện tại.")
    else:
        st.dataframe(invalid.head(5000), use_container_width=True, hide_index=True)
    st.subheader("Tổng hợp trạng thái bản ghi")
    counts = pd.DataFrame({"Trạng thái":["Hợp lệ","Không có bản ghi","Không hợp lệ"], "Số trạm":[valid_n,missing_n,invalid_n]})
    c1, c2 = st.columns(2)
    with c1:
        fig = px.bar(counts, x="Trạng thái", y="Số trạm", color="Trạng thái",
                     color_discrete_map={"Hợp lệ":"#2E9D62","Không có bản ghi":"#E6B84A","Không hợp lệ":"#D64545"})
        fig.update_layout(height=360, showlegend=False)
        st.plotly_chart(fig, use_container_width=True)
    with c2:
        fig = px.pie(counts, names="Trạng thái", values="Số trạm",
                     color="Trạng thái", color_discrete_map={"Hợp lệ":"#2E9D62","Không có bản ghi":"#E6B84A","Không hợp lệ":"#D64545"})
        fig.update_layout(height=360)
        st.plotly_chart(fig, use_container_width=True)
    st.subheader("Số trạm có gửi dữ liệu theo thời gian")

    chart_region = st.selectbox(
        "Khu vực GACC của biểu đồ",
        region_options,
        format_func=gacc_display,
        key="station_history_gacc",
    )
    chart_forest_df = get_forest_names(None if chart_region == "Tất cả" else chart_region)
    chart_forest_names = forest_display_map(chart_forest_df)
    chart_forest_options = ["Tất cả"] + sorted(chart_forest_names.keys())
    chart_forest_label = st.selectbox(
        "Khu rừng của biểu đồ",
        chart_forest_options,
        key="station_history_forest",
    )
    chart_forest = (
        {v: k for k, v in chart_forest_names.items()}.get(chart_forest_label)
        if chart_forest_label != "Tất cả" else None
    )

    c1, c2 = st.columns(2)
    with c1:
        chart_start = st.date_input(
            "Từ ngày",
            min_d.date(),
            min_value=min_d.date(),
            max_value=max_d.date(),
            key="station_chart_start",
        )
    with c2:
        chart_end = st.date_input(
            "Đến ngày",
            max_d.date(),
            min_value=min_d.date(),
            max_value=max_d.date(),
            key="station_chart_end",
        )

    if chart_start <= chart_end:
        dim_path = FILES["station_latest"]
        hist_filters = ["CAST(d.date AS DATE) BETWEEN ? AND ?"]
        hist_args: list[Any] = [str(chart_start), str(chart_end)]
        if chart_region != "Tất cả":
            hist_filters.append("s.gacc_id = ?")
            hist_args.append(chart_region)
        if chart_forest:
            hist_filters.append("s.forest_id = ?")
            hist_args.append(chart_forest)

        hist_q = f"""
            SELECT
                CAST(d.date AS DATE) AS date,
                COUNT(DISTINCT d.station_id) AS stations_reporting
            FROM read_parquet({sql_path(source)}) AS d
            INNER JOIN read_parquet({sql_path(dim_path)}) AS s
                ON CAST(d.station_id AS VARCHAR) = CAST(s.station_id AS VARCHAR)
            WHERE {' AND '.join(hist_filters)}
            GROUP BY CAST(d.date AS DATE)
            ORDER BY date
        """
        hist = read_parquet_sql(hist_q, tuple(hist_args))
        if not hist.empty:
            fig = px.bar(
                hist,
                x="date",
                y="stations_reporting",
                labels={"date": "Ngày", "stations_reporting": "Số trạm gửi dữ liệu"},
                title="Số trạm có bản ghi theo ngày",
            )
            fig.update_layout(height=360)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Không có bản ghi trong phạm vi khu vực, khu rừng và thời gian đã chọn.")
    else:
        st.error("Ngày bắt đầu phải nhỏ hơn hoặc bằng ngày kết thúc.")


def date_bounds_for_path(path: Path, column: str = "date") -> tuple[Optional[pd.Timestamp], Optional[pd.Timestamp]]:
    if not path.exists(): return None, None
    q = f"SELECT MIN(CAST({column} AS DATE)) min_date, MAX(CAST({column} AS DATE)) max_date FROM read_parquet({sql_path(path)})"
    df = read_parquet_sql(q)
    if df.empty or pd.isna(df.iloc[0].min_date): return None, None
    return pd.to_datetime(df.iloc[0].min_date), pd.to_datetime(df.iloc[0].max_date)


# ---------------------------------------------------------------------
# 8. MODULE 5 - ALERTS
# ---------------------------------------------------------------------
def page_alerts() -> None:
    st.title("Cảnh báo dự đoán")
    st.caption("Danh sách station được ưu tiên kiểm tra dựa trên điểm rủi ro của mô hình.")
    run = get_selected_run()
    render_prediction_notice(run)
    if not run:
        return
    c1, c2, c3 = st.columns([1, 1, 1.2])
    with c1:
        gacc = st.selectbox("Khu vực GACC", region_options, format_func=gacc_display, key="alert_gacc")
    forests = get_forest_names(None if gacc == "Tất cả" else gacc)
    forest_opts = ["Tất cả"] + (sorted(forests["forest_id"].dropna().astype(str).tolist()) if not forests.empty else [])
    with c2:
        alert_forest_names = forest_display_map(forests)
        forest = st.selectbox(
            "Khu rừng", forest_opts,
            format_func=lambda x: forest_display(x, alert_forest_names),
            key="alert_forest",
        )
    with c3:
        bands = st.multiselect("Mức rủi ro", RISK_BANDS, default=["Rất cao", "Cao"], key="alert_bands")
    search = st.text_input("Tìm Station ID", key="alert_search")
    alerts = query_station_predictions(run, gacc, forest, bands, search, limit=150000)
    if alerts.empty:
        st.info("Không có station phù hợp với điều kiện lọc.")
        return
    alerts = add_risk_band(alerts)
    high_count = int(alerts["Mức rủi ro"].isin(["Cao", "Rất cao"]).sum())
    very_high_count = int((alerts["Mức rủi ro"] == "Rất cao").sum())
    show_kpis([
        ("Station trong danh sách", fmt_int(len(alerts)), None),
        ("Rất cao", fmt_int(very_high_count), None),
        ("Cao và rất cao", fmt_int(high_count), None),
        ("Điểm rủi ro cao nhất", fmt_num(alerts["risk_score"].max()), None),
    ])
    st.warning(
        "Đây là danh sách ưu tiên kiểm tra dựa trên điểm rủi ro mô hình. "
        "Điểm dự đoán không xác nhận có cháy. Cần đối chiếu nguồn quan sát và kiểm tra thực địa."
    )
    display = alerts[[
        "risk_score", "Mức rủi ro", "station_id", "forest_id", "gacc_name",
        "prediction_as_of_date", "prediction_horizon_days", "model_version",
        "risk_flag_at_validation_threshold",
    ]].rename(columns={
        "risk_score": "Điểm rủi ro", "Mức rủi ro": "Mức",
        "station_id": "Station ID", "forest_id": "Forest", "gacc_name": "GACC",
        "prediction_as_of_date": "Ngày as-of", "prediction_horizon_days": "Horizon (ngày)",
        "model_version": "Model", "risk_flag_at_validation_threshold": "Vượt ngưỡng validation",
    })
    st.subheader("Danh sách ưu tiên")
    st.dataframe(display.head(5000), use_container_width=True, hide_index=True)
    st.download_button(
        "Tải danh sách CSV",
        data=display.to_csv(index=False).encode("utf-8-sig"),
        file_name=f"wildfire_alerts_{run['as_of']}.csv",
        mime="text/csv",
    )
    st.caption("Danh sách được sắp xếp theo điểm rủi ro giảm dần. Không có workflow xác nhận/xử lý cảnh báo trong MVP.")


# ---------------------------------------------------------------------
# 9. MODULE 6 - ENVIRONMENT ANALYTICS
# ---------------------------------------------------------------------
ENV_METRIC_LABELS = {
    "avg_erc": ("ERC trung bình", "ERC", "high"),
    "max_erc": ("ERC lớn nhất", "ERC", "high"),
    "avg_fm100": ("FM100 trung bình", "FM100 (%)", "low"),
    "avg_fm1000": ("FM1000 trung bình", "FM1000 (%)", "low"),
    "avg_vpd": ("VPD trung bình", "VPD (kPa)", "high"),
    "max_vpd": ("VPD lớn nhất", "VPD (kPa)", "high"),
    "avg_bi": ("Burning Index trung bình", "BI", "high"),
    "avg_tmmx": ("Nhiệt độ tối đa trung bình", "Nhiệt độ (°C)", "high"),
    "avg_tmmn": ("Nhiệt độ tối thiểu trung bình", "Nhiệt độ (°C)", "high"),
    "avg_pr": ("Lượng mưa trung bình", "Lượng mưa (mm)", "low"),
    "avg_rmax": ("Độ ẩm tương đối cực đại trung bình", "RH (%)", "low"),
    "avg_rmin": ("Độ ẩm tương đối cực tiểu trung bình", "RH (%)", "low"),
    "avg_sph": ("Độ ẩm riêng trung bình", "kg/kg", "low"),
    "avg_srad": ("Bức xạ mặt trời trung bình", "W/m²", "high"),
    "avg_vs": ("Tốc độ gió trung bình", "Gió (m/s)", "high"),
    "avg_etr": ("Reference evapotranspiration", "mm/ngày", "high"),
    "avg_pet": ("Potential evapotranspiration", "mm/ngày", "high"),
}

# Fixed reference thresholds for the environment charts.
# Important: these are dashboard screening thresholds, not a replacement for
# locally approved NWS Red Flag criteria or NFDRS/PSA climatological breakpoints.
# GridMET variable units are documented by gridMET/pygridmet; temperature columns
# in this Gold dashboard are expected to have been converted to degrees Celsius.
ENV_FIXED_THRESHOLDS = {
    # key: (threshold, danger direction, explanation)
    "avg_erc": (70.0, "high", "Mốc sàng lọc ERC = 70. ERC là chỉ số NFDRS tương đối."),
    "max_erc": (70.0, "high", "Mốc sàng lọc ERC = 70. ERC là chỉ số NFDRS tương đối."),
    "avg_bi": (60.0, "high", "Mốc sàng lọc BI = 60 để đánh dấu giá trị cao trong dashboard; BI là chỉ số NFDRS tương đối, cần đối chiếu PSA/fuel model."),
    "avg_fm100": (7.0, "low", "≤7% được dùng làm mốc sàng lọc nhiên liệu chết khô; mức tới hạn thực tế phụ thuộc loại nhiên liệu và địa phương."),
    "avg_fm1000": (7.0, "low", "≤7% được dùng làm mốc sàng lọc nhiên liệu chết cỡ lớn khô; NWCG lưu ý mức tới hạn 1000-h cần phân tích dữ liệu cháy/khí tượng địa phương."),
    "avg_vpd": (2.0, "high", "≥2,0 kPa là mốc sàng lọc nhu cầu bốc thoát hơi cao; VPD mô tả khả năng khí quyển hút ẩm khỏi thực vật."),
    "max_vpd": (2.0, "high", "≥2,0 kPa là mốc sàng lọc nhu cầu bốc thoát hơi cao; VPD mô tả khả năng khí quyển hút ẩm khỏi thực vật."),
    "avg_tmmx": (42.0, "high", "≥42°C là mốc sàng lọc nóng trong dashboard, không phải tiêu chí Red Flag độc lập. NWS kết hợp nhiệt độ với RH, gió và độ khô nhiên liệu."),
    "avg_tmmn": (27.0, "high", "≥27°C là mốc sàng lọc đêm/nhiệt độ tối thiểu cao; không phải tiêu chí Red Flag độc lập."),
    "avg_pr": (0.05, "low", "≤0,05 mm/ngày được xem là gần như không có mưa trong dashboard. Đánh giá khô hạn còn cần tích lũy mưa nhiều ngày và trạng thái nhiên liệu."),
    "avg_rmax": (20.0, "low", "≤20% RH cực đại là điều kiện không phục hồi ẩm rất khô; ngưỡng Red Flag thực tế thay đổi theo kế hoạch tác nghiệp địa phương."),
    "avg_rmin": (15.0, "low", "≤15% RH cực tiểu là mốc phổ biến trong nhiều tiêu chí Red Flag; NWS yêu cầu kết hợp với gió và nhiên liệu khô, và ngưỡng thay đổi theo địa phương."),
    "avg_sph": (0.004, "low", "≤0,004 kg/kg là mốc sàng lọc không khí có độ ẩm riêng thấp; không có ngưỡng cháy rừng phổ quát cho specific humidity, cần đọc cùng nhiệt độ/VPD."),
    "avg_srad": (300.0, "high", "≥300 W/m² là mốc sàng lọc bức xạ trung bình ngày cao; bức xạ là tác nhân làm khô, không phải tiêu chí cảnh báo cháy độc lập."),
    "avg_vs": (13.4, "high", "≥13,4 m/s tương đương 20 mph."),
    "avg_etr": (6.0, "high", "≥6 mm/ngày là mốc sàng lọc nhu cầu bốc thoát hơi tham chiếu cao; không phải ngưỡng cháy chính thức."),
    "avg_pet": (6.0, "high", "≥6 mm/ngày là mốc sàng lọc bốc thoát hơi tiềm năng cao; không phải ngưỡng cháy chính thức."),
}


def page_environment() -> None:
    st.title("Phân tích các chỉ số môi trường")
    st.caption("So sánh toàn bộ khu vực hoặc các khu rừng thuộc khu vực được chọn; vùng an toàn hiển thị xanh, vượt ngưỡng cảnh báo hiển thị đỏ.")
    level = st.radio("Cấp phân tích", ["Khu vực GACC", "Khu rừng"], horizontal=True, key="env_level")
    table_key = "region_daily" if level == "Khu vực GACC" else "forest_daily"
    id_col = "gacc_id" if level == "Khu vực GACC" else "forest_id"
    name_col = "gacc_name" if level == "Khu vực GACC" else "forest_name"
    path = FILES[table_key]
    min_d, max_d = date_bounds(table_key)
    if min_d is None:
        st.warning("Không xác định được khoảng ngày của dữ liệu."); return
    c1,c2=st.columns(2)
    with c1: start=st.date_input("Từ ngày",min_d.date(),min_value=min_d.date(),max_value=max_d.date(),key="env_start")
    with c2: end=st.date_input("Đến ngày",max_d.date(),min_value=min_d.date(),max_value=max_d.date(),key="env_end")
    if start>end: st.error("Ngày bắt đầu phải nhỏ hơn hoặc bằng ngày kết thúc."); return
    selected_region=st.selectbox("Khu vực GACC",region_options,format_func=gacc_display,key="env_region_filter")
    forests=get_forest_names(None if selected_region=="Tất cả" else selected_region)
    forest_names=forest_display_map(forests)
    if level=="Khu rừng":
        forest_options=["Tất cả"]+sorted(forest_names.keys())
        forest_label=st.selectbox("Khu rừng",forest_options,key="env_forest_filter")
        selected_forest={v:k for k,v in forest_names.items()}.get(forest_label) if forest_label!="Tất cả" else None
    else: selected_forest=None
    available_cols=parquet_columns(str(path))
    metric_options={k:v for k,v in ENV_METRIC_LABELS.items() if k in available_cols}
    if not metric_options:
        st.error("Không tìm thấy cột chỉ số môi trường phù hợp trong bảng Gold daily."); return
    metric=st.selectbox("Chỉ số môi trường",list(metric_options),format_func=lambda x:metric_options[x][0],key="env_metric")
    label,unit,direction=metric_options[metric]
    filters=["CAST(date AS DATE) BETWEEN ? AND ?"]
    args: list[Any]=[str(start),str(end)]

    # region_daily có gacc_id; forest_daily không có gacc_id.
    # Với cấp khu rừng, lọc GACC thông qua danh sách forest_id đã lấy
    # từ get_forest_names(selected_region), sau đó lọc trực tiếp trên forest_daily.
    if selected_region != "Tất cả":
        if level == "Khu vực GACC":
            filters.append("gacc_id = ?")
            args.append(selected_region)
        else:
            region_forest_ids = forests["forest_id"].dropna().astype(str).unique().tolist() if not forests.empty else []
            if not region_forest_ids:
                st.info("Không có khu rừng thuộc khu vực GACC đã chọn.")
                return
            filters.append(f"forest_id IN ({','.join(['?'] * len(region_forest_ids))})")
            args.extend(region_forest_ids)

    if selected_forest:
        filters.append("forest_id = ?")
        args.append(selected_forest)

    q=f"SELECT CAST(date AS DATE) AS date, {id_col} AS entity_id, {name_col} AS entity_name, {metric} AS metric_value FROM read_parquet({sql_path(path)}) WHERE {' AND '.join(filters)} ORDER BY date"
    df=read_parquet_sql(q,tuple(args))
    if df.empty: st.info("Không có dữ liệu trong khoảng thời gian đã chọn."); return
    if level=="Khu rừng" and selected_forest:
        trend=df.groupby("date",as_index=False).agg(metric_value=("metric_value","mean"))
    else:
        trend=df.groupby("date",as_index=False).agg(metric_value=("metric_value","mean"))
    # Use a fixed, explicit reference for each metric. Never derive a threshold
    # from the selected date window or from historical quantiles.
    if metric not in ENV_FIXED_THRESHOLDS:
        st.warning("Chưa có ngưỡng tham chiếu được cấu hình cho chỉ số này.")
        return
    threshold, direction, threshold_note = ENV_FIXED_THRESHOLDS[metric]
    danger=(trend.metric_value>=threshold) if direction=="high" else (trend.metric_value<=threshold)
    trend["segment"] = danger.map({True:"Vượt ngưỡng nguy hiểm",False:"Trong vùng an toàn"})
    show_kpis([
        ("Trung bình",fmt_num(df.metric_value.mean()),unit),
        ("Cao nhất",fmt_num(df.metric_value.max()),unit),
        ("Thấp nhất",fmt_num(df.metric_value.min()),unit),
        ("Ngưỡng cảnh báo",fmt_num(threshold),unit),
    ])
    st.caption(f"{label}: {'nguy hiểm khi ≥ ngưỡng' if direction=='high' else 'nguy hiểm khi ≤ ngưỡng'} {fmt_num(threshold)} {unit}. {threshold_note}")
    fig = go.Figure()
    # Quy tắc nối:
    # 1) Chỉ nối hai điểm nếu ngày sau cách ngày trước đúng 1 ngày.
    # 2) Nếu thiếu ngày thì ngắt đường, không nối bắc qua khoảng trống.
    # 3) Màu đoạn nối lấy theo trạng thái của điểm NGÀY SAU (điểm đích).
    # 4) Màu marker vẫn thể hiện trạng thái của chính ngày đó.
    plot_data = trend[["date", "metric_value"]].copy()
    plot_data["date"] = pd.to_datetime(plot_data["date"])
    plot_data["danger"] = danger.to_numpy()
    plot_data = plot_data.sort_values("date").reset_index(drop=True)

    safe_x, safe_y = [], []
    danger_x, danger_y = [], []
    for i in range(1, len(plot_data)):
        prev_row = plot_data.iloc[i - 1]
        curr_row = plot_data.iloc[i]
        if (curr_row["date"] - prev_row["date"]).days != 1:
            continue

        # Màu đoạn nối phụ thuộc trạng thái của ngày sau.
        if bool(curr_row["danger"]):
            danger_x.extend([prev_row["date"], curr_row["date"], None])
            danger_y.extend([prev_row["metric_value"], curr_row["metric_value"], None])
        else:
            safe_x.extend([prev_row["date"], curr_row["date"], None])
            safe_y.extend([prev_row["metric_value"], curr_row["metric_value"], None])

    if danger_x:
        fig.add_trace(go.Scatter(
            x=danger_x, y=danger_y, mode="lines",
            name="Đoạn nối kết thúc ở ngày nguy hiểm",
            line=dict(color="#D64545", width=3),
            connectgaps=False,
            hoverinfo="skip",
        ))
    if safe_x:
        fig.add_trace(go.Scatter(
            x=safe_x, y=safe_y, mode="lines",
            name="Đoạn nối kết thúc ở ngày an toàn",
            line=dict(color="#2E9D62", width=2.5),
            connectgaps=False,
            hoverinfo="skip",
        ))

    # Marker mang màu theo trạng thái của chính ngày được ghi nhận.
    safe_points = plot_data.loc[~plot_data["danger"]]
    danger_points = plot_data.loc[plot_data["danger"]]
    if not safe_points.empty:
        fig.add_trace(go.Scatter(
            x=safe_points["date"], y=safe_points["metric_value"],
            mode="markers", name="Ngày trong vùng an toàn",
            marker=dict(color="#2E9D62", size=6),
            hovertemplate="%{x|%d/%m/%Y}<br>Giá trị: %{y:.3f}<extra>Trong vùng an toàn</extra>",
        ))
    if not danger_points.empty:
        fig.add_trace(go.Scatter(
            x=danger_points["date"], y=danger_points["metric_value"],
            mode="markers", name="Ngày vượt ngưỡng",
            marker=dict(color="#D64545", size=8),
            hovertemplate="%{x|%d/%m/%Y}<br>Giá trị: %{y:.3f}<extra>Vượt ngưỡng</extra>",
        ))
    fig.add_hline(y=threshold,line_dash="dash",line_color="#D64545",annotation_text=f"Ngưỡng: {threshold:.3g}")
    fig.update_layout(title=label,height=430,xaxis_title="Ngày",yaxis_title=unit,margin=dict(l=10,r=10,t=45,b=10))
    st.plotly_chart(fig,use_container_width=True)

    # Count distinct stations that crossed the selected metric threshold at
    # least once during the selected date range. Station-to-GACC/forest
    # membership comes from gold_station_latest; daily values come from Silver.
    st.subheader("Số lượng trạm vượt ngưỡng theo khu vực / khu rừng")
    station_source = find_station_daily_source()
    raw_metric_columns = {
        "avg_erc": "erc", "max_erc": "erc", "avg_fm100": "fm100",
        "avg_fm1000": "fm1000", "avg_vpd": "vpd", "max_vpd": "vpd",
        "avg_bi": "bi", "avg_tmmx": "tmmx", "avg_tmmn": "tmmn",
        "avg_pr": "pr", "avg_rmax": "rmax", "avg_rmin": "rmin",
        "avg_sph": "sph", "avg_srad": "srad", "avg_vs": "vs",
        "avg_etr": "etr", "avg_pet": "pet",
    }
    raw_metric = raw_metric_columns.get(metric)
    station_dim = FILES["station_latest"]

    if station_source is None or raw_metric is None:
        st.warning("Không tìm thấy dữ liệu Silver station-day để tính số trạm vượt ngưỡng.")
    else:
        station_source_cols = set(parquet_columns(str(station_source)))
        if raw_metric not in station_source_cols:
            st.warning(
                f"Bảng Silver station-day không có cột '{raw_metric}', "
                "nên chưa thể tính số trạm vượt ngưỡng cho chỉ số này."
            )
        else:
            # The daily source may not contain GACC/forest identifiers.
            # Use the audited station dimension for those assignments.
            scope_filters = ["(? = 'Tất cả' OR s.gacc_id = ?)"]
            scope_args: list[Any] = [selected_region, selected_region]
            if selected_forest:
                scope_filters.append("s.forest_id = ?")
                scope_args.append(selected_forest)

            comparison = ">=" if direction == "high" else "<="
            count_query = f"""
                WITH station_scope AS (
                    SELECT DISTINCT s.station_id, s.gacc_id, s.forest_id
                    FROM read_parquet({sql_path(station_dim)}) s
                    WHERE {' AND '.join(scope_filters)}
                ),
                crossed_stations AS (
                    SELECT DISTINCT d.station_id
                    FROM read_parquet({sql_path(station_source)}) d
                    WHERE CAST(d.date AS DATE) BETWEEN ? AND ?
                      AND TRY_CAST(d.{raw_metric} AS DOUBLE) {comparison} ?
                )
                SELECT
                    s.{'gacc_id' if level == 'Khu vực GACC' else 'forest_id'} AS entity_id,
                    COUNT(DISTINCT s.station_id) AS station_count
                FROM station_scope s
                INNER JOIN crossed_stations c ON c.station_id = s.station_id
                WHERE s.{'gacc_id' if level == 'Khu vực GACC' else 'forest_id'} IS NOT NULL
                GROUP BY entity_id
                ORDER BY station_count DESC
            """
            count_args = tuple(scope_args + [str(start), str(end), float(threshold)])
            station_counts = read_parquet_sql(count_query, count_args)

            if station_counts.empty:
                st.info("Không có trạm nào vượt ngưỡng của chỉ số này trong khoảng thời gian đã chọn.")
            else:
                if level == "Khu vực GACC":
                    station_counts["entity_name"] = station_counts["entity_id"].astype(str).map(
                        lambda x: region_label_map.get(x, x)
                    )
                    chart_title = f"Số trạm có {label} vượt ngưỡng theo khu vực GACC"
                else:
                    forest_name_map = forest_display_map(forests)
                    station_counts["entity_name"] = station_counts["entity_id"].astype(str).map(
                        lambda x: forest_name_map.get(x, x)
                    )
                    chart_title = f"Số trạm có {label} vượt ngưỡng theo khu rừng"

                count_fig = px.bar(
                    station_counts.sort_values("station_count", ascending=True),
                    x="station_count", y="entity_name", orientation="h",
                    labels={"station_count": "Số lượng trạm", "entity_name": "Khu vực / Khu rừng"},
                    title=chart_title,
                    text="station_count",
                )
                count_fig.update_layout(
                    height=max(350, min(800, 32 * len(station_counts))),
                    margin=dict(l=10, r=20, t=45, b=10),
                )
                count_fig.update_traces(textposition="outside", cliponaxis=False)
                st.plotly_chart(count_fig, use_container_width=True)
                st.caption(
                    f"Đếm station duy nhất có ít nhất một ngày vượt ngưỡng "
                    f"{'≥' if direction == 'high' else '≤'} {fmt_num(threshold)} {unit} "
                    f"trong khoảng {start.strftime('%d/%m/%Y')} – {end.strftime('%d/%m/%Y')}."
                )

    if selected_region=="Tất cả" and not selected_forest:
        st.subheader("So sánh theo khu vực / khu rừng")
        ranking=df.groupby(["entity_id","entity_name"],as_index=False).agg(metric_value=("metric_value","mean"))
        ranking=ranking.sort_values("metric_value",ascending=(direction=="low"))
        fig=px.bar(ranking,x="metric_value",y="entity_name",orientation="h",title=f"Xếp hạng {label}")
        fig.update_layout(height=max(380,min(850,25*len(ranking))))
        st.plotly_chart(fig,use_container_width=True)
    elif selected_region!="Tất cả" and level=="Khu rừng" and not selected_forest:
        st.subheader(f"So sánh các khu rừng thuộc {gacc_display(selected_region)}")
        ranking=df.groupby(["entity_id","entity_name"],as_index=False).agg(metric_value=("metric_value","mean"))
        ranking=ranking.sort_values("metric_value",ascending=(direction=="low"))
        fig=px.bar(ranking,x="metric_value",y="entity_name",orientation="h",title=f"Xếp hạng {label}")
        fig.update_layout(height=max(380,min(850,25*len(ranking))))
        st.plotly_chart(fig,use_container_width=True)


# ---------------------------------------------------------------------
# 10. FOOTER / ROUTER
# ---------------------------------------------------------------------
if page == "Tổng quan khu vực":
    page_overview()
elif page == "Bản đồ dự đoán":
    page_prediction_map()
elif page == "Quản lý trạm":
    page_station_management()
elif page == "Phân tích môi trường":
    page_environment()

st.divider()

