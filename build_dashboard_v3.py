
"""Build the complete V3 Dashboard from the existing application.

Preserves existing pages and functions, replacing only:
- Data-source configuration for MinIO V3
- Spark Parquet dataset path handling
- Prediction queries and 7-day dates
- Broken forest selectors
- Station management based on audited DQ flags
- A few compatibility issues in the existing charts

The original dashboard is never modified.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

SOURCE = next(
    (
        p for p in [
            Path("wildfire_dashboard.py"),
            Path("wildfire_dashboard(3).py"),
        ]
        if p.exists()
    ),
    None,
)

if SOURCE is None:
    raise FileNotFoundError(
        "Place this script beside wildfire_dashboard.py"
    )

OUTPUT = Path("wildfire_dashboard_v3.py")
source = SOURCE.read_text(encoding="utf-8-sig")


# -------------------------------------------------------------------
# 1. Replace legacy data bootstrap with current V3 sources.
# -------------------------------------------------------------------

bootstrap = r'''
# Wildfire V3 data access. Original UI and business pages are preserved.
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "src"))

from dotenv import load_dotenv
load_dotenv(HERE / ".env", override=False)

SOURCE_MODE = os.getenv(
    "WILDFIRE_DASHBOARD_SOURCE", "minio"
).strip().lower()

if SOURCE_MODE not in ("minio", "local"):
    raise ValueError(
        "WILDFIRE_DASHBOARD_SOURCE must be minio or local"
    )


def _local_workspace():
    configured = os.getenv("WILDFIRE_DASHBOARD_ROOT")
    if configured:
        return Path(configured).resolve()

    configured = os.getenv("REBUILD_WORKSPACE")
    if configured and (Path(configured) / "data").is_dir():
        return Path(configured).resolve()

    if (Path("/workspace") / "data").is_dir():
        return Path("/workspace")

    return HERE


@st.cache_resource(ttl=300, show_spinner="Đang đồng bộ dữ liệu Gold V3")
def _prepare_minio_cache():
    import boto3
    from botocore.config import Config

    cache = Path(
        os.getenv(
            "WILDFIRE_DASHBOARD_CACHE",
            str(HERE / ".dashboard_cache_v3"),
        )
    ).resolve()

    cache.mkdir(parents=True, exist_ok=True)

    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv(
            "S3_ENDPOINT", "http://minio:9000"
        ),
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(
            s3={"addressing_style": "path"},
            retries={"max_attempts": 4, "mode": "standard"},
            connect_timeout=15,
            read_timeout=120,
        ),
    )

    return cache, s3


def _sync_dataset(layer, relative):
    """Download only the requested serving dataset.

    MinIO remains authoritative. Cache changes are detected using
    remote ETag/size as freshness indicators, not as SHA-256.
    """
    if SOURCE_MODE != "minio":
        return

    cache, s3 = _prepare_minio_cache()
    bucket = "wildfire-" + layer

    prefix = relative.rstrip("/")

    index_file = cache / ".remote_object_index.json"

    if index_file.exists():
        try:
            index = json.loads(
                index_file.read_text(encoding="utf-8")
            )
        except (ValueError, OSError):
            index = {}
    else:
        index = {}

    paginator = s3.get_paginator("list_objects_v2")
    found = 0

    for page in paginator.paginate(
        Bucket=bucket,
        Prefix=prefix,
    ):
        for obj in page.get("Contents", []):
            key = obj["Key"]

            if not (
                key == prefix
                or key == prefix + ".parquet"
                or key.startswith(prefix + "/")
                or key.startswith(prefix + ".parquet/")
            ):
                continue

            if key.endswith("/"):
                continue

            name = key.split("/")[-1]

            if name.startswith((".", "_")):
                continue

            if name.endswith(".crc"):
                continue

            found += 1

            destination = cache / "data" / layer / key
            token = f"{bucket}/{key}"
            remote_state = {
                "etag": obj.get("ETag"),
                "size": int(obj["Size"]),
            }

            if (
                destination.is_file()
                and destination.stat().st_size == remote_state["size"]
                and index.get(token) == remote_state
            ):
                continue

            destination.parent.mkdir(
                parents=True,
                exist_ok=True,
            )

            temp = destination.with_name(
                destination.name + ".downloading"
            )

            try:
                s3.download_file(
                    bucket, key, str(temp)
                )

                if temp.stat().st_size != remote_state["size"]:
                    raise IOError(
                        f"Download size mismatch: {token}"
                    )

                temp.replace(destination)
            finally:
                if temp.exists():
                    temp.unlink()

            index[token] = remote_state

            tmp_index = index_file.with_suffix(".tmp")
            tmp_index.write_text(
                json.dumps(index, sort_keys=True),
                encoding="utf-8",
            )
            tmp_index.replace(index_file)

    if found == 0:
        raise FileNotFoundError(
            f"No published dataset at s3://{bucket}/{prefix}"
        )


def _dataset(layer, relative):
    root = PROJECT_ROOT / "data" / layer
    path = root / relative

    if path.exists():
        return path

    suffix_path = Path(str(path) + ".parquet")

    if suffix_path.exists():
        return suffix_path

    return path


if SOURCE_MODE == "minio":
    PROJECT_ROOT, _s3_client = _prepare_minio_cache()

    _gold_core = [
        "serving_v2/gold_system_overview",
        "serving_v2/gold_region_overview",
        "serving_v2/gold_forest_overview",
        "serving_v2/gold_region_daily",
        "serving_v2/gold_forest_daily",
        "serving_v2/gold_region_monthly",
        "serving_v2/gold_station_latest",
        "serving_v2/gold_prediction_region",
        "serving_v2/gold_prediction_forest",
        "serving_v2/prediction/gold_prediction_station_historical",
        "dashboard/gold_fire_hotspots",
    ]

    for relative in _gold_core:
        _sync_dataset("gold", relative)

    for relative in (
        "dashboard_v2/dim_region.geojson",
        "dashboard_v2/dim_forest.geojson",
    ):
        _sync_dataset("silver", relative)

else:
    PROJECT_ROOT = _local_workspace()

GOLD_ROOT = PROJECT_ROOT / "data" / "gold" / "serving_v2"
SILVER_DASH_ROOT = (
    PROJECT_ROOT / "data" / "silver" / "dashboard_v2"
)

FILES = {
    "system": _dataset("gold", "serving_v2/gold_system_overview"),
    "region_overview": _dataset("gold", "serving_v2/gold_region_overview"),
    "forest_overview": _dataset("gold", "serving_v2/gold_forest_overview"),
    "region_daily": _dataset("gold", "serving_v2/gold_region_daily"),
    "forest_daily": _dataset("gold", "serving_v2/gold_forest_daily"),
    "region_monthly": _dataset("gold", "serving_v2/gold_region_monthly"),
    "station_latest": _dataset("gold", "serving_v2/gold_station_latest"),
    "prediction_region": _dataset("gold", "serving_v2/gold_prediction_region"),
    "prediction_forest": _dataset("gold", "serving_v2/gold_prediction_forest"),
    "prediction_station": _dataset(
        "gold",
        "serving_v2/prediction/gold_prediction_station_historical",
    ),
    "hms_hotspots": _dataset(
        "gold", "dashboard/gold_fire_hotspots"
    ),
}

GEO_FILES = {
    "region": _dataset(
        "silver", "dashboard_v2/dim_region.geojson"
    ),
    "forest": _dataset(
        "silver", "dashboard_v2/dim_forest.geojson"
    ),
}


def _quality_source():
    if SOURCE_MODE == "minio":
        _sync_dataset(
            "gold",
            "serving_v2/gold_station_weather_quality_daily",
        )

    return _dataset(
        "gold",
        "serving_v2/gold_station_weather_quality_daily",
    )
'''

start = source.index("HERE = Path(__file__).resolve().parent")
end = source.index(
    "# ---------------------------------------------------------------------\n"
    "# 2. DATA ACCESS",
    start,
)

source = source[:start] + bootstrap + "\n\n" + source[end:]


# -------------------------------------------------------------------
# 2. Safely replace individual functions using the Python AST.
# -------------------------------------------------------------------

tree = ast.parse(source)

nodes = {
    node.name: node
    for node in tree.body
    if isinstance(node, ast.FunctionDef)
}

changes = {}


def replace_function(name, replacement):
    if name not in nodes:
        raise RuntimeError(
            f"Expected dashboard function missing: {name}"
        )

    node = nodes[name]

    changes[name] = (
        node.lineno - 1,
        node.end_lineno,
        replacement.strip("\n") + "\n\n",
    )


replace_function("sql_path", r'''
def sql_path(path: Path) -> str:
    """Support standalone Parquet and Spark partitioned directories."""
    path = Path(path).resolve()

    if path.is_dir():
        path = path / "**" / "*.parquet"

    return "'" + str(path).replace("\\", "/").replace("'", "''") + "'"
''')


replace_function("inspect_data_files", r'''
@st.cache_data(show_spinner=False, ttl=300)
def inspect_data_files() -> dict[str, Any]:
    result = {"files": {}, "missing": []}

    for key, path in FILES.items():
        exists = path.exists()
        result["files"][key] = {
            "path": str(path),
            "exists": exists,
        }
        if not exists:
            result["missing"].append(
                (key, str(path))
            )

    for key, path in GEO_FILES.items():
        result["files"]["geo_" + key] = {
            "path": str(path),
            "exists": path.exists(),
        }

    return result
''')


replace_function("query_station_predictions", r'''
def query_station_predictions(
    run: dict,
    gacc_id: Optional[str] = None,
    forest_id: Optional[str] = None,
    bands: Optional[list[str]] = None,
    search: Optional[str] = None,
    limit: Optional[int] = 100000,
) -> pd.DataFrame:
    path = FILES["prediction_station"]

    if not path.exists():
        return pd.DataFrame()

    columns = set(parquet_columns(str(path)))

    threshold = (
        "risk_threshold"
        if "risk_threshold" in columns
        else "threshold"
    )

    if threshold not in columns:
        raise RuntimeError(
            "Prediction threshold is missing from Gold V3"
        )

    where = [prediction_filter_sql()]

    params = [
        run["as_of"],
        run["run_id"],
        run["model"],
        int(run["horizon"]),
    ]

    if gacc_id and gacc_id != "Tất cả":
        where.append("gacc_id = ?")
        params.append(gacc_id)

    if forest_id and forest_id != "Tất cả":
        where.append("forest_id = ?")
        params.append(forest_id)

    if bands is not None:
        if not bands:
            return pd.DataFrame()

        if len(bands) < len(RISK_BANDS):
            placeholders = ",".join("?" for _ in bands)
            where.append(
                f"{risk_band_expr()} IN ({placeholders})"
            )
            params.extend(bands)

    if search:
        where.append(
            "LOWER(CAST(station_id AS VARCHAR)) LIKE ?"
        )
        params.append(
            "%" + search.lower() + "%"
        )

    lim = f"LIMIT {int(limit)}" if limit else ""

    query = f"""
        SELECT
            station_id, date, forest_id,
            latitude, longitude, gacc_id, gacc_name,
            prediction_run_id,
            prediction_as_of_date,
            prediction_horizon_days,
            model_version, risk_score,
            {threshold} AS threshold,
            risk_flag_at_validation_threshold,
            risk_level_display_band
        FROM read_parquet({sql_path(path)})
        WHERE {' AND '.join(where)}
        ORDER BY risk_score DESC
        {lim}
    """

    return read_parquet_sql(
        query, tuple(params)
    )
''')


replace_function("query_prediction_summary", r'''
def query_prediction_summary(
    run: dict,
    gacc: str,
) -> pd.DataFrame:
    """Use the actual V3 station scores for each 7-day window."""
    path = FILES["prediction_station"]
    columns = set(parquet_columns(str(path)))

    threshold = (
        "risk_threshold"
        if "risk_threshold" in columns
        else "threshold"
    )

    if threshold not in columns:
        raise RuntimeError(
            "Missing model decision threshold"
        )

    where = [prediction_filter_sql()]

    params = [
        run["as_of"],
        run["run_id"],
        run["model"],
        int(run["horizon"]),
    ]

    group = "gacc_id, gacc_name"

    if gacc != "Tất cả":
        where.append("gacc_id = ?")
        params.append(gacc)
        group += ", forest_id"

    query = f"""
        SELECT
            {group},
            COUNT(DISTINCT station_id) AS station_count,
            AVG(risk_score) AS mean_score,
            QUANTILE_CONT(risk_score, 0.90) AS p90_score,
            MAX(risk_score) AS max_score,
            MAX({threshold}) AS validation_threshold,
            COUNT(DISTINCT CASE
                WHEN risk_score >= {threshold}
                THEN station_id
            END) AS above_threshold_count,
            COUNT(DISTINCT CASE
                WHEN COALESCE(
                    risk_flag_at_validation_threshold,
                    FALSE
                )
                THEN station_id
            END) AS validation_count,
            COUNT(DISTINCT CASE
                WHEN risk_score >= 0.70
                THEN station_id
            END) AS very_high_count
        FROM read_parquet({sql_path(path)})
        WHERE {' AND '.join(where)}
        GROUP BY {group}
        ORDER BY mean_score DESC
    """

    return read_parquet_sql(
        query, tuple(params)
    )
''')


replace_function("find_station_daily_source", r'''
def find_station_daily_source() -> Optional[Path]:
    """Read the complete, known Silver station-day dataset."""
    if SOURCE_MODE == "minio":
        _sync_dataset(
            "silver",
            "integrated/mart_station_daily",
        )

    path = _dataset(
        "silver",
        "integrated/mart_station_daily",
    )

    if path.exists():
        return path

    return None
''')


replace_function("render_prediction_notice", r'''
def render_prediction_notice(run: Optional[dict]) -> None:
    if not run:
        st.warning("Chưa có dữ liệu dự báo.")
        return

    as_of = pd.to_datetime(run["as_of"])
    first = as_of + pd.Timedelta(days=1)
    last = as_of + pd.Timedelta(
        days=int(run["horizon"])
    )

    st.caption(
        f"Ngày chốt dữ liệu: {as_of:%d/%m/%Y} · "
        f"Dự báo: {first:%d/%m/%Y}–{last:%d/%m/%Y} · "
        f"Model: {run['model']} · Run: {run['run_id']}. "
        "Điểm dự báo là proxy hoạt động HMS-FRP, "
        "không phải xác suất cháy rừng được xác minh."
    )
''')


# -------------------------------------------------------------------
# 3. Replace station management with audited Gold quality flags.
# -------------------------------------------------------------------

replace_function("page_station_management", r'''
def page_station_management() -> None:
    st.title("Quản lý trạm")
    st.caption(
        "Trạng thái dữ liệu dựa trên các flag Data Quality "
        "đã được tính trong Silver/Gold. "
        "Dashboard không tự áp dụng ngưỡng QC mới."
    )

    quality_path = _quality_source()

    if not quality_path.exists():
        st.error(
            "Không có gold_station_weather_quality_daily."
        )
        return

    cols = set(parquet_columns(str(quality_path)))

    if not {"station_id", "date"}.issubset(cols):
        st.error(
            "Quality Gold thiếu station_id hoặc date."
        )
        return

    # Only use stored QC flags. No additional value thresholds.
    flag_cols = sorted(
        c for c in cols
        if (
            c.startswith("qc_flag_")
            or c.startswith("qc_outlier_")
            or (
                ("forest" in c.lower())
                and (
                    "outlier" in c.lower()
                    or "spike" in c.lower()
                    or "flag" in c.lower()
                )
            )
            or c.startswith("qc_forest_")
        )
        and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", c)
        and not c.endswith(("_count", "_ratio"))
    )

    missing_flags = [
        c for c in flag_cols
        if "missing" in c.lower()
    ]
    invalid_flags = [
        c for c in flag_cols
        if c.startswith("qc_flag_")
        and "missing" not in c.lower()
        and "outlier" not in c.lower()
        and "spike" not in c.lower()
    ]
    outlier_flags = [
        c for c in flag_cols
        if "outlier" in c.lower()
    ]
    spike_flags = [
        c for c in flag_cols
        if "spike" in c.lower()
    ]

    if not flag_cols and "weather_missing_count" not in cols:
        st.error(
            "Không phát hiện các cột QC flag trong Gold. "
            "Không sử dụng phân loại suy đoán."
        )
        return

    c1, c2, c3 = st.columns(3)

    with c1:
        gacc = st.selectbox(
            "Khu vực GACC",
            region_options,
            format_func=gacc_display,
            key="station_gacc",
        )

    forests = get_forest_names(
        None if gacc == "Tất cả" else gacc
    )
    forest_names = forest_display_map(forests)
    forest_options = ["Tất cả"] + sorted(
        forest_names.keys()
    )

    with c2:
        forest = st.selectbox(
            "Khu rừng",
            forest_options,
            format_func=lambda x: forest_display(
                x, forest_names
            ),
            key="station_forest",
        )

    minimum, maximum = date_bounds_for_path(
        quality_path, "date"
    )

    if minimum is None or maximum is None:
        st.error(
            "Không xác định được khoảng ngày Data Quality."
        )
        return

    with c3:
        selected_date = st.date_input(
            "Ngày kiểm tra",
            value=maximum.date(),
            min_value=minimum.date(),
            max_value=maximum.date(),
            key="station_date",
        )

    # Station dimension defines the expected station universe.
    dim = read_small_table("station_latest")

    required_dim = {
        "station_id",
        "forest_id",
        "gacc_id",
        "latitude",
        "longitude",
    }

    if not required_dim.issubset(dim.columns):
        st.error(
            "Gold station_latest thiếu thông tin ánh xạ."
        )
        return

    dim = dim[
        list(required_dim)
    ].drop_duplicates(subset=["station_id"])

    if gacc != "Tất cả":
        dim = dim[
            dim["gacc_id"].astype(str) == str(gacc)
        ]

    if forest != "Tất cả":
        dim = dim[
            dim["forest_id"].astype(str) == str(forest)
        ]

    if dim.empty:
        st.info("Không có trạm trong phạm vi này.")
        return

    quality_fields = (
        ["station_id", "date"]
        + (
            ["weather_missing_count"]
            if "weather_missing_count" in cols else []
        )
        + flag_cols
    )

    fields = ", ".join(
        '"' + c + '"' for c in quality_fields
    )

    query = f"""
        SELECT {fields}
        FROM read_parquet({sql_path(quality_path)})
        WHERE CAST(date AS DATE) = ?
    """

    with st.spinner("Đang đọc cờ chất lượng Gold..."):
        daily = read_parquet_sql(
            query, (selected_date,)
        )

    if daily["station_id"].duplicated().any():
        st.error(
            "Gold Quality có station_id trùng trong một ngày. "
            "Không thể nghiệm thu trạng thái trạm."
        )
        return

    records = dim.merge(
        daily,
        on="station_id",
        how="left",
        indicator=True,
        validate="one_to_one",
    )

    records["has_record"] = (
        records["_merge"] == "both"
    )
    records = records.drop(columns=["_merge"])

    def _boolean(series):
        # Properly interpret boolean, integer or textual flag values.
        return series.map(
            lambda v: (
                False if pd.isna(v)
                else (
                    str(v).strip().lower()
                    in ("true", "1", "1.0", "yes")
                )
            )
        ).fillna(False).astype(bool)

    flag_masks = {
        col: _boolean(records[col])
        for col in flag_cols
    }

    def _any_flag(names):
        result = pd.Series(
            False, index=records.index
        )
        for name in names:
            result = result | flag_masks[name]
        return result

    records["flag_invalid"] = _any_flag(
        invalid_flags
    )
    records["flag_outlier"] = _any_flag(
        outlier_flags
    )
    records["flag_spike"] = _any_flag(
        spike_flags
    )

    missing = _any_flag(missing_flags)

    if "weather_missing_count" in records.columns:
        missing = missing | (
            pd.to_numeric(
                records["weather_missing_count"],
                errors="coerce",
            ).fillna(0) > 0
        )

    records["flag_missing"] = missing

    records["flag_other"] = _any_flag(
        [
            c for c in flag_cols
            if c not in set(
                invalid_flags
                + missing_flags
                + outlier_flags
                + spike_flags
            )
        ]
    )

    records["flag_any"] = (
        records["flag_invalid"]
        | records["flag_missing"]
        | records["flag_outlier"]
        | records["flag_spike"]
        | records["flag_other"]
    )

    records["quality_status"] = "Không có cờ"

    records.loc[
        records["flag_any"],
        "quality_status",
    ] = "Có cờ bất thường"

    records.loc[
        records["flag_missing"],
        "quality_status",
    ] = "Thiếu dữ liệu"

    records.loc[
        records["flag_invalid"],
        "quality_status",
    ] = "Không hợp lệ"

    records.loc[
        ~records["has_record"],
        "quality_status",
    ] = "Không có bản ghi"

    no_record = int(
        (~records["has_record"]).sum()
    )
    missing_count = int(
        (
            records["has_record"]
            & records["flag_missing"]
        ).sum()
    )
    invalid_count = int(
        (
            records["has_record"]
            & records["flag_invalid"]
        ).sum()
    )
    outlier_count = int(
        (
            records["has_record"]
            & records["flag_outlier"]
        ).sum()
    )
    spike_count = int(
        (
            records["has_record"]
            & records["flag_spike"]
        ).sum()
    )
    any_flag = int(
        (
            records["has_record"]
            & records["flag_any"]
        ).sum()
    )

    show_kpis([
        (
            "Tổng số trạm",
            fmt_int(len(records)),
            None,
        ),
        (
            "Không có bản ghi",
            fmt_int(no_record),
            None,
        ),
        (
            "Thiếu dữ liệu",
            fmt_int(missing_count),
            "Theo missing count/flag đã lưu",
        ),
        (
            "Bản ghi có cờ QC",
            fmt_int(any_flag),
            "Số trạm duy nhất",
        ),
    ])

    show_kpis([
        ("Invalid", fmt_int(invalid_count), None),
        ("Outlier", fmt_int(outlier_count), None),
        ("Spike", fmt_int(spike_count), None),
        (
            "Không có cờ QC",
            fmt_int(
                (
                    records["has_record"]
                    & ~records["flag_any"]
                ).sum()
            ),
            None,
        ),
    ])

    st.caption(
        "Missing, invalid, outlier và spike có thể cùng xuất hiện "
        "trên một trạm. Các KPI nhóm không cộng trực tiếp với nhau. "
        "Outlier/spike là cờ cần xem xét, không tự động xác nhận lỗi."
    )

    st.subheader("Bản đồ chất lượng trạm")

    palette = {
        "Không có cờ": [45, 150, 85, 205],
        "Không có bản ghi": [240, 185, 55, 220],
        "Thiếu dữ liệu": [218, 140, 50, 220],
        "Không hợp lệ": [210, 55, 65, 225],
        "Có cờ bất thường": [140, 88, 205, 210],
    }

    mapped = records.dropna(
        subset=["latitude", "longitude"]
    ).copy()

    mapped["color"] = mapped[
        "quality_status"
    ].apply(
        lambda v: palette.get(
            v, [120, 120, 120, 170]
        )
    )

    if HAS_PYDECK and not mapped.empty:
        layer = pdk.Layer(
            "ScatterplotLayer",
            data=mapped[
                [
                    "station_id",
                    "forest_id",
                    "latitude",
                    "longitude",
                    "quality_status",
                    "color",
                ]
            ],
            get_position="[longitude, latitude]",
            get_fill_color="color",
            get_radius=2400,
            radius_min_pixels=2,
            radius_max_pixels=9,
            pickable=True,
        )
        view = pdk.ViewState(
            latitude=float(mapped["latitude"].median()),
            longitude=float(mapped["longitude"].median()),
            zoom=3.5,
        )
        tooltip = {
            "html":
                "<b>Trạm:</b> {station_id}<br/>"
                "<b>Rừng:</b> {forest_id}<br/>"
                "<b>Trạng thái:</b> {quality_status}",
            "style": {
                "backgroundColor": "#172B4D",
                "color": "white",
            },
        }
        st.pydeck_chart(
            pdk.Deck(
                layers=[layer],
                initial_view_state=view,
                tooltip=tooltip,
            ),
            use_container_width=True,
        )
    elif not mapped.empty:
        st.map(
            mapped.rename(
                columns={
                    "latitude": "lat",
                    "longitude": "lon",
                }
            )[["lat", "lon"]]
        )

    st.subheader("Danh sách trạm cần kiểm tra")

    flagged = records[
        (~records["has_record"])
        | records["flag_any"]
    ].copy()

    def _flag_names(row):
        return ", ".join(
            c for c in flag_cols
            if flag_masks[c].loc[row.name]
        )

    if not flagged.empty:
        flagged["Các cờ được ghi nhận"] = flagged.apply(
            _flag_names,
            axis=1,
        )

        columns_to_show = [
            "station_id",
            "forest_id",
            "gacc_id",
            "date",
            "quality_status",
            "flag_missing",
            "flag_invalid",
            "flag_outlier",
            "flag_spike",
            "Các cờ được ghi nhận",
        ]

        columns_to_show = [
            c for c in columns_to_show
            if c in flagged.columns
        ]

        st.dataframe(
            flagged[columns_to_show],
            use_container_width=True,
            hide_index=True,
        )

        st.download_button(
            "Tải danh sách cần kiểm tra (CSV)",
            data=flagged[columns_to_show].to_csv(
                index=False
            ).encode("utf-8-sig"),
            file_name=(
                f"station_quality_{selected_date}.csv"
            ),
            mime="text/csv",
        )
    else:
        st.success(
            "Không có trạm nào bị gắn cờ trong ngày đã chọn."
        )

    st.subheader("Phân bố trạng thái bản ghi")

    exclusive_counts = (
        records["quality_status"]
        .value_counts()
        .rename_axis("Trạng thái")
        .reset_index(name="Số trạm")
    )

    c1, c2 = st.columns(2)

    with c1:
        fig = px.bar(
            exclusive_counts,
            x="Trạng thái",
            y="Số trạm",
            color="Trạng thái",
        )
        fig.update_layout(
            height=360, showlegend=False
        )
        st.plotly_chart(
            fig, use_container_width=True
        )

    with c2:
        fig = px.pie(
            exclusive_counts,
            names="Trạng thái",
            values="Số trạm",
        )
        fig.update_layout(height=360)
        st.plotly_chart(
            fig, use_container_width=True
        )

    st.subheader("Số trạm có dữ liệu theo thời gian")

    c1, c2 = st.columns(2)

    with c1:
        chart_start = st.date_input(
            "Từ ngày",
            minimum.date(),
            min_value=minimum.date(),
            max_value=maximum.date(),
            key="station_chart_start",
        )

    with c2:
        chart_end = st.date_input(
            "Đến ngày",
            maximum.date(),
            min_value=minimum.date(),
            max_value=maximum.date(),
            key="station_chart_end",
        )

    if chart_start > chart_end:
        st.error(
            "Ngày bắt đầu phải trước hoặc bằng ngày kết thúc."
        )
        return

    station_ids = dim["station_id"].dropna().tolist()

    # Use a scoped join rather than transferring all 26M records.
    dim_path = FILES["station_latest"]
    history_conditions = [
        "CAST(q.date AS DATE) BETWEEN ? AND ?"
    ]
    history_params = [
        chart_start,
        chart_end,
    ]

    if gacc != "Tất cả":
        history_conditions.append(
            "s.gacc_id = ?"
        )
        history_params.append(gacc)

    if forest != "Tất cả":
        history_conditions.append(
            "s.forest_id = ?"
        )
        history_params.append(forest)

    history = read_parquet_sql(
        f"""
        SELECT
            CAST(q.date AS DATE) AS date,
            COUNT(DISTINCT q.station_id)
                AS stations_reporting
        FROM read_parquet(
            {sql_path(quality_path)}
        ) q
        INNER JOIN read_parquet(
            {sql_path(dim_path)}
        ) s ON q.station_id = s.station_id
        WHERE {' AND '.join(history_conditions)}
        GROUP BY CAST(q.date AS DATE)
        ORDER BY date
        """,
        tuple(history_params),
    )

    calendar = pd.DataFrame({
        "date": pd.date_range(
            chart_start, chart_end, freq="D"
        )
    })

    if history.empty:
        calendar["stations_reporting"] = 0
    else:
        history["date"] = pd.to_datetime(
            history["date"]
        )
        calendar = calendar.merge(
            history,
            on="date",
            how="left",
        )
        calendar["stations_reporting"] = (
            calendar["stations_reporting"]
            .fillna(0)
            .astype(int)
        )

    fig = px.bar(
        calendar,
        x="date",
        y="stations_reporting",
        title="Số trạm có bản ghi Data Quality theo ngày",
        labels={
            "date": "Ngày",
            "stations_reporting": "Số trạm có bản ghi",
        },
    )
    fig.update_layout(height=360)
    st.plotly_chart(
        fig,
        use_container_width=True,
    )
''')


# -------------------------------------------------------------------
# 4. Apply replacements.
# -------------------------------------------------------------------

lines = source.splitlines(keepends=True)

for start_line, end_line, replacement in sorted(
    changes.values(),
    key=lambda x: x[0],
    reverse=True,
):
    lines[start_line:end_line] = [
        replacement
    ]

updated = "".join(lines)


def replace_exact(old, new):
    global updated

    if old not in updated:
        raise RuntimeError(
            "Expected source fragment not found:\n"
            + old[:150]
        )

    updated = updated.replace(old, new)


# Correct forest IDs: these selectboxes already return IDs.
replace_exact(
    'hms_forest_id = {v: k for k, v in hms_forest_names.items()}.get(hms_forest) if hms_forest != "Tất cả" else None',
    'hms_forest_id = hms_forest if hms_forest != "Tất cả" else None',
)

replace_exact(
    'trend_forest_id = {v: k for k, v in trend_forest_names.items()}.get(trend_forest) if trend_forest != "Tất cả" else None',
    'trend_forest_id = trend_forest if trend_forest != "Tất cả" else None',
)

replace_exact(
    'forest = forest_ids_by_name.get(forest_label) if forest_label != "Tất cả" else "Tất cả"',
    'forest = forest_label if forest_label != "Tất cả" else "Tất cả"',
)

replace_exact(
    'selected_forest={v:k for k,v in forest_names.items()}.get(forest_label) if forest_label!="Tất cả" else None',
    'selected_forest=forest_label if forest_label!="Tất cả" else None',
)

# The forecast starts on T+1, not at the as-of date.
replace_exact(
    'runs["year"] = runs["prediction_as_of_date"].dt.year',
    'runs["year"] = (runs["prediction_as_of_date"] + pd.Timedelta(days=1)).dt.year',
)

replace_exact(
    'runs["month"] = runs["prediction_as_of_date"].dt.month',
    'runs["month"] = (runs["prediction_as_of_date"] + pd.Timedelta(days=1)).dt.month',
)

# Fix prediction selection in the overview and in forest detail.
replace_exact(
    '"as_of": str(row.prediction_as_of_date),',
    '"as_of": pd.to_datetime(row.prediction_as_of_date).date().isoformat(),',
)

# The map selector returns a forest ID, not a forest name.
replace_exact(
    'format_func=lambda x: "Tất cả khu rừng" if x == "Tất cả" else x,',
    'format_func=lambda x: "Tất cả khu rừng" if x == "Tất cả" else forest_names.get(x, x),',
)

# Use an ordinary object Series when mapping RGB arrays.
replace_exact(
    'points["fill_color"] = points["risk_band"].map({',
    'points["fill_color"] = points["risk_band"].astype(str).map({',
)

# Avoid referring to the wrong daily dataset when selecting
# environmental variables in the overview.
replace_exact(
    'if k in parquet_columns(str(daily_path))}',
    'if k in parquet_columns(str(trend_path))}',
)

# Fix forecast caption: as-of is not the first forecast day.
replace_exact(
    'f"Khoảng dự đoán: {pred_run[\'as_of\']} → "',
    'f"Khoảng dự đoán: {(pd.to_datetime(pred_run[\'as_of\']) + pd.Timedelta(days=1)).strftime(\'%Y-%m-%d\')} → "',
)

# Add re to dashboard imports for strict flag column checks.
replace_exact(
    "import json\nimport os\nimport sys\n",
    "import json\nimport os\nimport sys\nimport re\n",
)

# Final syntax check before touching the output file.
compile(updated, str(OUTPUT), "exec")

OUTPUT.write_text(
    updated,
    encoding="utf-8",
)

print("Created:", OUTPUT.resolve())
print("Python syntax: PASS")
print("Existing dashboard preserved:", SOURCE.resolve())
print("Pages and existing UI functions retained.")
print("Station management now reads Gold Data Quality flags.")
