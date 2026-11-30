# Cấu trúc dự án và inventory code

## Cấu trúc vận hành quan sát được

```text
src/                         crawler, cấu hình, tiện ích, Bronze validation, Silver builder
data/bronze/                 file nguồn đã tải/chuẩn hóa, raster, geography, manifests
data/silver/                 dimensions, facts, integrated marts, quarantine, reports
data/gold/                   dashboard/, ml/, serving_v2/, reports/, database artifacts
models/wildfire_xgboost/     model và báo cáo model đã tồn tại (không chạy trong audit)
docs/eda/                    hướng dẫn EDA
reports/eda/                 inventory, schema, profiling, lineage, Bronze/Gold reports
```

Đây là layout filesystem local (**SOURCE-CODE VERIFIED** qua cấu trúc repo). Không có bằng chứng cấu hình active cho object store hay distributed compute.

## Code chính và vai trò

| Thành phần | Vai trò / entry point | Bằng chứng |
|---|---|---|
| `run_pipeline.py` | CLI điều phối crawler → validation → Silver; không an toàn chạy hiện trạng do stale call | `main`, args, pipeline order; lines 18–63 |
| `src/config.py` | paths, environment defaults, URLs, date/bbox, variables | lines 1–75 |
| `src/common.py` | HTTP retry/download, ZIP safety, manifests | lines 24–104 |
| `src/crawl_gridmet.py` | tải/kiểm tra NetCDF từng variable/year | lines 8–38 |
| `src/crawl_noaa_hms.py` | lấy annual archive, normalize detections, ghi Parquet | lines 31–332 |
| `src/crawl_geography.py` | lấy USFS/GACC boundaries và chuẩn hóa geometry | lines 24–132 |
| `src/crawl_landfire.py` | submit/poll/download, clip và tạo raster products | lines 89–609 |
| `src/validate_bronze.py` | preflight Bronze; có đọc HMS annual data | lines 12–57 |
| `src/build_silver.py` | transformations, QC, quarantine, output Silver | lines 88–2085; chi tiết tại tài liệu 05 |
| `build_silver_dashboard_extension.py` | extension dimensions, station-region map, forest-region bridge | lines 116–775 |
| `gold_pipeline.py` | audit Silver và legacy dashboard + ML Gold | lines 81–468 |
| `build_gold_serving.py` | tạo serving-v2 Gold aggregates | lines 39–321 |
| `train_wildfire_xgboost.py` | model training script (không chạy) | feature allowlist/training logic lines 17–150 |
| `evaluate_wildfire_xgboost_after_training.py` | evaluation script (không chạy) | lines 23–299 |
| `run_historical_inference.py` | batch inference và station predictions (không chạy) | lines 35–1293 |
| `wildfire_dashboard.py` | Streamlit consumer truy vấn Gold/Silver | paths lines 68–82; pages từ 547 |

Root còn inspection/analysis utilities như `inspect_gold_structure.py`, `explore_silver.py`, `inspect_landfire_catalog.py`, `inspect_landfire_raster.py`, `analyze_wildfire_model_v1.py`. Script `crawl_landfire.py` ở root là wrapper/compatibility entry; acquisition code ở `src/`. Các thư mục `backup_*`, `patch_*`, `_review_export` là bản sao/historical, không được xem là active import path nếu chưa có runtime evidence.

## Thư viện và cấu hình

`requirements.txt` nêu minimum versions (không pin chính xác) cho pandas, numpy, pyarrow, requests, urllib3, python-dotenv, geopandas, shapely, pyproj, rasterio, xarray, netCDF4, rioxarray, streamlit và duckdb. Có requirements riêng cho dashboard. Config lấy root tương đối file `src/config.py`, gọi `load_dotenv`, và hỗ trợ path/env overrides. `.env` không được mở hoặc trích giá trị. Môi trường tại lần kiểm tra có Python 3.12.6/PyArrow 26.0.1; DuckDB Python package không có, nên đây chỉ là snapshot môi trường.

Không tìm thấy Docker Compose, Airflow DAG hoặc Spark job/config vận hành trong repository search. Phiên bản package thực thi trên máy khác chưa xác minh.

## File inventory đầy đủ

Danh sách code trọng yếu, hàm và line references: [16_CODE_REFERENCE_INDEX.md](16_CODE_REFERENCE_INDEX.md). Inventory chi tiết dữ liệu: [Bronze inventory](../../reports/eda/bronze/01_BRONZE_DATA_INVENTORY.md), [Gold inventory](../../reports/eda/gold/01_GOLD_ARCHITECTURE_AND_INVENTORY.md). Báo cáo này tập trung thành phần vận hành, không lặp lại mọi file phụ trợ như manifest từng năm/raster.
