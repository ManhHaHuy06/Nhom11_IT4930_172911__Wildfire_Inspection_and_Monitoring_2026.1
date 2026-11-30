# Wildfire Lakehouse — Fresh Rebuild with PySpark

**Mục tiêu:** xử lý lại từ dữ liệu nguồn bạn **upload thủ công vào MinIO Bronze**, không chạy crawler và không dùng `legacy_import/import_id`, snapshot hay thư mục `run_id` để tổ chức các bảng dữ liệu chính.

> **Trạng thái bàn giao:** đã có mã nguồn và DAG `wildfire_full_rebuild` để chạy thử từ đầu; **chưa được nghiệm thu production trên toàn bộ dữ liệu 2023–2024 và Docker Windows của bạn**. Không khẳng định parity Dashboard V2 hoặc hiệu năng Spark trên máy cụ thể nếu chưa chạy acceptance. Kiểm tra các lưu ý bắt buộc tại `docs/ACCEPTANCE.md`.

## 1. Công nghệ

- **MinIO:** object storage Bronze/Silver/Gold, artifacts và metadata
- **Airflow 2.10.5:** một DAG thủ công, chuỗi phụ thuộc đúng thứ tự; không crawler
- **Python/GeoPandas/Xarray/Rasterio:** giải mã NetCDF, GeoTIFF, lọc station theo USFS/LANDFIRE, gán HMS không gian theo nghiệp vụ cũ
- **PySpark 3.5.5:** kiểm tra khóa, Spark joins weather/landcover/HMS, phân vùng Silver, Gold tổng hợp hàng triệu dòng và 207 features cửa sổ 7 ngày
- **XGBoost + MLflow:** huấn luyện lại khi người dùng chủ động chạy full rebuild; chỉ số kiểm định theo thời gian, không tự suy diễn dự báo là xác suất cháy thật
- **Streamlit:** Dashboard V2 được giữ lại; adapter mới đọc Gold/Silver trực tiếp từ MinIO qua S3 API, tạo cache bên trong Docker, không cần bootstrap manifest cũ, không FastAPI

**Spark hiện chạy local trong container Airflow**, không phải cụm Spark phân tán trên nhiều máy. Chỉ chuyển sang Spark standalone cluster khi đo được nhu cầu; muốn hơn 1 máy cần thay Spark master/deploy và benchmark.

## 2. Thư mục dữ liệu trên MinIO

Chỉ upload dữ liệu gốc vào bucket **`wildfire-bronze`**, đúng các đường dẫn **bên dưới bucket**:

```text
wildfire-bronze/
  geography/
    usfs_forests_repaired.geojson         # hoặc usfs_forests.geojson
    gacc.geojson
  gridmet/
    tmmx_2023.nc  ...  vpd_2024.nc       # 15 biến/năm
  noaa_hms/
    noaa_hms_2023.parquet  # hoặc hms_fire2023.zip
    noaa_hms_2024.parquet  # hoặc hms_fire2024.zip
  landfire/
    tree_only/evc2024_tree_<forest_id>.tif   # sẵn có nếu đã chuẩn hóa
    # HOẶC
    raw/evc2024_<forest_id>.zip            # per forest EVC ZIP, tự extract/clip trong scratch
```

Tên file `forest_id` phải đúng ID trong file USFS và quy tắc `safe_id` của mã nguồn cũ. **Không cần upload manifest.csv**; metadata tự được sinh vào `wildfire-metadata`.

Bảng Silver/Gold sau khi chạy:

```text
wildfire-silver/
  dimensions/dim_station.parquet
  dimensions/dim_forest.geojson
  dimensions/dim_gacc.geojson
  facts/fact_landcover_station.parquet
  facts/fact_weather_daily/year=2023/part-*.parquet
  facts/fact_fire_detection/year=2024/part-*.parquet
  integrated/fact_fire_station_daily.parquet
  integrated/mart_station_daily/year=2024/part-*.parquet
  dashboard_v2/dim_station_region_map.parquet
  dashboard_v2/bridge_forest_gacc.parquet
  quarantine/...
wildfire-gold/
  ml/gold_ml_station_day_features/year=2023/part-*.parquet
  ml/gold_ml_label_index/year=2024/part-*.parquet
  ml/gold_ml_station_day_inference/part-*.parquet
  dashboard/...
  serving_v2/...
  predictions/station_daily/part-*.parquet
wildfire-metadata/
  inventory/bronze/<run>.json
  manifests/silver/<run>.json
  manifests/gold/<run>.json
  published/current.json
```

`year=...` là **phân vùng nghiệp vụ**. `run_id`, manifest, lịch sử nằm ở metadata thay vì thêm thư mục bao quanh các bảng dữ liệu.

## 3. Chạy từ đầu trên Windows / Docker Desktop / WSL2

> Tạo **deployment mới tách biệt**, KHÔNG đổi `.env` của V2 cũ; KHÔNG chạy `down -v` trên các dự án đang có. Cần D: trống khoảng 100–200 GB (phụ thuộc file nguồn, dung lượng Spark shuffle), Docker RAM nên từ 12–16 GB, máy nên có 24–32 GB RAM để chạy 26 triệu station-days/207 features; thông số này chỉ là gợi ý chứ chưa benchmark.

Mở PowerShell tại thư mục chứa `compose.yaml`:

```powershell
python scripts/init_rebuild_env.py
# Kiểm tra các đường dẫn D: trong .env, tạo thư mục nếu cần
New-Item -ItemType Directory -Force 'D:\wildfire_lakehouse_rebuild_data\minio' | Out-Null
New-Item -ItemType Directory -Force 'D:\wildfire_lakehouse_rebuild_work' | Out-Null

docker compose --env-file .env config --quiet
docker compose --env-file .env build
docker compose --env-file .env up -d postgres minio
docker compose --env-file .env run --rm airflow-init
docker compose --env-file .env run --rm minio-init
docker compose --env-file .env run --rm mlflow-db-init
docker compose --env-file .env up -d airflow-webserver airflow-scheduler airflow-triggerer mlflow dashboard
docker compose --env-file .env ps -a
```

Truy cập: MinIO `http://localhost:9101`, Airflow `http://localhost:8181`, MLflow `http://localhost:5101`, Dashboard V2 được nối qua MinIO `http://localhost:8602`. Dashboard trước khi Gold được publish sẽ hiển thị lỗi thiếu dữ liệu; sau publish cache sẽ được tạo tự động.

Tạo user Airflow bằng CLI (có thể yêu cầu mật khẩu):

```powershell
docker compose --env-file .env exec airflow-webserver airflow users create --username admin --firstname Local --lastname Admin --role Admin --email admin@example.local
```

**Upload thủ công các file Bronze** như cấu trúc mục 2 qua MinIO Console. Không upload `legacy_import/` hoặc `mtbs/`. Đảm bảo tất cả file nguồn đầy đủ trước khi trigger.

Sau đó vào Airflow → `wildfire_full_rebuild` → Unpause → Trigger. Cấu hình mặc định đọc `2023-01-01` đến `2024-12-31`:

```json
{"start_date":"2023-01-01","end_date":"2024-12-31"}
```

Hoặc thực hiện **preflight chỉ đọc** từ container trước khi trigger:

```powershell
docker compose --env-file .env exec airflow-scheduler python -m wildfire_rebuild.runner preflight --start 2023-01-01 --end 2024-12-31
```

## 4. Các task trong DAG

`preflight → stage → normalize_hms → bronze_quality → landfire → silver → spark_silver → geography → gold → train → inference → spark_predictions → publish`

- `preflight`: inventory Bronze và phát hiện thiếu dữ liệu, không tải dữ liệu về
- `normalize_hms`: nếu chỉ upload HMS annual ZIP, chuẩn hóa thành Parquet trong scratch (không crawler hoặc ghi lại Bronze)
- `bronze_quality`: kiểm tra metadata nguồn (GeoJSON, NetCDF, Parquet và ZIP/TIFF) trước xử lý
- `stage`: tải dữ liệu từ MinIO về scratch **bên trong Docker** (không có upload từ Windows, không crawler)
- `landfire`: từ ZIP per-forest EVC tạo clipped/tree raster trong scratch nếu chưa có
- `silver`: giữ xử lý USFS, GACC, GridMET sampling, HMS geospatial và QC theo mã nguồn cũ (loại MTBS)
- `spark_silver`: phân vùng theo năm và Spark join Weather × Landcover × HMS station-day
- `geography`: bridge forest↔GACC và station→GACC
- `gold`: PySpark aggregate/dataset features 207 cột, nhãn 7 ngày tiếp theo
- `train`: XGBoost, split thời gian 2023/2024, lựa threshold F2 trên validation
- `inference`: điểm nguy cơ 7 ngày tới của mỗi station theo thời điểm dữ liệu cuối
- `spark_predictions`: tổng hợp trạm thành vùng/rừng
- `publish`: ghi sang **bucket Silver/Gold còn trống**, kiểm tra kích thước, tạo manifest/`published/current.json`

**Chỉ hỗ trợ một lần full rebuild trên bucket Silver/Gold rỗng.** Không xóa hoặc ghi đè dữ liệu cũ tự động. Để chạy lại từ đầu, hãy tạo deployment dữ liệu mới; không dùng `docker compose down -v` hoặc xoá bucket cũ khi chưa backup và xác nhận.

## 5. Vấn đề cần nghiệm thu

- Chưa thể thử với bộ data đầy đủ 2023–2024 trong môi trường tạo ZIP này: không có dịch vụ Docker/MinIO và ảnh `pyspark` đã chạy kiểm chứng.
- Chưa chứng minh parity từng cột, bản đồ, phép gán không gian so với mã nguồn cũ trên toàn bộ dữ liệu; Dashboard V2 gốc đã được nối qua cache MinIO mới, nhưng **chưa được kiểm thử parity từng trang/KPI/bản đồ với dữ liệu thực**, vì vậy không thể khẳng định mọi trang hoạt động trước khi chạy acceptance.
- Silver source-specific bước `silver` vẫn dùng pandas/xarray/geopandas ở một số đoạn lớn; Spark được sử dụng cho quan hệ Silver và Gold. Với 26 triệu station-days, cần kiểm thử RAM và dung lượng scratch.
- Dữ liệu `tree_only` và mã EVC 110–199 phụ thuộc các giả định được ghi trong báo cáo EDA/Blueprint, cần xác nhận nguồn nếu dùng cho quyết định nghiệp vụ thực tế.
- Nếu task thất bại, xem log task và fix rồi chạy trên vùng dữ liệu mới khi cần; không có cam kết publish đa-object transaction hoàn toàn nguyên tử.

Xem `docs/ACCEPTANCE.md`, `docs/SYSTEMS.md`, `docs/BUSINESS_RULES.md`, `docs/DATA_ANALYSIS.md` và `AGENTS.md`.
