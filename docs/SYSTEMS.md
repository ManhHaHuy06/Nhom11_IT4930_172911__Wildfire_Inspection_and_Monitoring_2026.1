# SYSTEMS — Kiến trúc rebuild

Nguồn sự thật: các báo cáo trong `docs/source_reports/`; quyết định mới ở `AGENTS.md` ưu tiên hơn các kế hoạch legacy.

1. Manual upload → `wildfire-bronze/{geography,gridmet,landfire,noaa_hms}`.
2. Airflow `wildfire_full_rebuild` orchestrates single fresh build. Không có scraper hoặc ingestion DAG trong runtime.
3. `bronze.py` kiểm kê/tải object via S3, chỉ stage tạm trong Docker. MinIO không xử lý ETL; CPU/RAM Docker làm việc này.
4. `legacy_source/build_silver.py` đọc đầu vào NetCDF/Raster/GeoJSON, áp dụng predicate within, nearest-station 2km, QC; đã loại logic MTBS khỏi bản rebuild.
5. `spark_silver.py` dùng PySpark join weather × landcover × HMS, validate grain, partition by `year`. `geo_extension.py` xử lý mapping nhỏ ngoài Spark.
6. `spark_gold.py` thực hiện aggregation, window feature/labels bằng Spark; `model.py` train XGBoost và suy luận dạng batch; `spark_predictions.py` aggregate risk.
7. `publish.py` fail nếu bucket đích đã có object, ghi metadata and ready pointer sau cùng. Không có folder phiên bản bao quanh Silver/Gold.
8. `wildfire_dashboard.py` V2 được giữ lại; `wildfire_rebuild/dashboard_cache.py` tải bảng Gold/Silver hiện hành từ MinIO về scratch trong Docker, kiểm tra SHA-256, tạo file tương thích DuckDB. Parity UI cần nghiệm thu runtime.

Giới hạn: chạy Spark local trong Airflow Docker. Chưa có Delta/Iceberg catalog, ACID atomic multi-object publish, hoặc Spark multi-node cluster; không gọi thiết kế hiện tại là đã được nghiệm thu production.
