# AGENTS — Wildfire Lakehouse V3 Fresh Rebuild

Ưu tiên cao nhất: `README.md`, `docs/BUSINESS_RULES.md`, `docs/SYSTEMS.md`, `docs/DATA_ANALYSIS.md`, `docs/ACCEPTANCE.md`. Bộ báo cáo gốc trong `docs/source_reports/` là reference cho quy tắc, nhưng các thiết kế crawler/legacy_import/FastAPI/MTBS đã bị user thay thế.

BẮT BUỘC:
- User upload Bronze thủ công vào các nguồn `geography`, `gridmet`, `noaa_hms`, `landfire`; **không crawler** trong active DAG.
- Silver, Gold là business-first folder; chỉ partition theo year/month/date hoặc các grain nghiệp vụ có căn cứ; không thư mục version/snapshot/run quanh bảng.
- Metadata manifests, lineage, DQ nằm riêng `wildfire-metadata`.
- Không dùng FastAPI cho Dashboard; giữ `wildfire_dashboard.py` cũ không xóa, Dashboard mới `dashboard_fresh.py` đang partial.
- Không MTBS trong ETL, feature, lineage, inference, UI.
- Không tự xóa MinIO objects/volumes. Khi xuất bản vào bucket có dữ liệu, từ chối ghi đè và yêu cầu snapshot riêng/backups/approval.
- Không đổi label, station ID, raster tree-only code, spatial join, đặc biệt không coi thiếu HMS là phủ định cháy.
- PySpark bắt buộc cho relational Silver lớn và Gold; Python spatial/Xarray/Rasterio cho source-specific extraction.
- Ghi rõ kết quả nào được kiểm chứng qua tests, cái gì chỉ mới thiết kế; không tự xưng production complete khi thiếu runtime acceptance.
- Không lưu credentials `.env` trong Git/ZIP.
