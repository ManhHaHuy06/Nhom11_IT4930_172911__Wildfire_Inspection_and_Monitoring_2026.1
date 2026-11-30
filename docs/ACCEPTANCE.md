# ACCEPTANCE — Điều kiện nghiệm thu trước production

## 1. Kiểm thử đã làm trong gói ZIP

- Static Python compilation của mã nguồn mới.
- Kiểm tra nội dung DAG không có ingestion/crawler.
- Pytest hợp đồng Bronze/feature/schema cơ bản.
- Kiểm tra parse Compose YAML (không thay cho `docker compose config` runtime).

## 2. Chưa thể khẳng định

- Docker image build thành công trên Windows Docker Desktop; chưa chạy `docker compose up` trong môi trường này.
- Full Bronze → Silver → Spark Gold 2023–2024, tốc độ, dung lượng scratch, OOM, repartition, timezone/CRS đúng tất cả các file thực.
- Feature 207 cột giá trị từng ô parity với gold_pipeline legacy.
- XGBoost+MLflow server qua Docker kết nối và đăng ký model version; metric calibration, test-set test-once.
- Chưa kiểm thử parity KPI/map/filter của Dashboard V2 dù cache adapter MinIO mới đã được nối vào.
- Nghiệm thu atomic publish Silver/Gold multi-object và rollback khi mất nguồn giữa chừng.

## 3. Điều kiện đạt thực sự

1. MinIO Bronze đủ 30 NC, 2 HMS normalized Parquet, USFS/GACC geojson, toàn bộ raster tree hoặc per-forest ZIP; không MTBS.
2. `preflight` và stage đầy đủ; không tải mạng ngoài S3 MinIO.
3. `dim_station`/weather/mart keys trùng baseline (nếu input cùng dữ liệu), 36,276 station và 731 ngày, 26,517,756 fact weather; các per-table QA/NULL counts được so với reports.
4. Spatial: trong rừng/nearest 2km, xử lý null detection như nguồn; forest-GACC 159 cặp khi cùng input cũ.
5. Spark outputs đúng feature order 207, label tương lai 7 ngày, không leakage, kiểm tra lớp nhãn.
6. MLflow lưu model/métrics/artifacts và predictions readback.
7. Publish chỉ khi mọi task đạt; Dashboard đọc Gold đã publish, đối chiếu all pages/KPI nếu yêu cầu thay Dashboard V2.
8. Dữ liệu gốc không bị sửa/xóa; không chạy crawler hoặc dùng `legacy_import`.

Nếu bất kỳ mục nào chưa đạt, báo trạng thái PARTIAL, không ghi 'full production verified'.
