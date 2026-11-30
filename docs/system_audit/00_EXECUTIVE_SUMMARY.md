# Tóm tắt kiểm toán hệ thống Wildfire

**Ngày kiểm tra:** 2026-11-18. **Phạm vi:** hiện trạng local repository, code, dữ liệu đã có và EDA trong repo. **Trạng thái:** chỉ đọc source/dữ liệu; chỉ tạo tài liệu kiểm toán; không chạy crawler, ETL, model, inference, dashboard hay validator.

## Kết luận chính

Repository hiện thực hóa các bước bằng script Python chạy local và file trên filesystem. Không tìm thấy triển khai vận hành Docker, Airflow, Spark, MinIO, HDFS hay orchestration tập trung trong các file cấu hình/code được kiểm tra. Hiện trạng đó là **SOURCE-CODE VERIFIED** (repository search), không phải khẳng định về toàn bộ máy người dùng.

Luồng hiện hành được xác minh ở mức code: GridMET + nguồn địa lý USFS/GACC + NOAA HMS + LANDFIRE → file Bronze → `src/validate_bronze.py` → `src/build_silver.py` tạo dimensions/facts/mart → hai nhánh Gold riêng (`gold_pipeline.py` cho legacy dashboard và ML; `build_gold_serving.py` cho serving v2). `build_silver_dashboard_extension.py` là bước độc lập, thủ công, bổ sung bảng mapping phục vụ serving. Training, evaluation, historical inference và dashboard có script/app riêng, không chạy trong kiểm toán. MTBS đã bị loại khỏi kiến trúc theo `AGENTS.md`; tài liệu này không xem đó là nguồn hiện hành.

Số liệu **EDA-REPORTED**, quét 2026-11-18: 5 nguồn dữ liệu hiện hành (GridMET, NOAA HMS, LANDFIRE, USFS, GACC; USFS/GACC là hai asset địa lý); 18 file Parquet Gold; 10 sản phẩm Silver core và 4 sản phẩm extension theo cách đếm logical product được báo cáo, ngoài các bản GeoJSON, quarantine, QA và backup. Gold có 18 Parquet artifacts và tổng 69,431,025 rows tính cộng theo file; đây không phải số thực thể duy nhất. Thống kê chi tiết và phương pháp nằm tại [Gold EDA inventory](../../reports/eda/gold/01_GOLD_ARCHITECTURE_AND_INVENTORY.md) và [Bronze inventory](../../reports/eda/bronze/01_BRONZE_DATA_INVENTORY.md).

## Rủi ro và giới hạn nổi bật

- Runner gốc còn nhắc đến một nguồn đã bị retire; không chạy `run_pipeline.py` cho tới khi được chủ dự án cho phép cập nhật code. Đây là residual code risk, không phải nguồn hiện hành.
- Crawler, validator, builder, model và dashboard không được thực thi trong đợt kiểm toán. Hành vi pipeline được xác minh tĩnh từ source; số liệu dữ liệu được dẫn từ lần EDA trực tiếp đã ghi nhận.
- GridMET NetCDF dimensions, fill values, CRS và pixel-level distributions của LANDFIRE chưa được xác minh trong báo cáo hiện có; không tự diễn giải.
- HMS detection là quan sát điểm nóng, không đại diện đầy đủ ground truth mọi vụ cháy. Label âm trong ML có giới hạn này.
- Dữ liệu Gold feature có target/support fields cùng feature; huấn luyện hiện dùng allowlist riêng. Score inference không được hiểu là xác suất đã calibration.
- Không có bằng chứng trong repo về scheduler, incremental orchestration hoặc theo dõi run tập trung.

## Điểm bắt đầu

Agent mới nên đọc [17_KNOWLEDGE_BASE_INDEX.md](17_KNOWLEDGE_BASE_INDEX.md), rồi lần lượt đọc cấu trúc, sources/crawling, Bronze→Silver, Silver→Gold, ML/Dashboard, quality, execution và gap/target. [FINAL_AUDIT_REPORT.md](FINAL_AUDIT_REPORT.md) ghi phạm vi kiểm toán, nguồn đã đọc và các giới hạn.

**Phân loại thông tin:** `SOURCE-CODE VERIFIED` = logic thấy trực tiếp trong code; `EDA-REPORTED` = kết quả trong báo cáo EDA đã quét; `INFERRED / PROPOSED` = nhận định/đề xuất chưa phải hiện trạng.
