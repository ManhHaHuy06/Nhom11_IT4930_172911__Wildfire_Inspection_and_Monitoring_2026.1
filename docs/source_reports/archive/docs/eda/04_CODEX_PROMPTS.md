# 04. Prompt điều khiển Codex

Chạy từng prompt riêng, kiểm tra kết quả rồi mới chuyển bước.

## 1. Discovery chỉ đọc
```text
Đọc AGENTS.md và gọi $wildfire-data-eda. Thực hiện Phase 0–1 trong docs/eda/02_EDA_PLAN.md. Chỉ đọc repo/metadata; không sửa dữ liệu, không chạy pipeline/crawl/ETL, không thay dashboard/model/config. Kiểm kê Bronze/Silver/Gold từ filesystem thực tế, không dùng số liệu cũ trong hội thoại làm sự thật. Tạo reports/eda/catalog/. Ghi path, format, size, partitions, row count nếu xác định an toàn, lỗi và giới hạn. Không in secrets. Kết thúc bằng câu hỏi cần tôi xác nhận.
```

## 2. Schema và data dictionary
```text
Dựa trên inventory, thực hiện Phase 2. Đọc schema Parquet/CSV/GeoJSON mà không load toàn bộ dữ liệu vào RAM. Dùng DuckDB/PyArrow phù hợp. Xác định schema, row count, grain, candidate keys, duplicate keys, date range, numeric range, cardinality. Không đoán đơn vị. Tạo schema_catalog.md, data_dictionary.csv, table_grain_and_keys.md. Chưa sửa dữ liệu.
```

## 3. Data quality
```text
Thực hiện Phase 3 và phần cross-layer an toàn. Tạo rule missing, duplicate, domain/range, coordinates, date gaps, referential integrity, geometry và join cardinality. Mỗi rule có số vi phạm, tỷ lệ, ví dụ, severity. Không sửa/xóa record. Chứng minh cardinality và kiểm tra row multiplication trước join.
```

## 4. EDA chuyên sâu
```text
Thực hiện Phase 4–7 theo domain. Chia thành script/notebook nhỏ; query pushdown và aggregate trước export. Phân tích temporal, spatial, weather, HMS, landcover/fuel theo schema xác nhận. Loại bỏ nguồn đã nghỉ khỏi kiến trúc hiện tại theo AGENTS.md. Mỗi chart ghi n, unit, time, filter, source và sample/full scan. Không kết luận nhân quả.
```

## 5. Báo cáo cuối
```text
Tổng hợp thành reports/eda/WILDFIRE_DATA_EDA_REPORT.md theo docs/eda/03_REPORT_STANDARD.md. Chỉ dùng số liệu truy ngược được tới query/script và nguồn. Tách fact/inference/hypothesis/limitation. Ghi rõ điểm chưa thể kết luận. Kiểm tra link, output và tái lập.
```

## 6. Review độc lập
```text
Review như reviewer độc lập: tìm số liệu không nguồn, sai grain, join fan-out, nhầm null/zero/unit, sample thành population, correlation thành causation, kết luận quá mức về HMS/LANDFIRE, chart thiếu n/unit và kết quả không tái lập. Tạo reports/eda/REVIEW_FINDINGS.md với severity/evidence/fix. Không sửa nguồn.
```

## 7. EDA một bảng
```text
EDA sâu bảng <TABLE_NAME>. Trước tiên xác minh schema, grain, keys, lineage và units. Đề xuất kế hoạch riêng trước khi chạy. Không join nếu chưa chứng minh cardinality và ý nghĩa.
```
