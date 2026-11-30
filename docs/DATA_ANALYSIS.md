# DATA_ANALYSIS — Hồ sơ số liệu và hợp đồng

**Dữ liệu baseline từ báo cáo; chưa phải counts được tính trên deployment mới.**

| Tài sản | Baseline audit | Grain/ghi chú |
|---|---:|---|
| Bronze GridMET | 30 NC, 15 biến × 2023,2024 | cell × ngày × biến; 3.83 GB |
| Bronze HMS normalized | 1,737,268 (2023), 2,528,167 (2024) | detection observation |
| USFS | 112 source→109 forest ID | polygon, dissolve ID |
| GACC | 10 source→9 GACC | polygon |
| station | 36,276 | một cell tâm trong forest + tree raster |
| fact_weather_daily | 26,517,756 | station × ngày = 36,276×731 |
| fact_fire_detection | 4,265,435 | 3,692,665 station unmatched |
| fact_fire_station_daily | 30,536 | sparse station × ngày |
| mart_station_daily | 26,517,756 | weather-led station × ngày |
| Gold ML features | 26,046,168 × 221 | 207 ordered ML features + metadata/target |
| Forest/GACC bridge | 159 cặp | many-to-many |

Quy tắc chất lượng và ràng buộc physical types xem `source_reports/03_BRONZE_SCHEMA_AND_DATA_DICTIONARY.md`, `source_reports/06_SILVER_TABLE_TRANSFORMATION_DETAILS.md`, `source_reports/08_FILTER_CLEANING_AND_QUARANTINE.md`. Không suy luận đơn vị FRP nếu nguồn chưa xác nhận. Frp -999 quan sát được, rule xử lý là tất cả FRP âm → null/quarantine.

**Dữ liệu đầu vào mới** không dùng `legacy_import`; phù hợp với ràng buộc folder chỉ chứa dữ liệu nghiệp vụ. Inventory metadata được tạo tự động từ S3 ListObject. Không tự định danh các ZIP LANDFIRE không chuẩn tên, tránh gán nhầm khu rừng.
