# Silver Layer: bảng và data dictionary

## Logical products

Theo cách đếm EDA hiện có: 10 core products (station/date/forest/GACC dimensions, station landcover, weather, HMS detections, station-fire daily, mart, GACC attributes) và 4 dashboard-v2 additions (`dim_region`, `dim_forest` Parquet representation, `dim_station_region_map`, `bridge_forest_gacc`). Song song có GeoJSON geometry representations, quarantine, QA/inventory outputs và backup. Vì vậy số physical files không bằng số logical tables.

| Bảng/asset | Grain | Khóa dự kiến/được code dùng | Nguồn/ghi chú |
|---|---|---|---|
| `dim_station` | một GridMET cell được chọn | `station_id`; tọa độ cũng được code dùng để hash | GridMET + USFS + LANDFIRE |
| `dim_date` | một calendar date | `date_id` hoặc date | tạo từ date range cấu hình |
| `dim_forest` GeoJSON | một dissolved forest polygon | forest ID | USFS |
| `dim_gacc` GeoJSON + `dim_gacc_attributes` | một dissolved GACC polygon / thuộc tính | GACC ID | GACC |
| `fact_landcover_station` | station | `station_id` | LANDFIRE EVC sample |
| `fact_weather_daily` | station/date | station_id + date | GridMET |
| `fact_fire_detection` | một HMS detection record | generated detection ID; uniqueness semantics cần lưu ý | HMS, forest/GACC/station attribution |
| `fact_fire_station_daily` | station/date có matched detections | station_id + date | aggregate từ fact detection |
| `mart_station_daily` | station/date | station_id + date | weather-led, landcover/fire/date enrichment |
| dashboard-v2 `dim_region`, `dim_forest`, `dim_station_region_map`, `bridge_forest_gacc` | region / forest / one station-region assignment / forest-GACC pair | IDs; bridge pair | extension script, spatial logic |

## Kiểu dữ liệu và cột

Schema/physical types, null counts, candidate keys và per-column profiling cần tra cứu trong CSV scan artifacts:

- [Silver schema catalog CSV](../../reports/eda/schema_profiling/schema_catalog.csv)
- [Silver column profile](../../reports/eda/schema_profiling/column_profile.csv)
- [Silver key validation](../../reports/eda/schema_profiling/key_validation.csv)
- [Gold current column dictionary](../../reports/eda/gold/outputs/gold_column_dictionary.csv) không thay Silver catalog.

Phần profile Silver là **EDA-REPORTED**, có thể phản ánh timestamp gần thời điểm scan; parquet physical schema là bằng chứng kiểu dữ liệu. Không lấy kiểu từ tên cột. Các bảng dùng cột cùng tên không nhất thiết cùng semantic unit. Đơn vị cần căn cứ `reports/eda/bronze/03_BRONZE_SCHEMA_AND_DATA_DICTIONARY.md` và transformation code, hoặc ghi chưa xác minh.

## Quy tắc diễn giải

`station_id + date` là candidate grain cho station-day tables; uniqueness đã được báo cáo trong key validation. HMS event fact, geography bridge và raw spatial layers có grain khác. `bridge_forest_gacc` là many-to-many: 159 pairs/109 forest theo scan cũ; 39 forest có nhiều GACC. Station map extension có một row/station trong báo cáo scan. Không join bridge trực tiếp vào station-day facts nếu chưa xác định cardinality.

Đây là dictionary index, không thay schema catalog machine-readable bởi CSV. Mọi cột vật lý có trong các artifacts được liên kết; khi cần tái kiểm tra, phải scan đúng file hiện tại và ghi phương pháp.
