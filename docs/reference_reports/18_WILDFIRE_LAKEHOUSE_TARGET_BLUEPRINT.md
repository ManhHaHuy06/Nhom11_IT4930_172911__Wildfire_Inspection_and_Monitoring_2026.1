# WILDFIRE LAKEHOUSE — TARGET SYSTEM BLUEPRINT

**Phiên bản:** 1.0  
**Trạng thái:** Thiết kế kiến trúc mục tiêu — chưa triển khai  
**Phạm vi:** Chuẩn hóa và kết nối toàn bộ quy trình thu thập dữ liệu, Bronze/Silver/Gold, huấn luyện mô hình, suy luận dự báo và Dashboard  
**Tài liệu đầu vào:** `AGENTS.md` và bộ tài liệu `docs/system_audit/` trong gói `docs.zip`  
**Nguyên tắc cốt lõi:** Giữ nguyên dữ liệu và business logic đã được xây dựng; thay đổi hạ tầng, cách điều phối, lưu trữ, triển khai và kết nối các thành phần.

---

## 1. Mục tiêu và định hướng

### 1.1. Mục tiêu tổng thể

Cải tiến hệ thống theo dõi, phân tích và cảnh báo nguy cơ cháy rừng thành một Lakehouse có khả năng vận hành đầu-cuối:

1. Tự động thu thập dữ liệu từ các nguồn hiện hành.
2. Lưu trữ dữ liệu gốc và dữ liệu đã chuẩn hóa tập trung trên object storage.
3. Kiểm tra chất lượng dữ liệu trước và sau mỗi bước biến đổi.
4. Biến đổi Bronze → Silver → Gold theo đúng quy tắc hiện có.
5. Tạo dữ liệu huấn luyện, huấn luyện/đánh giá mô hình và quản lý phiên bản mô hình.
6. Chạy suy luận theo batch để tạo điểm dự báo cho từng trạm/ngày và các mức tổng hợp theo rừng/khu vực.
7. Cung cấp dữ liệu đã tính toán sẵn cho Dashboard thông qua lớp serving/API.
8. Điều phối toàn bộ quy trình bằng DAG, có retry, resume, backfill, log, lineage và kiểm soát phiên bản.
9. Có thể tái chạy một nguồn, một khoảng thời gian hoặc một tầng mà không phải chạy lại toàn bộ hệ thống.
10. Có thể đối chiếu kết quả giữa hệ thống cũ và mới để chứng minh việc chuyển đổi công cụ không làm thay đổi ý nghĩa dữ liệu.

### 1.2. Không phải mục tiêu

- Không viết lại toàn bộ logic xử lý dữ liệu đã có chỉ vì chuyển sang Spark.
- Không thay đổi định nghĩa nhãn, feature, ngưỡng phân loại, phép tổng hợp hoặc chỉ số Dashboard nếu chưa có phê duyệt nghiệp vụ.
- Không mặc định mọi dữ liệu phải xử lý streaming. Thiết kế hiện tại ưu tiên **batch processing**; không đưa Kafka vào kiến trúc khi chưa có yêu cầu độ trễ thực sự cần streaming.
- Không chuyển tất cả dữ liệu thành một bảng lớn. Mỗi bảng phải giữ đúng grain, khóa và mục đích sử dụng.
- Không xem điểm mô hình là xác suất cháy đã hiệu chuẩn nếu chưa có kiểm định calibration.
- Không xem việc không có HMS detection là bằng chứng chắc chắn không xảy ra cháy.

### 1.3. Quy tắc bảo toàn hệ thống hiện có

Đây là dự án **refactor hạ tầng và orchestration, không phải tái định nghĩa nghiệp vụ**.

Các thành phần cần tái sử dụng sau khi kiểm thử:

- Logic thu thập và chuẩn hóa riêng của từng nguồn.
- Logic đọc GridMET, xử lý HMS, chuẩn hóa hình học USFS/GACC và xử lý raster LANDFIRE.
- Quy tắc tạo station từ GridMET, forest và LANDFIRE.
- Quy tắc tạo weather facts, fire detection facts, station-fire daily và mart station daily.
- Quy tắc quarantine, xử lý NULL, duplicate, unmatched và các kiểm tra chất lượng.
- Logic tạo feature lịch sử, nhãn tương lai, feature allowlist, cách chia tập theo thời gian.
- Logic tạo dự báo lịch sử và các phép tổng hợp phục vụ Dashboard.
- Các metric, định nghĩa grain và cách diễn giải đang được Dashboard sử dụng.

Không được tự ý thay đổi công thức chỉ để phù hợp với một engine mới. Trước khi thay engine phải có baseline và kiểm thử parity.

---

## 2. Hiện trạng hệ thống đã xác nhận

Phần này ghi lại hiện trạng từ bộ tài liệu kiểm toán, không khẳng định rằng mọi thành phần đã chạy thành công trong lần kiểm toán. Các số lượng dưới đây là **snapshot EDA tại thời điểm kiểm toán 2026-11-18**, không phải số liệu bất biến.

### 2.1. Các nguồn dữ liệu hiện hành

| Nguồn | Nội dung | Dạng dữ liệu chính | Vai trò |
|---|---|---|---|
| GridMET | Dữ liệu khí tượng theo biến/năm | NetCDF | Tạo station grid và weather theo station/ngày |
| NOAA HMS | Hotspot/fire detections | Archive ZIP và Parquet đã chuẩn hóa | Tạo sự kiện phát hiện, gán forest/GACC/station |
| LANDFIRE | Environmental Vegetation / tree-class raster | ZIP, TIFF, metadata | Lọc/chọn station theo lớp thảm thực vật |
| USFS | Ranh giới rừng | GeoJSON/Shapefile ZIP | Không gian rừng, gán sự kiện và station |
| GACC | Ranh giới Geographic Area Coordination Center | GeoJSON/ArcGIS | Phân vùng quản lý, tổng hợp Dashboard |

**MTBS đã bị loại bỏ hoàn toàn khỏi dự án.** Không được đưa MTBS vào source registry, crawler, Bronze, Silver, Gold, ML, Dashboard hoặc kiến trúc mục tiêu. Các tham chiếu code/tài liệu lịch sử còn sót chỉ là technical debt; không được tự ý chạy runner có khả năng gọi lại nguồn này.

### 2.2. Cấu trúc local được kiểm toán

```text
src/
  crawler, config, common utilities, Bronze validation, Silver builder

data/
  bronze/
    geography/
    gridmet/
    landfire/
    manifests/
    noaa_hms/
  silver/
    dimensions/
    facts/
    integrated/
    dashboard_v2/
    quarantine/
    reports/
  gold/
    dashboard/
    ml/
    serving_v2/
    reports/

models/
  wildfire_xgboost/

docs/
reports/
```

Các đường dẫn trên mô tả layout được tài liệu kiểm toán ghi nhận. Khi triển khai phải inventory filesystem thật để xác nhận lại; không dùng số liệu snapshot thay cho kiểm kê hiện tại.

### 2.3. Quy mô dữ liệu theo snapshot kiểm toán

| Tầng/nhóm | Thông tin được báo cáo |
|---|---|
| Bronze | 1.059 files, khoảng 15,39 GB |
| Bronze GridMET | 30 NetCDF files, 15 biến × 2 năm theo naming convention |
| Bronze HMS | 2 Parquet năm 2023 và 2024; tổng khoảng 4.265.435 rows theo EDA |
| Bronze LANDFIRE | 986 files thuộc nhiều giai đoạn raster, archive, sidecar, manifest và log; không đồng nghĩa 986 raster cuối |
| Silver | 10 core logical products và 4 dashboard-v2 additions, chưa tính geometry representations, quarantine, reports và backups |
| Gold | 18 Parquet tables trong snapshot hiện tại |
| Gold ML feature source | `gold_ml_station_day_features.parquet`: 26.046.168 rows × 221 columns |
| Gold ML label index | `gold_ml_label_index.parquet`: 26.046.168 rows × 8 columns |
| Gold tổng | Tổng row sum theo các artifacts được scan khoảng 69.431.025; đây không phải số entity distinct |

Các số liệu này phải được kiểm tra lại bằng inventory mới trước khi migrate. Không được dùng chúng làm số lượng kỳ vọng cứng trong code.

### 2.4. Các entry point hiện có

| Thành phần | Vai trò |
|---|---|
| `src/crawl_gridmet.py` | Thu thập GridMET |
| `src/crawl_noaa_hms.py` | Thu thập và chuẩn hóa NOAA HMS |
| `src/crawl_geography.py` | Thu thập USFS/GACC |
| `src/crawl_landfire.py` | Gửi job, tải và xử lý LANDFIRE |
| `src/validate_bronze.py` | Kiểm tra Bronze preflight |
| `src/build_silver.py` | Bronze → Silver core |
| `build_silver_dashboard_extension.py` | Tạo các dimension/map/bridge cho Dashboard |
| `gold_pipeline.py` | Silver → Gold ML và legacy Dashboard |
| `build_gold_serving.py` | Tạo Gold serving-v2 |
| `train_wildfire_xgboost.py` | Huấn luyện XGBoost |
| `evaluate_wildfire_xgboost_after_training.py` | Đánh giá và chọn threshold |
| `run_historical_inference.py` | Batch inference theo station/ngày |
| `wildfire_dashboard.py` | Streamlit Dashboard, truy vấn dữ liệu qua DuckDB |

**Cảnh báo:** tài liệu kiểm toán xác nhận `run_pipeline.py` còn tham chiếu crawler của nguồn đã retire. README cũng cảnh báo không chạy builders/runner bị ảnh hưởng cho tới khi được review. Vì vậy không chạy runner nguyên trạng trong quá trình thiết kế hoặc migrate. Việc xử lý code residue là một change request riêng, phải đảm bảo không khôi phục MTBS.

---

## 3. Kiến trúc mục tiêu đề xuất

### 3.1. Bộ công cụ mục tiêu

| Thành phần | Công cụ đề xuất | Trách nhiệm |
|---|---|---|
| Container runtime | Docker Engine + Docker Compose | Đóng gói và khởi chạy các dịch vụ |
| Object storage | MinIO | Lưu trữ tập trung Bronze/Silver/Gold, manifests và model artifacts |
| Orchestration | Apache Airflow | Điều phối DAG, dependency, retry, backfill, lịch chạy |
| Batch compute | Apache Spark (PySpark) | Xử lý batch phân tán khi benchmark chứng minh cần thiết |
| Data format | Parquet | Định dạng dữ liệu phân tích dạng cột cho Silver/Gold |
| Source adapters | Python hiện có | Gọi API/tải file/chuẩn hóa riêng theo nguồn |
| Lightweight query / validation | DuckDB + PyArrow | Kiểm tra Parquet, đối chiếu, truy vấn và hỗ trợ Dashboard |
| ML | XGBoost + scikit-learn (theo code hiện có) | Training, evaluation, inference |
| Model tracking | MLflow (đề xuất) | Theo dõi run, parameters, metrics và phiên bản model |
| Serving API | FastAPI (đề xuất) | Cung cấp endpoint đọc dữ liệu Dashboard và trạng thái pipeline |
| Dashboard | Streamlit hiện có | Hiển thị bản đồ, khu vực, rừng, trạm và dự báo |
| Monitoring | Airflow logs + structured logs; Prometheus/Grafana ở giai đoạn sau | Quan sát pipeline và hạ tầng |

Không bắt buộc phải triển khai tất cả công cụ trong một lần. MinIO và chuẩn hóa hợp đồng dữ liệu là nền móng; Spark, MLflow, API và monitoring được bổ sung theo từng giai đoạn.

### 3.2. Sơ đồ tổng thể

```mermaid
flowchart TB
    subgraph SOURCES["1. DATA SOURCES"]
        GM["GridMET"]
        HMS["NOAA HMS"]
        LF["LANDFIRE"]
        USFS["USFS Forest Boundaries"]
        GACC["GACC Boundaries"]
    end

    subgraph ORCH["2. ORCHESTRATION"]
        AF["Apache Airflow"]
        REG["Source Registry / Config"]
    end

    subgraph INGEST["3. INGESTION"]
        PY["Python Source Adapters"]
        PRE["Bronze Preflight + Source QC"]
    end

    subgraph STORAGE["4. MINIO LAKEHOUSE"]
        B["BRONZE - immutable source snapshots"]
        S["SILVER - typed and validated tables"]
        GML["GOLD / ML"]
        GD["GOLD / DASHBOARD"]
        META["Metadata / Manifests / Lineage"]
        MOD["Model Artifacts"]
        PRED["Prediction Outputs"]
    end

    subgraph COMPUTE["5. BATCH PROCESSING"]
        SP["PySpark / Python Transform Jobs"]
        DQ["Data Quality Gates + Quarantine"]
        ML["Training + Evaluation"]
        INF["Batch Inference"]
        SERVE["Gold Serving Builders"]
    end

    subgraph APP["6. CONSUMPTION"]
        API["FastAPI Serving Layer"]
        DASH["Streamlit Dashboard"]
        USERS["Users / Operators"]
    end

    GM --> AF
    HMS --> AF
    LF --> AF
    USFS --> AF
    GACC --> AF
    REG --> AF
    AF --> PY
    PY --> PRE
    PRE --> B
    B --> SP
    SP --> DQ
    DQ --> S
    S --> SERVE
    S --> ML
    ML --> MOD
    ML --> GML
    GML --> INF
    MOD --> INF
    INF --> PRED
    PRED --> SERVE
    SERVE --> GD
    GD --> API
    PRED --> API
    API --> DASH
    DASH --> USERS
    AF --> META
    PY --> META
    SP --> META
    ML --> META
    INF --> META
```

### 3.3. Nguyên tắc kiến trúc

- MinIO là object storage trung tâm, không phải compute engine hay database SQL.
- Airflow điều phối công việc; không chứa business transformation logic lớn bên trong DAG. DAG gọi các job/script có thể chạy độc lập.
- Python adapters chịu trách nhiệm giao tiếp nguồn; Spark/Python jobs chịu trách nhiệm biến đổi.
- Bronze giữ snapshot nguồn và dữ liệu thu thập; không ghi đè snapshot đã công bố.
- Silver giữ dữ liệu đã chuẩn hóa theo schema, grain và quan hệ rõ ràng.
- Gold được tách nhánh rõ ràng: `ml` và `dashboard/serving`.
- Model artifacts và prediction outputs phải được version hóa, không lưu lẫn trong bảng Gold nghiệp vụ.
- Dashboard không tự tính các phép tổng hợp nặng trên hàng chục triệu dòng khi có thể precompute ở Gold.
- Mọi stage phải nhận input/output path, run ID, date range và config rõ ràng; không phụ thuộc working directory ngẫu nhiên.
- Không có bước nào được phép thay đổi business semantics chỉ vì chuyển từ Pandas/DuckDB sang Spark.

---

## 4. Quy trình thu thập dữ liệu (Crawling / Ingestion)

### 4.1. Source Registry

Tạo một cấu hình nguồn tập trung, ví dụ `configs/sources.yaml`, chứa thông tin phi bí mật:

- source key và trạng thái enabled/disabled;
- adapter/module được sử dụng;
- endpoint hoặc URL template công khai;
- loại dữ liệu và định dạng;
- chu kỳ thu thập;
- date range;
- bbox hoặc AOI;
- schema version;
- Bronze destination prefix;
- quy tắc retry/timeout;
- cách kiểm tra file đã tồn tại và checksum.

Secrets/token nếu sau này có phải được inject qua environment/secret manager; không ghi vào YAML, DAG, log hay tài liệu.

Cấu hình hiện được audit ghi nhận gồm thời gian mặc định 2023-01-01 đến 2024-12-31 và CONUS bounding box; phải xác minh lại config thực tế và không hard-code những giá trị này vào toàn bộ job.

### 4.2. Cách chạy từng crawler

**GridMET**
1. Airflow xác định năm/biến cần thu thập.
2. Python adapter tải NetCDF theo variable/year.
3. Kiểm tra file không rỗng, mở được NetCDF, có biến yêu cầu và metadata tối thiểu.
4. Tính SHA-256, kích thước, thời điểm tải, URL nguồn và config fingerprint.
5. Upload file vào Bronze theo cấu trúc ổn định.
6. Ghi manifest; chỉ đánh dấu task thành công sau khi kiểm tra object đã upload.

**NOAA HMS**
1. Xác định archive năm hoặc khoảng thời gian cần thu thập.
2. Tải archive ZIP và giữ bản gốc.
3. Chạy parser hiện có: chuẩn hóa ngày `YYYYDDD`, giờ UTC, geometry/coordinate về EPSG:4326, alias fields, lọc null date/coordinates, bbox/year filter và exact-row dedup như logic hiện hành.
4. Lưu archive gốc và Parquet normalized vào các prefix riêng biệt trong Bronze.
5. Ghi số record input/output, số record lọc, duplicate và checksum vào manifest.
6. Không diễn giải HMS absence là không cháy.

**USFS và GACC**
1. Tải polygon source theo cơ chế hiện tại.
2. Lưu bản tải gốc và bản normalize/repaired thành các object riêng.
3. Ghi CRS, source layer/version, ngày lấy dữ liệu, số feature và trạng thái geometry.
4. Giữ đúng quan hệ forest–GACC many-to-many; không ép thành 1:1.

**LANDFIRE**
1. Xác định AOI/forest và phiên bản LANDFIRE.
2. Submit/poll job và tải kết quả.
3. Giữ archive và các raster stage cần thiết theo chính sách retention.
4. Kiểm tra TIFF, CRS, resolution, NoData, bounds và tree-class selection.
5. Giữ quy tắc EVC tree class 110–199 đã được audit ghi nhận, trừ khi có change request.
6. Ghi riêng trạng thái từng AOI/forest; không suy ra coverage toàn vùng từ số job thành công.

### 4.3. Incremental ingestion

- Chỉ thu thập phần thời gian hoặc source version mới/chưa có.
- Dùng source key + partition/date + source version + checksum để nhận diện dữ liệu.
- Nếu object cùng key và cùng checksum: skip, không upload lại.
- Nếu cùng key nhưng khác checksum: không tự ghi đè; tạo conflict record và yêu cầu quyết định.
- Nếu nguồn cập nhật dữ liệu lịch sử: tạo snapshot/version mới, không sửa snapshot đã công bố.
- Có tham số backfill theo source và date range.
- Retry chỉ áp dụng cho lỗi tạm thời; lỗi schema/contract phải fail fast.

### 4.4. Bronze layout đề xuất

```text
s3://wildfire-bronze/
  gridmet/
    source_snapshot/year=2023/variable=tmmx/...
    source_snapshot/year=2024/variable=tmmx/...
  noaa_hms/
    archives/year=2023/...
    archives/year=2024/...
    normalized/year=2023/...
    normalized/year=2024/...
  landfire/
    version=LF2024_EVC/forest_id=.../...
    manifests/...
  geography/
    usfs/source_snapshot/...
    usfs/normalized/...
    gacc/source_snapshot/...
    gacc/normalized/...
  manifests/
    run_id=.../...
```

Đây là logical layout. Tên file và partition keys cuối cùng phải dựa trên inventory/schema thật. Không ép NetCDF/TIFF thành Parquet ở Bronze nếu việc đó làm mất dữ liệu gốc hoặc metadata nguồn.

---

## 5. Quy trình Bronze → Silver

### 5.1. Mục tiêu Silver

Silver là tầng dữ liệu đã được chuẩn hóa, kiểm tra và có schema/grain rõ ràng. Mọi transformation phải tái sử dụng quy tắc hiện tại trong `src/build_silver.py` và dashboard extension; không được viết lại công thức khi chưa có parity test.

### 5.2. Các nhóm transformation đã được ghi nhận

| Silver output | Nguồn | Quy tắc hiện có cần bảo toàn |
|---|---|---|
| `dim_forest` | USFS | Repair geometry, CRS normalization, clip CONUS, chuẩn hóa ID/name, dissolve theo forest ID |
| `dim_gacc` + attributes | GACC | Geometry normalization/repair, chuẩn hóa ID/name, dissolve; thuộc tính tách riêng |
| `dim_station` | GridMET + USFS + LANDFIRE | Tạo candidate grid trong bbox, spatial `within` forest, sample raster, giữ tree EVC code 110–199, tạo stable hash ID, xử lý duplicate |
| `fact_landcover_station` | LANDFIRE + station | Lưu thuộc tính landcover theo station |
| `fact_weather_daily` | GridMET + station | Extract nearest coordinate theo biến, concat variable/year, merge station/date, cast/type/date normalization, domain/consistency checks, FK validation |
| `fact_fire_detection` | HMS + USFS/GACC + station | Kiểm tra date/coordinate, duplicate checks, FRP<0 quarantine và set NULL theo logic hiện tại, spatial LEFT joins, nearest station match ≤2.000m trong EPSG:5070 |
| `fact_fire_station_daily` | HMS detection | Chỉ aggregate detection có station attribution; group station/date; count và FRP metrics |
| `mart_station_daily` | Weather + landcover + fire daily + date | Weather-led grain station/date; LEFT enrichment; giữ station-day weather ngay cả khi không có fire-day match |
| Dashboard extension | Silver core + geography | Tạo region/forest/station-region mapping và forest-GACC bridge theo logic hiện tại |

Các row counts trong audit là EDA snapshots, không được dùng làm hard-coded expected counts. Ví dụ: audit từng báo cáo 36.276 station, 26.517.756 weather station-days, 4.265.435 HMS detections, 30.536 station-fire daily rows và 159 forest-GACC bridge pairs; khi triển khai phải tính lại và so sánh theo đúng snapshot đầu vào.

### 5.3. Silver layout đề xuất

```text
s3://wildfire-silver/
  dimensions/
    dim_date/
    dim_station/
    dim_forest/
    dim_gacc/
    dim_region/
  facts/
    fact_landcover_station/
    fact_weather_daily/
    fact_fire_detection/
    fact_fire_station_daily/
  integrated/
    mart_station_daily/
  dashboard_v2/
    dim_station_region_map/
    bridge_forest_gacc/
    ...
  quarantine/
    source=.../run_id=.../...
  quality/
    run_id=.../...
  manifests/
    run_id=.../...
```

Parquet là định dạng mặc định cho bảng phân tích; geometry có thể tiếp tục lưu GeoJSON/GeoParquet tùy tính tương thích thực tế. Không chuyển đổi định dạng geometry chỉ vì muốn đồng nhất file extension.

### 5.4. Quy tắc chất lượng bắt buộc

1. Schema: kiểm tra required columns, physical types và schema version.
2. Type: parse/cast có thống kê parse failures.
3. Range: kiểm tra bbox, date range và domain constraints theo từng biến.
4. Null: phân biệt null nguồn, null do parse, null do unmatched join và null do QC.
5. Uniqueness: kiểm tra theo grain/key thực tế, không mặc định mọi bảng có cùng key.
6. Referential: kiểm tra station/forest/GACC foreign keys và orphan rows.
7. Spatial: geometry validity, CRS, spatial predicate, nearest distance và unmatched.
8. Temporal: date range, duplicate station/date, continuity của chuỗi ngày.
9. Business: FRP âm, weather consistency và các cờ review theo quy tắc hiện có.
10. Quarantine: giữ record bị loại để review, kèm reason code và source lineage.

Các khái niệm phải phân biệt: `NULL`, unmatched, filtered, duplicate, quarantined và no source coverage. Không tự động xóa outlier hoặc thay NULL bằng zero.

### 5.5. Quy tắc join không được phá vỡ

- Weather và mart có grain station/date.
- Fire detection có grain event/detection.
- Fire station daily có grain station/date nhưng chỉ từ detections có station match.
- `bridge_forest_gacc` là many-to-many. Không join trực tiếp vào station-day facts nếu chưa kiểm soát fan-out.
- Station-region mapping là quan hệ riêng; phải kiểm tra uniqueness station trước khi join.
- Mart là weather-led. Không có fire match không có nghĩa là không cháy.
- HMS detection được gán station theo nearest station trong bán kính hiện có; unmatched phải tiếp tục được biểu diễn đúng, không ép station_id.

### 5.6. Calendar continuity

ML hiện dùng cửa sổ 7 rows trước và 7 rows tương lai. Audit lưu ý 7 rows không tự động chứng minh 7 ngày liên tiếp. Trong pipeline mới phải:
- Giữ nguyên hành vi hiện tại để tái tạo baseline.
- Thêm validation phát hiện khoảng trống ngày.
- Ghi rõ số row và số calendar days thực tế.
- Chỉ thay đổi định nghĩa cửa sổ nếu người dùng phê duyệt nghiệp vụ và có đánh giá lại model.

---

## 6. Quy trình Silver → Gold

Gold phải có hai nhánh độc lập, dùng chung Silver nhưng không trộn mục đích:

1. **Gold ML:** dữ liệu feature/label cho training và inference.
2. **Gold Dashboard/Serving:** bảng tổng hợp sẵn cho các trang Dashboard.

### 6.1. Gold ML

Input chính: `mart_station_daily`.

Các đặc trưng đã được audit ghi nhận:
- Lag weather T-6 đến T.
- Rolling 7-row mean/min/max/population standard deviation.
- Last value và delta (T trừ T-6).
- Month sine/cosine.
- Fire-history signals.
- Last-fire timing.
- HMS detection-at-current-day signals.
- Nhãn mục tiêu dựa trên fire occurrence trong cửa sổ tương lai T+1 đến T+7, cùng các trường hỗ trợ target.

Artifacts hiện có:
- `gold_ml_station_day_features.parquet`: 26.046.168 × 221 trong snapshot.
- `gold_ml_label_index.parquet`: 26.046.168 × 8 trong snapshot.

**Feature allowlist là hợp đồng bắt buộc.** Training script hiện khai báo 207 predictor columns; không được lấy toàn bộ 221 cột làm feature. Các cột target/support như `y_fire_next_7d`, `target_fire_days_7d`, `target_hms_detection_count_7d`, `future_days_available`, `_future_n` phải không xuất hiện trong predictor matrix.

Quy trình:
1. Tạo ML feature/label tables từ mart.
2. Validate station/date key, window availability, temporal continuity diagnostics và feature schema.
3. Lưu feature dataset version theo data snapshot + code version.
4. Training job đọc đúng feature allowlist.
5. Giữ sampling và date split hiện tại cho baseline trước khi có thay đổi được phê duyệt.
6. Evaluate trên validation/test theo thời gian; không random row split thay thế.
7. Chọn threshold từ validation theo đúng phương pháp hiện có.
8. Lưu model, parameters, feature list, metrics, threshold và metadata.
9. Chỉ promote model sau khi có tiêu chí acceptance rõ ràng.

### 6.2. Model artifact management

Đề xuất cấu trúc:

```text
s3://wildfire-artifacts/
  models/
    wildfire_xgboost/
      model_version=1/
        model.json
        feature_schema.json
        feature_allowlist.json
        training_config.yaml
        metrics.json
        threshold.json
        evaluation_report.md
        data_lineage.json
      model_version=2/
        ...
  mlflow/
    experiments/...
```

Yêu cầu:
- Model version bất biến sau khi publish.
- Mỗi model phải gắn `model_version`, `run_id`, training data snapshot, code commit, parameters, feature schema, metrics, threshold và ngày tạo.
- Không chỉ lưu file model; phải lưu đầy đủ thông tin để tái lập và diễn giải model.
- Model registry/MLflow là lớp metadata/tracking; file model thật vẫn lưu trên MinIO.
- Không tự động promote model mới chỉ vì training job chạy thành công.
- Có trạng thái `candidate`, `validated`, `production`, `archived` hoặc trạng thái tương đương.

### 6.3. Evaluation

Evaluation job cần lưu:
- Accuracy, precision, recall, F1/F2 nếu đang sử dụng.
- PR-AUC, ROC-AUC, Brier score nếu có trong evaluation code.
- Confusion matrix và threshold.
- Metrics theo thời gian và nhóm khu vực nếu có đủ dữ liệu.
- Calibration diagnostics trước khi gọi score là xác suất.
- Model card / limitations: HMS label semantics, class imbalance, unmatched station và giới hạn ground truth.

Kết quả evaluation không được ghi đè model production. Threshold phải đi cùng model version.

### 6.4. Batch inference

Input:
- Gold ML feature dataset hoặc feature partitions mới.
- Model version đã được phê duyệt.
- Station-region/forest mapping cần thiết cho serving.

Inference job:
1. Đọc model version cố định.
2. Đọc đúng feature allowlist và schema.
3. Xử lý theo batch/chunk, không nạp toàn bộ feature dataset lớn vào RAM.
4. Tạo prediction theo station/date/run.
5. Lưu score, threshold, risk category, model version, inference run ID và timestamp.
6. Không gọi score là calibrated probability nếu chưa có calibration evidence.
7. Kiểm tra số station/date đầu vào và đầu ra, null, duplicate, missing mapping.
8. Publish prediction detail sau khi validation thành công.

Đề xuất output:

```text
s3://wildfire-gold/
  predictions/
    model_version=.../
      inference_date=YYYY-MM-DD/
        run_id=.../
          station_predictions/
```

Nếu giữ bucket artifacts riêng, prediction output có thể đặt trong `wildfire-gold/predictions/`; model binaries và model tracking metadata đặt trong `wildfire-artifacts/`.

### 6.5. Gold Dashboard / Serving

Giữ hai nhóm sản phẩm hiện có trong giai đoạn chuyển đổi:
- Legacy dashboard products.
- Serving-v2 products.

Chỉ hợp nhất hoặc loại bỏ legacy sau khi đối chiếu schema, metric và tất cả consumer của Dashboard.

Các nhóm bảng đã được audit ghi nhận gồm:

**Fire/event**
- `gold_fire_hotspots`
- `gold_fire_daily`
- `gold_fire_forest_daily`
- `gold_fire_gacc_daily`

**Weather / forest / region**
- `gold_weather_forest_daily`
- `gold_forest_monthly`
- `gold_region_daily`
- `gold_forest_daily`
- `gold_region_monthly`

**Overview / latest**
- `gold_station_latest`
- `gold_region_overview`
- `gold_forest_overview`
- `gold_system_overview`

**Prediction**
- `gold_prediction_station_historical`
- `gold_prediction_region`
- `gold_prediction_forest`

Các bảng prediction region/forest phải gắn rõ inference run/model version. Không trộn kết quả của nhiều model/run nếu không có dimension phân biệt.

### 6.6. Gold layout đề xuất

```text
s3://wildfire-gold/
  ml/
    features/
    labels/
  dashboard/
    legacy/
    serving_v2/
      fire/
      weather/
      forest/
      region/
      overview/
      station/
  predictions/
    station/
    forest/
    region/
  reports/
  manifests/
```

Mỗi bảng cần có contract: table name, schema version, grain, primary/candidate key, partition columns, source tables, transformation version, refresh strategy và consumer.

---

## 7. Kết nối dữ liệu tới Dashboard

### 7.1. Kiến trúc serving

Đề xuất tách rõ ba lớp:

1. **Gold tables:** các Parquet đã tổng hợp và kiểm tra.
2. **Serving API:** FastAPI đọc Gold, áp dụng filter/authorization và trả response ổn định.
3. **Streamlit:** giao diện người dùng; không chứa logic ETL hoặc truy vấn dữ liệu thô quá nặng.

DuckDB có thể được dùng bên trong API để truy vấn Parquet trên MinIO thông qua S3-compatible endpoint, hoặc API có thể đọc qua một query layer khác sau benchmark. Không nên mặc định DuckDB là database server dùng chung cho nhiều worker nếu chưa kiểm tra concurrency và workload.

### 7.2. Data flow tới Dashboard

```mermaid
flowchart LR
    S["Silver"] --> G["Gold serving builders"]
    P["Station predictions"] --> G
    G --> M["MinIO Gold Parquet"]
    M --> Q["DuckDB query layer"]
    Q --> A["FastAPI endpoints"]
    A --> D["Streamlit Dashboard"]
```

Dashboard không nên tự đọc toàn bộ Bronze/Silver để dựng KPI. Dashboard chủ yếu đọc Gold serving tables và một số dimension/reference tables đã được chuẩn hóa.

### 7.3. Nhóm thông tin Dashboard

Các trang cần tiếp tục được đối chiếu với UI hiện tại; dưới đây là nhóm dữ liệu mục tiêu theo các bảng Gold hiện có:

**Tổng quan hệ thống/khu vực**
- Số lượng rừng, khu vực, station và trạng thái dữ liệu.
- Tổng quan fire detections theo thời gian.
- Tình hình dự báo theo khu vực: điểm dự báo trung bình, P90, điểm cao nhất, số station vượt ngưỡng và các mức phân loại.
- HMS detections theo GACC/khu vực/rừng tùy bộ lọc.
- Thời điểm cập nhật dữ liệu và inference run đang được hiển thị.

**Bản đồ cháy rừng và HMS**
- Điểm HMS detection từ Gold fire hotspot/event.
- Lọc theo ngày, khu vực, rừng và GACC.
- Phân biệt event detection với model prediction.
- Không diễn giải HMS là ground truth đầy đủ.

**Bản đồ dự báo**
- Prediction theo station/date/run.
- Màu hoặc nhãn theo risk band dựa trên threshold của đúng model version.
- Tooltip có score, threshold, risk category, ngày dự báo, model version và dữ liệu đầu vào.
- Có khả năng xem lịch sử inference; không ghi đè lịch sử cũ.

**Quản lý trạm**
- Station metadata, forest/region mapping, dữ liệu thời tiết mới nhất.
- Prediction gần nhất và trạng thái dữ liệu.
- Trạm thiếu mapping phải hiển thị trạng thái chưa gán, không tự gán vào khu vực.

**Chi tiết rừng/khu vực**
- Weather/fire/prediction theo ngày/tháng.
- Các metric precomputed từ Gold.
- Hiển thị nguồn, thời điểm cập nhật và mức độ bao phủ dữ liệu.

### 7.4. API contract đề xuất

Các endpoint là đề xuất, phải được đối chiếu với trang Dashboard hiện tại trước khi chốt:

```text
GET /api/v1/overview
GET /api/v1/regions
GET /api/v1/regions/{region_id}/overview
GET /api/v1/forests
GET /api/v1/forests/{forest_id}/overview
GET /api/v1/stations
GET /api/v1/stations/{station_id}
GET /api/v1/fire/detections
GET /api/v1/predictions/stations
GET /api/v1/predictions/regions
GET /api/v1/predictions/forests
GET /api/v1/pipeline/status
GET /api/v1/models/active
```

Mọi endpoint cần hỗ trợ filter thời gian/khu vực/rừng khi phù hợp, pagination cho detail lớn, response schema version và metadata `generated_at`, `data_as_of`, `model_version`, `inference_run_id` khi có liên quan.

### 7.5. Dashboard performance

- Precompute KPI và aggregation nặng ở Gold.
- Partition theo date/year/month khi workload thực tế phù hợp.
- Chỉ đọc cột cần thiết; filter pushdown và partition pruning.
- Cache có key chứa filter + Gold dataset version + inference run; tránh cache dữ liệu cũ không rõ nguồn.
- Không đưa hàng triệu station prediction vào browser cùng lúc; dùng spatial aggregation, viewport/filter hoặc pagination.
- Không tính average của daily averages như weighted mean nếu metric nghiệp vụ yêu cầu weighted denominator. Metric definition phải được ghi trong contract.
- Nếu không có record trong một khoảng thời gian, quy tắc hiển thị 0 hay “không có dữ liệu” phải theo định nghĩa metric và coverage; không tự động đổi NULL thành 0.

---

## 8. Airflow: điều phối quy trình đầu-cuối

Airflow DAG chỉ điều phối, truyền tham số và ghi trạng thái. Business logic nằm trong các Python/PySpark job độc lập.

### 8.1. DAG đề xuất

```mermaid
flowchart TD
    A["scheduled/manual trigger"] --> B["resolve run config"]
    B --> C1["crawl GridMET"]
    B --> C2["crawl NOAA HMS"]
    B --> C3["crawl USFS/GACC"]
    B --> C4["crawl LANDFIRE"]
    C1 --> D["Bronze validation + manifest"]
    C2 --> D
    C3 --> D
    C4 --> D
    D --> E["Bronze → Silver"]
    E --> F["Silver quality gates"]
    F --> G1["Silver dashboard extension"]
    F --> G2["Gold ML feature/label build"]
    F --> G3["Gold fire/weather serving build"]
    G1 --> H["Gold serving-v2 build"]
    G3 --> H
    G2 --> I["optional training/evaluation"]
    I --> J["model validation / approval"]
    J --> K["batch inference"]
    K --> L["prediction serving aggregates"]
    H --> M["publish Gold + API refresh"]
    L --> M
    M --> N["post-run validation + report"]
```

Training không nhất thiết chạy mỗi lần có dữ liệu mới. Cần tách lịch:
- Ingestion/Silver/Gold Dashboard theo lịch cập nhật dữ liệu.
- Training theo lịch hoặc khi có đủ dữ liệu/điều kiện.
- Inference theo lịch riêng, dùng model production đã được phê duyệt.
- Dashboard refresh sau khi Gold/prediction publish thành công.

### 8.2. DAG/task contracts

Mỗi task phải có:
- `run_id`
- `source` hoặc `stage`
- `start_date`, `end_date`
- `input_uri`, `output_uri`
- `config_version`
- `code_version`/Git commit
- `schema_version`
- `attempt_number`
- trạng thái, thời điểm bắt đầu/kết thúc
- input/output row counts
- checksum hoặc snapshot ID
- quality results
- error class và error message đã loại bỏ secrets

Task phải idempotent hoặc có cơ chế publish an toàn. Không dùng `depends_on_past` hay retry để che giấu lỗi dữ liệu.

### 8.3. Retry, resume và backfill

- Retry cho network timeout/rate limit/temporary service errors.
- Không retry vô hạn lỗi schema, invalid data contract hoặc duplicate conflict.
- Backfill theo source/date range.
- Có thể chạy lại Bronze validation mà không crawl lại.
- Có thể chạy lại Silver từ Bronze snapshot cố định.
- Có thể chạy lại Gold từ Silver version cố định.
- Có thể chạy inference từ model version và feature snapshot cố định.
- Không xóa output cũ khi retry; publish vào run/version mới và cập nhật pointer sau khi validate.

---

## 9. MinIO: lưu trữ Lakehouse

### 9.1. Bucket layout

Đề xuất dùng các bucket riêng theo mục đích:

| Bucket | Nội dung |
|---|---|
| `wildfire-bronze` | Source snapshots, raw archives, normalized Bronze inputs |
| `wildfire-silver` | Dimensions, facts, integrated marts, quarantine |
| `wildfire-gold` | ML datasets, dashboard serving, predictions và Gold reports |
| `wildfire-metadata` | Manifests, schemas, lineage, run reports, audit metadata |
| `wildfire-artifacts` | Model binaries, evaluation artifacts, MLflow artifacts |

Có thể tách Gold ML và Gold Dashboard thành hai bucket nếu policy/permission hoặc lifecycle yêu cầu; không bắt buộc ở phiên bản đầu.

### 9.2. Storage rules

- MinIO dùng persistent Docker volume; container recreation không được làm mất dữ liệu.
- Bucket private mặc định; không public-read.
- Credentials nằm trong `.env` hoặc secret management, không commit Git.
- Có health check, backup và hướng dẫn restore.
- Không dùng `latest` cho image trong cấu hình vận hành; pin version đã kiểm thử.
- Dữ liệu Bronze snapshot đã publish là immutable.
- Silver/Gold publish theo version/run ID; chỉ cập nhật current pointer sau khi kiểm tra thành công.
- Không coi ETag là SHA-256. Với kiểm tra toàn vẹn, dùng SHA-256 được tính trên nội dung file/object hoặc checksum mechanism đã xác minh.
- Không upload `.env`, credentials, cache, temporary files hoặc secrets.
- Không xóa local data sau khi upload; local source chỉ được xem xét dọn dẹp theo change request riêng sau khi backup/restore đã được thử nghiệm.

### 9.3. Object key và partitioning

Ví dụ:

```text
wildfire-silver/integrated/mart_station_daily/
  snapshot=2026-11-18/
    year=2023/month=01/part-....parquet

wildfire-gold/dashboard/serving_v2/gold_region_daily/
  dataset_version=v1/
    year=2024/month=01/part-....parquet

wildfire-gold/predictions/station/
  model_version=xgb_v001/
    inference_date=2024-12-31/
      inference_run_id=.../part-....parquet
```

Đây là ví dụ logic, không phải quyết định cuối cùng về partition columns. Partition phải dựa trên query pattern, file size và benchmark. Tránh partition quá nhỏ hoặc tạo hàng nghìn tiny files.

---

## 10. Metadata, manifests, lineage và data contracts

### 10.1. Run manifest

Mỗi lần chạy cần có manifest JSON, tối thiểu:

```json
{
  "run_id": "unique-run-id",
  "pipeline": "bronze_to_silver",
  "stage": "silver",
  "source_snapshot_ids": [],
  "input_uris": [],
  "output_uris": [],
  "started_at": "ISO-8601",
  "finished_at": "ISO-8601",
  "status": "success",
  "code_version": "git-commit",
  "config_version": "config-id",
  "schema_versions": {},
  "row_counts": {},
  "quality_checks": [],
  "checksums": {},
  "error_summary": null
}
```

Schema thực tế phải được version hóa. Không đưa secret hoặc signed URL có credential vào manifest.

### 10.2. Data contract theo bảng

Mỗi bảng Bronze/Silver/Gold cần có:
- Tên logic và URI vật lý.
- Schema và schema version.
- Grain.
- Primary/candidate keys.
- Partition columns.
- Upstream dependencies.
- Transformation/job version.
- Quality checks và threshold.
- Refresh/backfill behavior.
- Consumer downstream.
- Owner/maintainer.

### 10.3. Lineage

Lineage tối thiểu phải trả lời:
- Bảng này được tạo từ source snapshot nào?
- Dùng code commit và config nào?
- Chạy bằng run ID nào?
- Có bao nhiêu rows vào/ra?
- Bao nhiêu rows bị filter/quarantine?
- Model nào tạo prediction?
- Dashboard đang đọc Gold dataset version và inference run nào?

Có thể bắt đầu bằng manifest JSON + Airflow metadata + catalog CSV/JSON. OpenLineage/Marquez có thể được cân nhắc sau khi pipeline cơ bản ổn định.

---

## 11. Docker Compose và triển khai dịch vụ

### 11.1. Nhóm dịch vụ theo giai đoạn

**Giai đoạn nền tảng**
- MinIO server.
- MinIO console.
- Airflow metadata database.
- Airflow scheduler.
- Airflow webserver/API server theo phiên bản triển khai.
- Airflow worker/executor phù hợp cấu hình đã chọn.

**Giai đoạn compute**
- Spark runtime/job container hoặc Spark cluster nếu benchmark yêu cầu.
- Python worker image chứa source adapters và transformation code.

**Giai đoạn serving**
- FastAPI.
- Streamlit.
- DuckDB runtime trong API/serving process nếu lựa chọn này vượt qua concurrency/performance test.

**Giai đoạn observability**
- Structured logs.
- Metrics/health endpoints.
- Prometheus/Grafana hoặc hệ thống tương đương nếu cần.

### 11.2. Không chốt cấu hình trước khi biết tài nguyên

Chưa có bằng chứng về CPU/RAM/disk thực tế, số người dùng Dashboard đồng thời, SLA và tốc độ tăng dữ liệu. Do đó:
- Chưa chốt Spark standalone hay local mode.
- Chưa chốt Airflow executor.
- Chưa chốt số worker và memory.
- Chưa chốt MinIO erasure coding/distributed deployment.
- Chưa chốt catalog/table format như Iceberg.
- Chưa chốt retention/backup policy.

Ban đầu có thể triển khai single-host Docker Compose cho môi trường phát triển, nhưng phải ghi rõ đó không phải high availability production.

### 11.3. Table format

Khởi đầu nên giữ Parquet và các manifest hiện có để giảm rủi ro migration. Chỉ cân nhắc Apache Iceberg hoặc table format khác khi cần transaction, schema evolution, snapshot/time travel và concurrent writers. Nếu chuyển format phải có thử nghiệm reader compatibility và rollback.

---

## 12. Bảo đảm không thay đổi kết quả (Parity / Regression)

Đây là điều kiện bắt buộc để chứng minh pipeline mới chỉ thay đổi cách vận hành, không thay đổi nghiệp vụ.

### 12.1. Baseline

Trước khi port job:
1. Inventory file và schema.
2. Ghi lại source snapshot/checksum.
3. Ghi schema, grain, key và row counts.
4. Lưu kết quả QC và quarantine counts.
5. Lưu metric/aggregate baseline.
6. Lưu feature allowlist, target definition, train/test date boundaries và model config.
7. Lưu Dashboard metric baseline.

Không cần chạy lại toàn bộ pipeline để tạo baseline nếu có artifact/report hiện hành đáng tin cậy; phải xác định snapshot nào đang được dùng.

### 12.2. So sánh sau migration

| Kiểm tra | So sánh |
|---|---|
| Bronze | Object checksum, bytes, file count, manifest |
| Silver | Schema, row count, key uniqueness, null counts, quarantine counts |
| Join | Matched/unmatched, fan-out, orphan keys |
| Temporal | Date coverage, missing dates, window support |
| Gold ML | Feature names/order/types, label counts, target distribution |
| Model | Training config, split dates, metrics, threshold |
| Inference | Station/date key coverage, output counts, score distribution |
| Dashboard | KPI, time series, region/forest aggregates, filters |

Đối với số thực dấu phẩy động phải định nghĩa tolerance; không dùng equality tuyệt đối nếu engine thay đổi thứ tự tính toán. Mọi khác biệt phải có report giải thích và được review trước khi publish.

### 12.3. Publish an toàn

- Job ghi vào staging/run-specific prefix.
- Chạy validation.
- Nếu pass: publish dataset version và cập nhật current pointer/metadata.
- Nếu fail: giữ staging để debug hoặc quarantine; không thay thế current dataset.
- Rollback bằng cách trỏ lại version trước, không phải tái tạo dữ liệu.

---

## 13. Bảo mật và vận hành

- Secrets chỉ qua environment/secret manager.
- `.env` phải nằm trong `.gitignore`.
- Không in credentials hoặc signed URLs trong logs.
- MinIO buckets private và quyền theo service role tối thiểu.
- Dashboard/API chỉ có quyền đọc Gold và metadata cần thiết.
- Crawler có quyền ghi Bronze; transform jobs đọc Bronze/ghi Silver; Gold builders đọc Silver/ghi Gold; inference đọc model/features và ghi predictions.
- Có backup MinIO và kiểm thử restore định kỳ.
- Có disk usage monitoring, failed task alerts, data freshness alerts và quality alerts.
- Ghi lại thay đổi config/schema/model version.
- Không tự động xóa file cũ theo lifecycle cho tới khi retention và backup được phê duyệt.

---

## 14. Lộ trình triển khai theo phase

### Phase 0 — Chốt thiết kế và baseline

**Mục tiêu:** thống nhất blueprint và các hợp đồng dữ liệu.

- Đọc lại README, AGENTS, source code, configs và schema hiện tại.
- Inventory filesystem thực tế, không dùng snapshot cũ làm số liệu hiện tại.
- Phân loại active data, quarantine, reports, backups, temp, logs và retired-source residue.
- Chốt bucket/object key, run manifest, data contracts và naming.
- Chốt tài nguyên máy và phiên bản Docker.
- Chốt các tiêu chí parity.

**Điều kiện hoàn thành:** tài liệu thiết kế được duyệt; inventory và baseline có thể truy xuất; không có thay đổi dữ liệu.

### Phase 1 — MinIO storage foundation

**Mục tiêu:** dựng object storage bền vững.

- Tạo Docker Compose riêng cho MinIO.
- Tạo persistent volume, health check, console và credentials an toàn.
- Tạo buckets/private policies.
- Viết storage client dùng cấu hình environment.
- Kiểm thử upload/download/list/checksum.
- Viết backup/restore guide.

**Điều kiện hoàn thành:** MinIO khởi động ổn định; restart không mất object; quyền truy cập đúng.

### Phase 2 — Migrate dữ liệu hiện có lên MinIO

**Mục tiêu:** đưa dữ liệu local hiện có lên object storage mà không xử lý lại.

- Inventory toàn bộ Bronze/Silver/Gold/model artifacts.
- Lập mapping local path → bucket/key.
- Không bỏ sót quarantine hoặc reports; file không rõ phân loại phải đưa vào danh sách chờ quyết định.
- Loại secrets, `.env`, credentials, cache/temp theo chính sách.
- Không khôi phục hoặc upload dữ liệu thuộc nguồn đã retire nếu có residue.
- Upload theo batch, có resume.
- Verify SHA-256 bằng cách đọc lại object hoặc cơ chế checksum đã xác minh.
- Xuất upload manifest và report.
- Giữ nguyên local files.

**Điều kiện hoàn thành:** mọi object trong scope được reconcile; không có checksum mismatch; conflict được giải quyết; local data chưa bị xóa.

### Phase 3 — Storage abstraction và container hóa job hiện có

**Mục tiêu:** job có thể đọc/ghi MinIO mà không thay đổi logic.

- Tạo storage adapter thống nhất local/S3-compatible.
- Đưa path ra config.
- Containerize Python dependencies theo lock/pinned versions.
- Mỗi job nhận input/output URI và run config.
- Tách business logic khỏi CLI/runner.
- Không chạy pipeline đầy đủ cho tới khi xử lý riêng code path còn tham chiếu retired source.
- Chạy unit tests và một job nhỏ trên bản copy/snapshot kiểm thử.

**Điều kiện hoàn thành:** cùng một job có thể chạy local và MinIO; output parity đạt.

### Phase 4 — Bronze ingestion orchestration

**Mục tiêu:** Airflow điều phối crawler.

- Tạo DAG theo source.
- Có incremental parameters, retry và manifest.
- Upload Bronze immutable snapshots.
- Bronze preflight/quality gates.
- Theo dõi freshness và failure.

**Điều kiện hoàn thành:** từng crawler chạy độc lập và qua Airflow; rerun an toàn; không overwrite snapshot.

### Phase 5 — Silver batch pipeline

**Mục tiêu:** tái sử dụng transformation hiện có.

- Tách Bronze → Silver thành các job rõ input/output.
- Giữ nguyên geometry, station, weather, HMS, quarantine và mart semantics.
- Có schema/grain/key contracts.
- Chạy parity test trên snapshot cố định.
- Chỉ benchmark PySpark sau khi bản Python/DuckDB hoặc engine hiện tại được đóng gói và đo đạc.

**Điều kiện hoàn thành:** Silver mới đạt parity theo tiêu chí đã chốt.

### Phase 6 — Gold ML và Dashboard

**Mục tiêu:** tạo hai nhánh Gold độc lập và ổn định.

- Port Gold ML features/labels.
- Giữ feature allowlist và temporal split.
- Port legacy/serving-v2 Gold dashboard.
- Validate tất cả metric và keys.
- Không loại bỏ legacy products cho tới khi consumer được xác nhận không còn sử dụng.

**Điều kiện hoàn thành:** Gold ML và Dashboard có version, manifest và contract; parity đạt.

### Phase 7 — Model lifecycle và inference

**Mục tiêu:** quản lý model và dự báo có thể tái lập.

- Thêm MLflow hoặc model registry tương đương.
- Lưu model artifacts lên MinIO.
- Evaluation và approval gate.
- Batch inference theo model version.
- Lưu prediction station detail.
- Tạo region/forest prediction aggregates.
- Dashboard xác định rõ model version và inference run.

**Điều kiện hoàn thành:** có thể tái chạy inference từ model + feature snapshot đã xác định; lịch sử không bị ghi đè.

### Phase 8 — API, Dashboard và vận hành hoàn chỉnh

**Mục tiêu:** kết nối dữ liệu tới người dùng.

- FastAPI đọc Gold serving.
- Streamlit gọi API hoặc serving query layer đã chọn.
- Hiển thị data freshness, model version và run status.
- Cache, pagination, filter và performance testing.
- Alerting, backup/restore drill và runbook.

**Điều kiện hoàn thành:** chạy được luồng từ ingestion đến Dashboard trên một môi trường triển khai thống nhất.

---

## 15. Những quyết định chưa được tự ý chốt

| Vấn đề | Đề xuất ban đầu | Cần xác minh |
|---|---|---|
| Spark mode | Chưa chọn | CPU/RAM, data volume, benchmark |
| Airflow executor | Chưa chọn | Số worker, tài nguyên và cách deploy |
| Object layout | Bucket riêng theo layer | Policy, backup và lifecycle |
| Table format | Parquet trước | Có cần Iceberg transaction/time travel không |
| Catalog | Manifest + schema registry đơn giản trước | Có cần Hive Metastore/REST catalog không |
| Dashboard access | FastAPI + DuckDB query layer | Concurrency, latency, deployment |
| ML tracking | MLflow | Artifact storage, registry workflow |
| Model retraining | Lịch riêng hoặc trigger có điều kiện | Tần suất, acceptance criteria |
| Retention | Chưa đặt | Disk, backup, legal/academic requirements |
| Incremental semantics | Snapshot/versioned | Nguồn có cập nhật lịch sử không |

Không được chọn công nghệ phức tạp chỉ vì đó là thành phần phổ biến của Lakehouse. Mỗi công cụ phải giải quyết một vấn đề cụ thể và được kiểm thử trên workload thực.

---

## 16. Những rủi ro cần xử lý trước khi chạy đầu-cuối

1. **Retired-source call trong runner:** `run_pipeline.py` còn tham chiếu crawler nguồn đã loại bỏ. Phải review và xử lý bằng change request riêng trước khi orchestration runner.
2. **Overwrite behavior:** một số builder hiện có thể ghi/replace output. Cần chuyển sang staging + versioned publish.
3. **Feature/label coexistence:** ML feature file chứa target/support fields; chỉ allowlist predictor được dùng.
4. **7-row window:** phải kiểm tra calendar continuity trước khi diễn giải thành 7 ngày liên tiếp.
5. **HMS label uncertainty:** HMS không phải ground-truth đầy đủ mọi vụ cháy.
6. **Unmatched station:** nhiều detections không match station; không tự gán hoặc biến thành zero.
7. **Many-to-many bridge:** forest-GACC bridge có thể gây fan-out nếu join sai.
8. **Unweighted aggregation:** một số mean của daily aggregates có thể không tương đương weighted population mean.
9. **Score calibration:** score không tự động là xác suất cháy đã hiệu chuẩn.
10. **Hardware constraints:** file ML feature lớn; phải benchmark memory, disk, CPU và thời gian.
11. **Serving duplication:** legacy và serving-v2 cùng tồn tại; chưa được xóa một nhánh khi chưa xác nhận consumers.
12. **Snapshot drift:** số liệu trong báo cáo audit có thể cũ so với filesystem hiện tại.

---

## 17. Tiêu chí nghiệm thu hệ thống đầu-cuối

Hệ thống chỉ được coi là hoàn thành khi chứng minh được:

- [ ] MinIO persistent, private, backup/restore được.
- [ ] Các source adapters hiện hành chạy độc lập.
- [ ] MTBS không xuất hiện trong source registry, DAG hoặc lineage hiện hành.
- [ ] Bronze snapshot có manifest, checksum và khả năng incremental.
- [ ] Bronze preflight có thể fail pipeline khi dữ liệu không đạt contract.
- [ ] Silver jobs tái sử dụng đúng transformation semantics và có quarantine.
- [ ] Grain, keys, joins, null/unmatched và temporal coverage được kiểm tra.
- [ ] Gold ML có feature allowlist và label contract.
- [ ] Gold Dashboard có metric/schema contract và serving version.
- [ ] Training/evaluation lưu model version, metrics, threshold và lineage.
- [ ] Inference có thể chạy lại từ model version + feature snapshot.
- [ ] Prediction detail và aggregates có run/model identity.
- [ ] FastAPI/serving layer cung cấp dữ liệu nhất quán cho Streamlit.
- [ ] Dashboard hiển thị đúng dữ liệu, filter và trạng thái freshness.
- [ ] Airflow có retry, backfill, run status và failure alert.
- [ ] Có parity report giữa baseline cũ và pipeline mới.
- [ ] Có runbook, backup/restore guide và hướng dẫn khôi phục khi job thất bại.

---

## 18. Chỉ dẫn cho Agent/Codex khi triển khai tài liệu này

1. Đọc `AGENTS.md` trước mọi thay đổi.
2. Đọc `docs/system_audit/17_KNOWLEDGE_BASE_INDEX.md`, sau đó đọc đúng tài liệu liên quan tới stage đang triển khai.
3. Kiểm tra code/config/schema thực tế; không dùng riêng tài liệu này để suy đoán tên cột hoặc CLI arguments.
4. Phân biệt `CURRENT`, `PROPOSED`, `INFERRED`, `UNVERIFIED`.
5. Không chạy crawler, ETL, training, inference hoặc Dashboard trừ khi task được giao cho phép rõ ràng.
6. Không sửa/xóa/ghi đè Bronze/Silver/Gold hoặc model artifacts khi chưa có phạm vi và phương án rollback.
7. Không khôi phục, tải hoặc xử lý MTBS.
8. Không tiết lộ `.env`, credentials, tokens hoặc secrets.
9. Không thay đổi business logic để làm cho pipeline mới “dễ chạy hơn”.
10. Thực hiện theo từng phase; báo cáo file thay đổi, lệnh đã chạy, kết quả test và rủi ro.
11. Nếu phát hiện schema mismatch, checksum mismatch, key fan-out, unexpected row loss hoặc nguồn dữ liệu không rõ, dừng publish và báo cáo.
12. Không triển khai Spark/Airflow/MLflow/API cùng lúc nếu chưa có phase acceptance; tránh tạo một hệ thống phức tạp nhưng không kiểm chứng được.

---

## 19. Tài liệu hiện trạng cần dùng làm bằng chứng

Các tài liệu sau trong `docs/system_audit/` là nguồn chi tiết để triển khai; blueprint này không thay thế chúng:

| Tài liệu | Nội dung |
|---|---|
| `00_EXECUTIVE_SUMMARY.md` | Tóm tắt kiểm toán |
| `01_PROJECT_STRUCTURE_AND_CODE_INVENTORY.md` | Cấu trúc repo và entry points |
| `02_DATA_SOURCE_SPECIFICATION.md` | Nguồn, định dạng và giới hạn |
| `03_CRAWLING_AND_INGESTION.md` | Cơ chế crawler hiện tại |
| `04_BRONZE_LAYER_SPECIFICATION.md` | Bronze inventory/schema |
| `05_BRONZE_TO_SILVER_TRANSFORMATION.md` | Transformation Bronze → Silver |
| `06_SILVER_LAYER_DATA_DICTIONARY.md` | Silver tables, grain và keys |
| `07_SILVER_TO_GOLD_TRANSFORMATION.md` | Transformation Silver → Gold |
| `08_GOLD_MACHINE_LEARNING_SPECIFICATION.md` | Feature, label, training, evaluation, inference |
| `09_GOLD_DASHBOARD_SPECIFICATION.md` | Gold serving và Dashboard consumers |
| `10_EDA_KNOWLEDGE_BASE.md` | Kết quả EDA |
| `11_DATA_QUALITY_RULES.md` | Data quality |
| `12_CURRENT_LOCAL_EXECUTION_GUIDE.md` | Thứ tự code local hiện tại và cảnh báo |
| `13_DATA_LINEAGE_AND_DEPENDENCY_MAP.md` | Lineage |
| `14_CURRENT_SYSTEM_GAP_ANALYSIS.md` | Các khoảng trống |
| `15_TARGET_LAKEHOUSE_ARCHITECTURE.md` | Định hướng kiến trúc ban đầu |
| `16_CODE_REFERENCE_INDEX.md` | Vị trí code |
| `17_KNOWLEDGE_BASE_INDEX.md` | Chỉ mục tri thức |
| `FINAL_AUDIT_REPORT.md` | Kết luận audit |

---

## 20. Kết luận thiết kế

Kiến trúc đích là một **batch Lakehouse trên MinIO**, được điều phối bằng Airflow, dùng Python adapters để thu thập dữ liệu, tái sử dụng transformation hiện có và chỉ chuyển sang PySpark khi benchmark chứng minh cần thiết. Dữ liệu được tổ chức theo Bronze/Silver/Gold; Gold tách riêng ML và Dashboard serving. XGBoost được quản lý theo model version, chạy inference theo batch và ghi prediction outputs có lineage. FastAPI/serving query layer cung cấp dữ liệu Gold cho Streamlit.

Thứ tự đúng là:

**Bảo toàn và kiểm kê hiện trạng → MinIO → migrate dữ liệu → storage adapter/containerize → Airflow ingestion → Silver → Gold → model lifecycle/inference → API/Dashboard → monitoring và parity nghiệm thu.**

Không nên dựng đồng loạt tất cả công cụ trước khi có baseline và hợp đồng dữ liệu. Mỗi phase phải có điều kiện nghiệm thu riêng. Chỉ khi các phase này đạt mới coi hệ thống là một pipeline đầu-cuối có thể vận hành, tái lập và mở rộng.
