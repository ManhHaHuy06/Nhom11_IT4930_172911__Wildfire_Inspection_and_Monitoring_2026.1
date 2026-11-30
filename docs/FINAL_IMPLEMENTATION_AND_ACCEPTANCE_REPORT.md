# Addendum trạng thái mới nhất — 2026-11-18

> Addendum này thay thế các trạng thái cũ bên dưới khi có mâu thuẫn. Hạ tầng đã được khởi động sau lần báo cáo registry 401; hệ thống tổng thể vẫn PARTIAL.

## Trạng thái vận hành đã xác minh

| Thành phần | Trạng thái | Bằng chứng |
|---|---|---|
| Docker/Compose | OPERATIONAL | MinIO, PostgreSQL, Airflow webserver và MLflow healthy; scheduler/triggerer running. Không dừng hay xóa container dự án khác. |
| MinIO | OPERATIONAL | Buckets V2 khởi tạo; S3 upload/readback/checksum đã qua trên namespace test. Persistent data bind mount: `D:/wildfire_lakehouse_v2_data/minio`. |
| Bootstrap lịch sử | COMPLETE | 1.145 file, 24.252.437.350 byte, failures=0; `legacy_import` copy-only, readback và SHA/size xác minh. Không chạy transformation. |
| MLflow import | COMPLETE cho import | `wildfire_xgb_legacy` version 1; SHA `41557f90b526a63ab2aa1a88d71a25ea27df74019d14342b3aeaabdcff195684`; 207 feature, threshold từ metadata validation; không retrain. |
| Batch inference | PARTIAL | 10 dòng thật lấy giới hạn từ Gold legacy, model load từ MLflow, 207 features; handler quality + inference PASS; output 10x15 publish/readback trong `test_fixture`. |
| Dashboard V2 | PARTIAL | Bản copy legacy, data access lấy 14 object qua cache SHA-verified (~796.971.969 byte); AppTest 0 exception/10 selectbox; local HTTP health 200. Chưa hoàn thành parity KPI/page/map. |
| Transformations | PARTIAL | 84 unit tests PASS; raw Bronze → Silver → Gold real-sample executable flow chưa hoàn chỉnh. |
| Airflow | PARTIAL | 12 DAG parse, 0 import errors; CLI xác nhận cả 12 DAG đều paused; handler inference PASS. DagRun `dag.test()` inference gặp lỗi Airflow metadata FK `dag_run_note.user_id` → `ab_user`; chưa nghiệm thu E2E DagRun này. |

## Đối chiếu tài sản và dung lượng

Inventory copy-only: Bronze 1.059 files/15.389.823.213 bytes; Silver 45/1.813.006.629; Gold 30/7.046.400.427; model artifacts 11/3.207.081. PyArrow đọc trực tiếp từ MinIO: `gold_fire_daily` 731x8, `gold_ml_station_day_features` 26.046.168x221, `gold_prediction_region` 3.177x12. Không tìm thấy file MTBS trong inventory hoặc filename scan.

`docker system df`: images 40.16 GB; containers 996 MB; volumes 3.363 GB; build cache 45.49 GB. Free space đo sau cache: C: 19.780.964.352 bytes; D: 427.341.393.920 bytes. Dashboard cache ở `outputs/dashboard_cache/`; không dùng/prune Docker cache.

401 ban đầu gắn với tham chiếu MinIO cũ `quay.io/minio/minio`/`minio/minio`, trong khi pull PostgreSQL Docker Hub thành công. Compose V2 hiện dùng `soldevelo/minio:2026.7.17` pinned digest, một community image tương thích (không phải image upstream MinIO). Services hiện tại được xác minh healthy qua Docker Compose.

## Kiểm thử bổ sung

- `python -m pytest -q tests`: **84 passed, 0 failed, 0 skipped**, 2 warnings từ Pandas/Rasterio.
- `python -m compileall -q src dags tests scripts wildfire_dashboard.py`: exit 0.
- `python -m pip check`: không có broken requirements.
- Airflow DagBag runtime: 12 DAG, 0 import errors.
- Airflow task handler inference: quality gate PASS; MLflow model version 1; 10 rows/207 feature; manifest/checksum/readback PASS tại `s3://wildfire-test-gold/test_fixture/run_id=airflow-inference-handler-mlflow-v3/version=v1/manifest.json`.
- Streamlit `AppTest`: 0 exception, 1 title, 10 selectbox; `http://127.0.0.1:8502/_stcore/health` trả 200.
- MLflow XGBoost loader cảnh báo file extension `xgb` và đoán UBJSON; raw legacy artifact vẫn được giữ và hash khớp. Không coi score là xác suất đã calibration.

## Files mới/sửa trong lượt cập nhật

- `compose.yaml`, `.env.example`, `requirements-dashboard.txt`.
- `src/wildfire_lakehouse_v2/dashboard_cache.py`, `src/wildfire_lakehouse_v2/ml/registered_model.py`.
- `src/wildfire_lakehouse_v2/jobs/batch_inference_job.py`, `jobs/gold_quality_job.py`.
- `wildfire_dashboard.py` (V2 copy; file legacy không đổi).
- `scripts/run_real_sample_inference.py`, `scripts/run_mlflow_sample_inference.py`, `scripts/run_airflow_mlflow_inference_test.py`, `scripts/run_airflow_inference_handler.py`.
- `tests/test_dashboard_cache.py`.

## Việc còn thiếu

1. Hoàn thiện raw readers/adapters và production Bronze → Silver → Gold bounded pipeline.
2. Điều tra Airflow metadata/auth-manager thiếu bảng `ab_user`, sau đó chạy lại inference DAG trong DagRun thật; không thay đổi production DAG safety flags.
3. Thực hiện Dashboard parity tests trên các trang, chart, filters, KPI và bản đồ; hiện mới xác minh initial AppTest.
4. Kiểm tra multipart retry/failure recovery với MinIO runtime và bổ sung production inference orchestration khi input contract sẵn sàng.
5. CPU/RAM realtime chưa xác minh (`docker stats --no-stream` không hoàn tất); giới hạn service lấy từ `.env`.

**Kết luận:** bootstrap copy-only, hạ tầng V2, model import và mẫu inference có bằng chứng thực. Transformation, Airflow DagRun end-to-end, Dashboard parity và SYSTEM vẫn **PARTIAL**. Không chạy crawler, full ETL, retraining, full historical inference hoặc Dashboard cutover.

# Báo cáo triển khai và nghiệm thu Wildfire Lakehouse V2

**Ngày kiểm tra:** 2026-11-18  
**Kết luận hiện tại:** Hệ thống **chưa hoàn tất**. Một số bước kiểm thử độc lập trên fixture đạt, nhưng MinIO/Airflow services chưa khởi động được do registry từ chối tải image; vì vậy chưa thể xác minh migration, publication, MLflow, inference, Dashboard hoặc end-to-end.

## Tóm tắt trạng thái

| Thành phần | IMPLEMENTED | TESTED | INTEGRATED | OPERATIONAL | Trạng thái |
|---|---:|---:|---:|---:|---|
| Compose foundation | Có | Config PASS | Chưa | Không | PARTIAL |
| Transformation fixture layer | Có | 78 unit tests PASS | Fixture CLI + Airflow `dag.test()` | Chỉ local fixture | PARTIAL |
| Raw Bronze → Silver production path | Chưa đầy đủ | Chưa | Chưa | Không | BLOCKED/PARTIAL |
| MinIO | Compose định nghĩa | Chưa | Chưa | Không | BLOCKED |
| Historical bootstrap | Copy tool và metadata inventory có | Unit/FakeS3 tests; không MinIO | Chưa | Không | PARTIAL |
| Airflow | 12 DAG definitions | Parse và fixture `dag.test()` PASS | Chỉ fixture DAG local | Service chưa chạy | PARTIAL |
| MLflow/model registry import | Chưa | Chưa | Chưa | Không | BLOCKED |
| Batch inference fixture job | Có | Unit/contract fixture PASS | CLI handler registered | Local dry-run only | PARTIAL |
| Historical/S3 batch inference | Chưa | Chưa | Chưa | Không | BLOCKED |
| Streamlit Dashboard V2 | Chưa | Chưa | Chưa | Không | BLOCKED |
| E2E | Chưa | Chưa | Chưa | Không | BLOCKED |

## Kiểm tra tài nguyên và dữ liệu

- Docker Engine được truy cập ở host context: **29.8.0**, 28 CPUs, khoảng 7.6 GiB RAM Docker.
- Trước khi thao tác có 8 container Olist đang chạy. Không container cũ nào bị dừng hoặc thay đổi.
- Ổ C: có **23,884,980,224 byte** trống tại lần kiểm tra gần nhất.
- Docker storage tại lần kiểm tra: images 35.99 GB, containers 617.3 MB, volumes 3.278 GB, build cache 42.63 GB. Không có lệnh prune/cleanup nào được chạy.
- Kiểm kê filesystem metadata-only: Bronze 1,059 files / 15,389,823,213 B; Silver 45 / 1,813,006,629 B; Gold 30 / 7,046,400,427 B; model artifacts 11 / 3,207,081 B. Tổng **24,252,437,350 B**, cao hơn dung lượng trống hiện có trước khi tính overhead MinIO, image và database.
- Metadata inventory được lưu ở [legacy_inventory_metadata.json](../outputs/legacy_inventory/legacy_inventory_metadata.json). Nó **không đọc nội dung file và không tính checksum**; mọi checksum/migration đều đang pending.
- Không phát hiện đường dẫn dữ liệu MTBS trong lần inventory trước. Không thực hiện xử lý MTBS.

## Những thay đổi trong V2

- Thêm [metadata_inventory.py](../src/wildfire_lakehouse_v2/bootstrap/metadata_inventory.py): inventory file metadata-only, ánh xạ local path sang object URI, loại trừ tên file credentials, không đọc payload và không ghi đè kết quả.
- Thêm [test_metadata_inventory.py](../tests/test_metadata_inventory.py): kiểm tra mapping, byte count và loại trừ secret files.
- Thêm [generate_local_env.py](../scripts/generate_local_env.py): tạo `.env` riêng trong V2 với random credentials không in ra terminal; định dạng Fernet hợp lệ và account name nằm trong giới hạn MinIO. `.env` được `.gitignore` loại trừ. Không đưa giá trị credential vào báo cáo.
- Thêm [requirements-dev.txt](../requirements-dev.txt) để ghi nhận pytest trong môi trường phát triển; cập nhật [README.md](../README.md) theo cách tạo `.env` V2 và startup tuần tự.
- Thêm [legacy_model.py](../src/wildfire_lakehouse_v2/ml/legacy_model.py) để xác minh schema/checksum và chạy inference fixture bounded trên model hiện có; thêm [test_legacy_model_contract.py](../tests/test_legacy_model_contract.py). Pin `xgboost==3.4.1` trong runtime theo phiên bản tương thích với model artifact hiện có.
- Thêm [batch_inference_job.py](../src/wildfire_lakehouse_v2/jobs/batch_inference_job.py): inference job fixture-only, giới hạn mỗi input tối đa 10,000 rows/128 MiB, kiểm soát station-to-GACC cardinality, start-date semantics, ordered feature schema, create-only dry-run publication và lineage model checksum; đăng ký handler `batch_inference` trong CLI. Thêm [test_batch_inference_job.py](../tests/test_batch_inference_job.py).
- Cập nhật Compose trước đó để giới hạn CPU/RAM riêng cho V2 services và cung cấp credentials runtime cho Airflow; không thay đổi container hoặc cấu hình legacy.
- Tạo [airflow_runtime_fixture_v2](../tmp/airflow_runtime_fixture_v2) metadata SQLite cục bộ để chạy fixture DAG; không dùng database/volume của dự án khác.

## Lệnh đã chạy và kết quả

| Lệnh/thao tác | Kết quả |
|---|---|
| `.\.venv\Scripts\python.exe -m pytest -q` lần đầu, chưa đặt `PYTHONPATH` | Collection error: package V2 không được tìm thấy. Không phải test logic failure. |
| `$env:PYTHONPATH='src'; .\.venv\Scripts\python.exe -m pytest -q` | **81 passed, 0 skipped**, 2 dependency/deprecation warnings, exit 0. |
| `python -m compileall -q src dags tests scripts` trong V2 venv | PASS, exit 0. |
| `python -m pip check` trong V2 venv | No broken requirements, exit 0. |
| `python -m pip install --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt xgboost==3.4.1` | PASS; cài dependency chỉ trong V2 virtualenv, không retrain. |
| `docker compose --env-file .env config --quiet` | PASS, exit 0. |
| Airflow `DagBag` parse thư mục `dags` | **12 DAG, 0 import errors**. |
| Airflow `db migrate` với `AIRFLOW_HOME=wildfire_lakehouse_v2/tmp/airflow_runtime_fixture_v2` | PASS; chỉ tạo test SQLite metadata. |
| `dag.test()` cho `wildfire_v2_fixture_smoke` với `synthetic-fixture-v1`, `dry_run=true`, `provenance=test_fixture` | PASS; task SUCCESS; fixture xây 18 relation Gold/serving/ML theo row counts trong log. Không upload dữ liệu. |
| V2 job CLI `fixture_smoke` với namespace `test_fixture` và `--dry-run` | PASS, trả `validated_only`; không tạo object. |
| `python -m wildfire_lakehouse_v2.ml.legacy_model --model-dir ..\models\wildfire_xgboost --feature-contract config\feature_columns.json --fixture-rows 2` | PASS: load model, khớp 207 features, xác minh checksum SHA-256 `41557f90b526a63ab2aa1a88d71a25ea27df74019d14342b3aeaabdcff195684`, 2 synthetic scores hữu hạn; không ghi output và không retrain. |
| `docker compose --env-file .env up -d minio postgres` | FAIL trước khi service được tạo: Docker Engine trả `401 UNAUTHORIZED`/`authentication required` khi lấy MinIO manifest từ `quay.io`. |
| Kiểm tra manifest cùng release trên Docker Hub | FAIL: registry trả denied/unauthorized. |
| `pip install --dry-run ... mlflow==2.22.4 xgboost==2.1.4 streamlit==1.41.1` | Đã hủy khi resolver backtracking kéo dài qua nhiều phiên bản dependency; không cài package nào trong lệnh này. |

> Lưu ý: Máy Windows native phát cảnh báo Airflow chỉ hỗ trợ POSIX. Airflow service mục tiêu phải chạy trong Linux container/WSL2; lần `dag.test()` ở đây chỉ là kiểm thử local Python, không chứng minh runtime service production.

## Ranh giới triển khai còn thiếu

### Transformation

- Unit coverage hiện có kiểm tra DuckDB/pandas, spatial/raster contracts và fixture logic. Chưa chạy raw NetCDF/raster/vector Bronze → Silver từ repository input directories theo job production.
- CLI handler registry triển khai fixture/quality subset và batch inference fixture; ingestion, Silver dashboard extension production, historical/S3 batch inference và storage health chưa có executable handlers. Unsupported jobs fail closed.
- Batch inference hiện có handler fixture-only đã đăng ký và test qua CLI registry, nhưng chưa đọc Gold từ MinIO, chưa dùng model registry và chưa publish từ Airflow runtime.
- Chưa có MinIO reader/publication/readback thực tế. S3 publication chỉ được xác minh bằng FakeS3 trước đó.
- Chưa xác minh parity trên snapshot dữ liệu legacy; không đọc hoặc tái xử lý full historical data.

### Airflow

- DAG definitions manual-only và fixture smoke hoạt động khi dùng local SQLite.
- Production DAG tasks có bước chưa có handler và sẽ fail closed. Không chạy task crawl/ETL/inference.
- PostgreSQL, Airflow webserver, scheduler và triggerer V2 chưa chạy; chưa có runtime validation qua Docker service.

### Model lifecycle, inference và Dashboard

- Model directory có 11 files / 3,207,081 B theo filesystem metadata. Model XGBoost hiện có đã được load read-only và chạy trên synthetic fixture; đây chưa phải import lên MLflow.
- V2 venv có `xgboost==3.4.1`; `mlflow` và `streamlit` chưa được cài. Lần MLflow/XGBoost/Streamlit resolver dry-run bị hủy trong backtracking; sau đó chỉ XGBoost được cài và `pip check` PASS.
- Không tạo MLflow service, không register/promote model. Synthetic inference 2 dòng đã chạy read-only; không chạy inference trên dữ liệu lịch sử.
- Không tạo `wildfire_lakehouse_v2/wildfire_dashboard.py`; prerequisite Gold serving trên MinIO chưa đạt.

### Bootstrap

- Metadata inventory đã tạo; bootstrap copier hiện có streaming hash/copy, manifest/checkpoint và create-only behavior theo tests/FakeS3.
- Chưa chạy checksum toàn bộ assets, vì việc này sẽ đọc khoảng 24.25 GB; chưa upload bất kỳ file lịch sử nào.
- Chưa có source-to-target inventory có checksum/readback hoặc manifest migration COMPLETE.
- Với dung lượng C hiện tại, không an toàn để đặt bản sao đầy đủ lịch sử trong local MinIO. Cần MinIO data volume trên ổ có đủ dung lượng hoặc destination object storage có dung lượng xác minh được.

## Blockers và thứ tự cần xử lý

1. **Registry/image blocker:** Docker Engine không tải được pinned MinIO release do 401/unauthorized. Cần khắc phục registry authentication/policy hoặc chọn image source đã phê duyệt và xác minh digest; không tự đổi image sang image của dự án khác.
2. **Storage blocker:** tổng nguồn dữ liệu lịch sử lớn hơn ổ C còn trống. Cần chỉ định storage location đủ dung lượng cho MinIO data volume trước migration.
3. **Runtime image:** Airflow/PostgreSQL/MinIO images cần được pull/build và kiểm tra dung lượng sau khi blocker registry được xử lý.
4. **Transformation production:** cần hoàn thiện raw source readers + reader→transform→quality→publish executable path, sau đó parity fixtures và MinIO test publication.
5. **ML packages/MLflow:** khóa dependency constraints theo Airflow/Python, cài trong runtime tách biệt phù hợp và kiểm thử model artifact import/load mà không retrain.
6. **Inference/serving:** chỉ triển khai sau khi model/feature schema được xác minh và output contract tương thích.
7. **Dashboard:** chỉ bắt đầu khi Gold serving và prediction contracts đã sẵn sàng; giữ nguyên Dashboard legacy.

## Bảo vệ dữ liệu và legacy

- Không chạy crawler, ETL lịch sử, training, inference lịch sử hoặc bootstrap upload.
- Không sửa code/data/model/dashboard legacy.
- Không dừng/xóa/thay đổi container, image, volume hoặc database thuộc dự án khác.
- Chỉ thay đổi file mới/cấu hình trong `wildfire_lakehouse_v2/`. `.env` là file V2 local bị ignore; credential values không được ghi vào báo cáo.
- Không chạy Docker cleanup.
- Lệnh Docker resource check sau lần pull thất bại không trả output trước khi bị hủy; dung lượng còn lại sau startup attempt chưa xác minh lại. Con số free disk ở trên là lần đọc ngay trước attempt.

## Bằng chứng còn thiếu để nghiệm thu


## Addendum nghiệm thu — 2026-11-19

Addendum này bổ sung bằng chứng runtime mới nhất; các nội dung ngày 2026-11-18 ở trên được giữ nguyên làm lịch sử, không còn mô tả trạng thái mới nhất.

### Trạng thái sau kiểm tra mới

| Thành phần | IMPLEMENTED | TESTED | INTEGRATED | OPERATIONAL | Kết luận |
|---|---|---|---|---|---|
| Hạ tầng V2 | Có | Health check PASS | MinIO/PostgreSQL/Airflow/MLflow đang kết nối | Có tại thời điểm kiểm tra | OPERATIONAL, giới hạn dưới đây |
| Raw Bronze → Silver/Gold | Có bounded job đọc NetCDF, ZIP vector, raster ZIP, HMS ZIP và tạo output | Raw sample + readback PASS | DagRun Airflow thật PASS | Chỉ cho mẫu được giới hạn | PARTIAL, chưa phải runner tổng quát cho mọi snapshot/lịch sử |
| MinIO publication/recovery | Có create-only, versioned publisher | Multipart lỗi giữa chừng/resume, readback SHA-256, retry idempotent, overwrite reject PASS | MinIO thật | Có | TESTED/INTEGRATED |
| Airflow | 13 DAG definitions và handlers hiện có | 13 DAG liệt kê, tất cả paused; hai DagRun thật thành công | Raw Bronze→Gold và inference | Có | PARTIAL; chưa chứng minh mọi production handlers |
| Model/Inference | Model đã import MLflow v1; ordered 207-feature contract | Fixture 10 dòng thành công | Inference DagRun thật thành công | Có cho fixture | PARTIAL; không retrain, không lịch sử |
| Dashboard V2 | Adapter MinIO/cache và các trang hiện có | AppTest 4 trang không exception; business-code parity kiểm tra | Chạy trên cache snapshot đã xác minh | Có cho snapshot đó | PARTIAL; chưa có assertion parity đầy đủ KPI/chart/query values |
| Legacy bootstrap | 1.145 file đã copy-only trước đó | Hash/manifest/readback đã được xác minh trước đó | Không chạy lại bootstrap | Dữ liệu có sẵn trên MinIO | Không chạy lại; không thấy bằng chứng thiếu/hỏng |

### Bằng chứng transformation mẫu mới

- Airflow DagRun `wildfire_v2_raw_bronze_sample_e2e`, run `manual__wildfire_v2_raw_sample_20261119_01`: DagRun và task `raw_bronze_to_gold_sample` đều `success`. DAG được pause lại sau lần chạy.
- Job đọc trực tiếp Bronze raw: GridMET NetCDF, HMS annual ZIP/Shapefile, LANDFIRE raster trong ZIP, USFS ZIP và GACC GeoJSON. Mẫu cố định Tahoe National Forest, 2024-07-01..2024-07-14, tối đa 3 station, tối đa 1.000 HMS point records; không gọi crawler và không ghi vào thư mục legacy.
- MinIO manifest run `airflow-raw-bronze-sample-20261119-01`, provenance `test_fixture`, output version `v1`: Silver 15 artifacts, Gold 16 artifacts; tổng 31 artifact được đọc lại và đối chiếu SHA-256/kích thước.
- PyArrow readback xác nhận Gold ML matrix 3 hàng × 207 cột theo đúng thứ tự `config/feature_columns.json`; label index 3×8; Silver `mart_station_daily` 42×51; bridge Forest–GACC 2×8. Outputs nằm trong bucket `wildfire-test-silver`/`wildfire-test-gold`, prefix theo `test_fixture/run_id=...`; không đụng `legacy_import`.
- Mẫu thời gian/không gian này có 0 raw HMS detections. Vì vậy đây là bằng chứng đọc/chuẩn hóa nguồn HMS và xử lý empty input trong mẫu, không phải bằng chứng thực tế về detection match/unmatched; các quy tắc không gian HMS dựa trên unit/fixture tests.
- Weather quality quarantine được nối vào output của job; `extract_weather(..., include_quarantine=True)` trả thêm bảng quarantine trong khi mặc định giữ nguyên tuple hai phần tử cũ. Test mới xác nhận tương thích và kết quả quarantine rỗng trên fixture hợp lệ.

### Airflow metadata foreign-key diagnosis

- PostgreSQL metadata DB còn nguyên; các bảng vật lý `ab_user`, `alembic_version`, `dag_run_note` tồn tại, Alembic revision `5f2621c13b39`, và `dag_run_note` hiện không có hàng. Không xóa/reset database, không sửa schema trực tiếp, không tạo user giả.
- ORM `DagRunNote.__table__` khai báo FK `ab_user.id`, nhưng SQLAlchemy metadata của model này không chứa table `ab_user`. Đây là nguyên nhân `dag.test()` gặp `NoReferencedTableError` khi dựng metadata trong test context; không phải thiếu migration/table trong PostgreSQL.
- Airflow service runtime tạo DagRun thật cho cả inference và raw sample thành công, do đó lỗi test context không tái hiện trong service runtime. Trước đó scheduler heartbeat cũ không hoạt động; chỉ service scheduler V2 được restart/recreate và heartbeat mới ở trạng thái `running`.
- Airflow runtime kiểm kê 13 DAG; tất cả `is_paused=True`. Không DAG nào có lịch tự động được kích hoạt bởi lần kiểm tra. Hai DagRun kiểm thử là `wildfire_v2_batch_inference/manual__wildfire_v2_inference_fixture_20261118_01` (hai task success, 10 rows) và raw sample DagRun nêu trên.
- Registry `src/wildfire_lakehouse_v2/jobs/cli.py` hiện có handlers cho fixture, Bronze validation fixture, Silver core fixture, Silver/Gold quality fixture, Gold ML/Dashboard fixture, batch inference fixture và raw Bronze sample. Các handler ingestion `ingest_gridmet`, `ingest_noaa_hms`, `ingest_landfire`, `ingest_usfs`, `ingest_gacc`, cùng `silver_dashboard_extension` và `storage_health` chưa có executable registration; khi gọi sẽ fail closed. `silver_core` vẫn nhận canonical fixture extracts, còn raw Bronze path đã xác minh là bounded Tahoe sample job chuyên biệt, chưa phải general-purpose partitioned pipeline. Vì thế không xem toàn bộ 13 DAG hoặc transformation stack là hoàn tất.

### Dashboard parity

- `wildfire_lakehouse_v2/wildfire_dashboard.py` được so sánh với legacy `wildfire_dashboard.py`: khác biệt chỉ ở lớp cache/readback MinIO, coercion tham số DATE cho DuckDB, và import `datetime.date`. Mã từ `page_overview()` đến cuối file giống byte-for-byte với bản legacy.
- Streamlit AppTest chạy đủ 4 trang (`Tổng quan khu vực`, `Bản đồ dự đoán`, `Quản lý trạm`, `Phân tích môi trường`) không exception. Đã kiểm tra sự hiện diện cấu trúc của metrics, chart, dataframe và filter widgets trên cache snapshot.
- Chưa có phép so sánh tự động từng giá trị KPI, dữ liệu chart/map sau mọi tổ hợp filter, hoặc so sánh toàn bộ query outputs legacy–V2. Do đó không tuyên bố 100% Dashboard parity.

### MinIO multipart và recovery

- MinIO thật: upload payload fixture 12.582.912 byte; cố ý làm lỗi kết nối ở multipart part 2; job resume từ checkpoint; readback SHA-256 khớp; retry cùng publication idempotent; publication khác cùng object key bị từ chối. Checksum test payload: `1a45ce340deb7753617c90a1668689f9ab3583c0b65e098d080ed3ff44f2330d`.
- Phép thử chỉ dùng test namespace/bucket. Không đổi object `legacy_import`.

### Hạ tầng và tài nguyên tại thời điểm kiểm tra

| Service V2 | Trạng thái | Bộ nhớ dùng/giới hạn | CPU tức thời |
|---|---|---:|---:|
| MinIO | healthy | 187.2 MiB / 1 GiB | 0.00% |
| PostgreSQL | healthy | 93.36 MiB / 512 MiB | 4.23% |
| Airflow webserver | healthy | 748.8 MiB / 1 GiB | 0.38% |
| Airflow scheduler | running | 464.4 MiB / 1 GiB | 9.62% |
| Airflow triggerer | running | 297.4 MiB / 1 GiB | 1.95% |
| MLflow | healthy | 892.9 MiB / 1 GiB | 0.02% |

CPU là ảnh chụp tức thời của `docker stats --no-stream`, không phải mức trung bình. Dung lượng ổ đĩa không được xác minh lại trong lần addendum này. Image MinIO đang dùng là `soldevelo/minio:2026.7.17` được pin digest; đây là image cộng đồng, không phải upstream MinIO.

### Kiểm thử sau thay đổi

- `PYTHONPATH=src .\\.venv\\Scripts\\python.exe -m pytest -q tests`: **85 passed**, 2 warnings, exit code 0, 141.21 giây. Hai cảnh báo là FutureWarning của pandas concat trong fixture và PendingDeprecationWarning của rasterio helper; không có test skip.
- `.\\.venv\\Scripts\\python.exe -m compileall -q src dags tests scripts`: PASS, exit code 0.
- `.\\.venv\\Scripts\\python.exe -m pip check`: `No broken requirements found`, exit code 0.
- `docker compose ... ps`: MinIO, PostgreSQL, MLflow, Airflow webserver healthy; scheduler và triggerer running. `docker stats --no-stream` hoàn thành.
- Airflow DAG inventory: 13 DAG, toàn bộ paused.
- `scripts/verify_raw_sample_publication.py`: PASS; manifest identity/provenance, 31 artifact checksum/size, Parquet readback và feature ordering đều đạt.

### Thay đổi trong addendum

- Cập nhật `src/wildfire_lakehouse_v2/transformations/gridmet.py` để quarantine có thể được trả về tùy chọn mà không phá vỡ API trả về cũ.
- Cập nhật `scripts/run_raw_bronze_sample_e2e.py` để lấy cấu hình bounds/station prefix từ environment, đưa weather quarantine thực tế vào Silver output và ghi row count.
- Thêm kiểm thử tương thích opt-in quarantine tại `tests/test_transformations.py`.
- Cập nhật `scripts/run_runtime_raw_sample_dag.py` và `scripts/verify_raw_sample_publication.py` cho run ID mới, không ghi đè version/run trước.
- Cập nhật `scripts/test_dashboard_parity.py` để JSON escape Unicode, tránh lỗi Windows console khi in nhãn tiếng Việt; lần chạy lại AppTest đạt PASS cho cả bốn trang.
- Chỉ các file trong `wildfire_lakehouse_v2/` thay đổi; không chỉnh sửa code/data/model/dashboard legacy, không chạy crawler, lịch sử ETL, retraining, historical inference hoặc bootstrap lịch sử.

### Kết luận cập nhật

Đã xác minh runtime thực tế cho các service V2, MinIO multipart/recovery, raw Bronze bounded sample → Silver/Gold → MinIO readback, Airflow raw-sample DagRun và Airflow inference DagRun. Đây là bằng chứng vận hành hữu hạn theo fixture/mẫu nhỏ, không phải nghiệm thu toàn bộ pipeline lịch sử.

| Hạng mục | Kết luận |
|---|---|
| Infrastructure | OPERATIONAL |
| Transformation | PARTIAL — bounded raw sample E2E PASS; generalized production processing and real HMS match coverage remain unverified |
| Airflow | PARTIAL — 13 DAGs parse/list and fixture/inference DagRuns PASS; remaining handlers are not all end-to-end verified |
| MinIO test publication | TESTED / INTEGRATED |
| Historical bootstrap | Existing 1,145-file copy-only migration retained; not rerun |
| MLflow/model | OPERATIONAL for already imported model v1 and bounded inference fixture |
| Dashboard | PARTIAL — four-page smoke and code parity checked; KPI/query/chart value parity incomplete |
| SYSTEM | PARTIAL |
