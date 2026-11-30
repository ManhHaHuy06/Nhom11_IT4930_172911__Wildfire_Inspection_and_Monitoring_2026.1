# Đối chiếu Blueprint Lakehouse và hệ thống hiện tại

**Phạm vi:** chỉ nghiên cứu/đặc tả, 2026-11-18. So sánh với [Blueprint v1.0](18_WILDFIRE_LAKEHOUSE_TARGET_BLUEPRINT.md), các tài liệu system audit, README, config, code hiện hành và Parquet footer metadata. Không chạy pipeline; không thay đổi gì ngoài tài liệu này.

## Tóm tắt hiện trạng

`FACT` — Repository hiện là pipeline local Python và filesystem. `run_pipeline.py` gọi các crawler theo thứ tự, preflight rồi Silver; Gold builders, Silver dashboard extension, ML scripts và Streamlit app là entrypoints tách biệt. Trong repository không thấy Docker Compose, Airflow DAG, Spark job, MinIO configuration hay FastAPI implementation. `FACT` — `wildfire_dashboard.py` truy vấn Parquet local bằng DuckDB. Dữ liệu hiện có 5 nguồn hiện hành theo `AGENTS.md`; MTBS bị loại khỏi kiến trúc. Các stale code references tiếp tục là blocker vận hành, không phải lineage được chấp nhận.

**Đối chiếu trực tiếp dữ liệu:** PyArrow Parquet-footer metadata scan hiện tại xác nhận 18 Gold Parquets và physical Silver outputs; số row/column hiện trùng với [Gold inventory EDA](../../reports/eda/gold/01_GOLD_ARCHITECTURE_AND_INVENTORY.md). Đây là footer metadata, không phải full content scan mới. Per-column schema/type được tham chiếu từ schema/dictionary outputs đã tạo bằng PyArrow trong EDA; GridMET NetCDF/Raster pixel content không được đọc lại trong nhiệm vụ blueprint.

**Mâu thuẫn tài liệu/code với filesystem:** README phần mở đầu mô tả gói source rebuild được cung cấp không chứa `data/` hay `.env`; repository hiện tại có cả `data/` và file `.env` (chỉ xác nhận sự hiện diện, không đọc nội dung). Vì vậy inventory hiện trạng phải theo filesystem hiện tại, còn câu đó mô tả gói nguồn ban đầu. README cũng nói hệ thống chưa có FastAPI; điều này phù hợp với tìm kiếm module/route/dependency trong code hiện tại.

## Ma trận đối chiếu

| Lĩnh vực | FACT — hiện tại | GAP so Blueprint | PROPOSAL / RISK |
|---|---|---|---|
| Crawling/orchestration | Bốn crawler modules (`src/crawl_*.py`) và runner Python; common HTTP/download helpers; manifest local | Không có scheduler, task state, backfill interface thống nhất; runner còn call retired-source | Tách task orchestration và adapters; trước khi có change request dọn stale call, không chạy runner. Risk tải/ghi lại file ngoài dự kiến. |
| Ingestion/incremental | GridMET theo variable/year; HMS annual archive + normalized parquet; LANDFIRE per-forest jobs; geography source. Existing file checks/skip và manifest tùy crawler | Không có snapshot registry thống nhất; source correction/version conflict không có immutable publish protocol xuyên tầng | Xây source registry + run contracts và immutable input snapshots. Không giả định mọi source có cùng incremental semantics. |
| Storage | `data/bronze`, `data/silver`, `data/gold` trên local filesystem; Parquet/GeoJSON/NetCDF/TIFF/ZIP | Không MinIO/object URI; không immutable versioning/commit pointer chung; outputs có thể được ghi/replace | MinIO buckets Bronze/Silver/Gold/metadata/artifacts theo Blueprint. Versioned prefix + validated publish pointer. |
| Bronze | 1,059 files / 15,389,823,213 bytes theo EDA snapshot; raw + normalized + staged data | Không có unified schema/data catalog và run-wide checksum semantics; source inventory cũ có thể stale | Giữ nguyên source payload và metadata; migrate bằng copy/verify, local files không bị xóa. |
| Bronze→Silver | `src/build_silver.py` dùng pandas/GeoPandas/xarray/rasterio/Parquet; station, weather, HMS, geography, quarantine, mart | Không Spark/Airflow. Resume/cache/file-write behavior và multi-input consistency phải được làm rõ trước khi phân tách task | Tách jobs theo output/table, giữ nguyên code semantics trước; chọn Spark chỉ sau benchmark & parity. |
| Spatial join | `within` forest, raster sample, HMS LEFT spatial joins, nearest station ≤2 km EPSG:5070; dashboard map separate | Spatial libraries/CRS/predicate behavior cần reproducible runtime; extension có deterministic first-match cho multi-GACC | Lock CRS, predicate, boundary/multi-match policy và geometry versions thành contract. Risk đổi cardinality khi engine migration. |
| Silver→Gold | `gold_pipeline.py` tạo legacy dashboard + ML; `build_gold_serving.py` tạo serving-v2; extension independent | Hai dashboard product generations; transforms có local output paths/resume; no catalog/contract central | Giữ outputs cũ song song, chuẩn hóa output contracts rồi mới deprecate consumer. |
| ML data | Features 26,046,168 × 221; label index 26,046,168 × 8; model scripts set 207 features | Không MLflow; model/config/metrics local artifacts; model/data/code lineage chưa registry-backed | MLflow tracking/registry là lớp metadata đề xuất; model object vẫn versioned object storage. Không thay feature/label/sampling/split. |
| Training/evaluation | XGBClassifier local; 2023 train, deterministic negatives; validation F2 threshold selection, test once | Reproducibility depends on requirements, artifact versions and runtime; root requirements không pin and no explicit XGBoost/scikit-learn lines | Snapshot feature data + feature list + exact config/library versions. Use existing metrics criteria for parity. |
| Inference | `run_historical_inference.py`, chunked default 10k, local model & Parquet outputs; default threshold `0.8360062893081761` | No model registry/approval gate; default threshold tied to code, historical output location | Bind model version + feature snapshot + threshold + run ID; immutable inference output. Do not reinterpret score as calibrated probability. |
| Dashboard/serving | Streamlit directly queries local Gold/Silver Parquet through DuckDB; 18 Gold Parquet artifacts | No FastAPI endpoints in code or dependencies found; Blueprint endpoint definitions are proposals | Add API only after contract design and compatibility tests; initially preserve Streamlit file-query path or provide a read-only adapter. |
| Data quality/lineage | Bronze preflight; Silver QC/quarantine/manifests/checkpoints; Gold audit/validation artifacts | No single run registry/lineage catalog; exception stats not uniformly structured | Common run manifest, schema/grain contracts, quality gates and lineage references. |
| Runtime/deployment | Python and local files; requirements use lower bounds | No Docker/Compose services or FastAPI implementation; hardware and concurrent users unknown. Root requirements also omit explicit XGBoost/scikit-learn declarations although model scripts import XGBoost and evaluation imports sklearn. | Compose services staged. Do not select Spark deploy mode, Airflow executor or MinIO topology until capacity inputs exist; resolve reproducible model environment. |

## Current Silver/Gold data contracts to preserve

**FACT:** footer metadata confirms current core examples: `dim_station` 36,276×8; `dim_date` 731×9; `fact_weather_daily` 26,517,756×40; `fact_fire_detection` 4,265,435×17; `fact_landcover_station` 36,276×6; `fact_fire_station_daily` 30,536×8; `mart_station_daily` 26,517,756×51. Extension: region 9×2, forest 109×2, station-region map 36,276×9, forest-GACC bridge 159×8. Gold artifacts and detailed schema are in the EDA catalogs. These dimensions are scan-time values, not hard-coded migration assertions.

**FACT:** weather/mart grain is station/date; fire detection is event; bridge forest-GACC is many-to-many. Serving region weather SQL INNER JOINs station map by station ID, filters missing GACC; station latest uses LEFT map. HMS event matching has null/unmatched behavior. Changing join type, predicate, selected first mapping, key generation or `COALESCE` changes business semantics.

**FACT:** ML builder uses `ROWS BETWEEN 6 PRECEDING AND CURRENT ROW` and future rows 1..7 ordered by station/date, filtering `_history_n=7 AND _future_n=7`; no explicit date-difference continuity condition in this query. Label is any matched HMS count >0 in that future row window. Keep that behavior in baseline; separately measure calendar continuity. Do not silently revise target.

## ML, serving and model management comparison

- Training predictor allowlist is code-defined and asserted to have 207 columns (`train_wildfire_xgboost.py`, `evaluate_wildfire_xgboost_after_training.py`); target/support fields are outside it. **Preserve exact names/order/casts.**
- Train interval: 2023-01-07..2023-12-24, all positives plus deterministic ~1/24 negatives using hash(station_id,date)%24=0. XGBoost config is in training code; it must be recorded before environment refactor.
- Current estimator configuration in `train_wildfire_xgboost.py`: `n_estimators=500`, `learning_rate=0.05`, `max_depth=6`, `min_child_weight=10`, `subsample=0.8`, `colsample_bytree=0.8`, `reg_alpha=0.1`, `reg_lambda=5.0`, `max_bin=128`, `objective=binary:logistic`, `eval_metric=aucpr`, `tree_method=hist`, `random_state=42`, `scale_pos_weight=negatives/positives`, missing=`NaN`; training uses CPU, XGBoost `n_jobs=4`. Preserve parameters/runtime version for baseline reproduction.
- Validation 2024-01-07..2024-06-23 selects maximum F2 threshold on unresampled validation. Test 2024-07-01..2024-12-24 evaluated once with selected threshold; metrics include average precision, ROC-AUC, Brier and confusion matrix (evaluation script). Do not substitute default inference threshold for a new evaluated threshold without approval.
- Inference default threshold is `0.8360062893081761`; mapping join validates `many_to_one`. Model version string and labels/risk fields are stored by inference script. Existing saved model files are local; MLflow is absent from code.
- Dashboard uses ten serving-v2 file paths plus legacy hotspot file and Silver GeoJSON layers; no API layer exists in repo. Blueprint FastAPI endpoints are proposed, not deployed contracts.

## Decisions required before implementation

1. Confirm single-host/local development vs production deployment and CPU/RAM/disk/network constraints.
2. Select Airflow executor/worker model and Spark inclusion based on benchmark (initial Python/DuckDB parity path is lower migration risk).
3. Approve MinIO bucket/prefix, access roles, backup/retention, object version and immutable publish policy.
4. Decide table format/catalog (Blueprint recommends Parquet first; Iceberg deferred pending transaction/evolution needs).
5. Define source update/correction and incremental semantics per source; particularly annual GridMET/HMS and versioned LANDFIRE/geography.
6. Decide whether/when FastAPI becomes canonical serving boundary, its authentication, response contracts, pagination/cache and availability requirements.
7. Choose MLflow scope/tracking backend and model promotion approval process.
8. Approve parity tolerances and acceptable float/ordering variation between engines.
9. Approve separate cleanup request for current retired-source code residue before any live builder run.
10. Confirm whether historical/legacy Dashboard Gold outputs must remain supported and for how long.

## Evidence references

`AGENTS.md`; `README.md` (especially pipeline execution warnings); `src/config.py:1-75`; `src/common.py:24-104`; `run_pipeline.py:18-63`; `src/build_silver.py:314-1646,1741-2085`; `gold_pipeline.py:238-385`; `build_gold_serving.py:39-321`; `train_wildfire_xgboost.py:17-150`; `evaluate_wildfire_xgboost_after_training.py:23-299`; `run_historical_inference.py:300-658`; `wildfire_dashboard.py:68-173`; current Parquet footers; prior EDA schema catalogs. No `.env` value was read.
