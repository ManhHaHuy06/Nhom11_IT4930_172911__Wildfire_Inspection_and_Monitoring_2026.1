# Migration và compatibility plan

**Trạng thái: PROPOSAL.** Kế hoạch chuyển công nghệ/cách tổ chức; không tự thay đổi nghiệp vụ, bảng hay UI. Không triển khai trong nhiệm vụ hiện tại.

- **FACT:** Current data/code consumers use local paths, Parquet/GeoJSON and DuckDB; ML scripts load a local XGBoost JSON model; no FastAPI/MLflow implementation was found.
- **GAP:** No isolated versioned storage, migration copy/verification protocol, model registry or API compatibility boundary.
- **PROPOSAL:** Copy-only migration, new run/version prefixes, dual-read/dual-run parity and reversible consumer cutover.
- **RISK:** Silent record loss/fan-out, dtype/numeric differences, spatial matching drift, overwrite and dashboard contract changes.
- **DECISION REQUIRED:** Parity tolerances, serving authority, API security, retention, training cadence and retired-code cleanup scope.

## 1. Reuse, refactor, build mới

| Xử lý | Thành phần | Điều kiện |
|---|---|---|
| Reuse logic | source parsers (`src/crawl_*.py`); `src/build_silver.py` domain/spatial/weather/HMS rules; `gold_pipeline.py` features/labels; Gold SQL/aggregations; trainer/evaluator/inference formulas; Dashboard query semantics | golden tests/parity; không chạy stale path; dependency versions pinned |
| Adapter/wrapper | source-specific entry points → common job interface; local Path IO → URI/storage adapter; current DuckDB SQL → explicit input/output URI; model load/save → versioned artifact locator; dashboard data access → optional serving client | maintain existing column names/types/grain; no silent defaults or schema changes |
| Refactor under separate approval | remove retired-source calls/config/helpers, runner sequencing, write/publish behavior, cache fingerprint, structured logs/config, validation contracts | change request; only touches new/approved code files; no restored data |
| Build new | MinIO storage, Docker Compose, Airflow DAGs, run/task metadata, object manifests/contracts, lineage, data-quality gates, MLflow tracking, FastAPI, deployment/backup/monitoring | phase gate and explicit user approval |
| Defer until evidence | Spark transformation port, Iceberg/catalog, distributed MinIO/Airflow, advanced monitoring | workload/capacity/concurrency requirement and benchmark |

## 2. Data protection and dual-run strategy

1. Record a read-only baseline: file inventory, SHA-256 (where computationally acceptable), Parquet schema/footer, row counts, candidate key/null profiles, quarantine counts, date coverage, aggregate metrics and ML feature/label contracts. Use existing EDA where reliable; re-check current snapshot before migration. Do not rerun old pipeline to produce baseline.
2. Define a completely new MinIO prefix and run ID namespace; never point writers at current local `data/` or existing Gold outputs. Preserve source snapshot and no-delete rule.
3. Copy, do not move, existing assets. Verify source/destination bytes and SHA-256, metadata/object version; record exceptions. Do not publish incomplete copies.
4. Run new jobs only into isolated staging/version prefixes after separate approval. Keep old local pipeline and current data read-only during parity phase.
5. Compare per-table schema/types/nullability, row count, grain/key duplicates, exact keys, join match rates/fanout, quarantine and null reasons, value metrics/aggregates, ML feature name/order/value tolerances, label distributions, model scores/threshold flags and Dashboard KPIs.
6. Document every discrepancy, categorize expected floating/ordering difference vs semantic drift, get review before promoting a current pointer or redirecting a consumer.

Parity rules should be table-specific. Keys/labels/counts should match exactly where same source snapshot and deterministic logic imply exact equality. Floating values need preapproved numeric tolerances. Do not accept overall row-count equality as proof of record identity.

## 3. Compatibility by consumer

### Data formats and readers

Keep Bronze native file types and current Silver/Gold Parquet/GeoJSON contracts in initial migration. Current Streamlit points to local serving-v2 Parquet and Silver region/forest GeoJSON (`wildfire_dashboard.py:68-86`) and queries with DuckDB. New API is not a current contract. Keep a read-only compatibility path to same schema and filters; introduce object URI access only after DuckDB/S3 reader benchmark and identity comparison.

### Gold outputs

Maintain legacy dashboard and serving-v2 datasets side by side. `build_gold_serving.py` requires mapping/geography inputs, and outputs nine serving tables plus optional prediction rollups; current app uses specific paths. Do not remove legacy output or rename serving files until consumer inventory verifies each page and endpoint. The current “station latest” snapshot is latest across available mart dates (audit code comments note snapshot period); preserve that behavior until business owner defines real-time semantics.

### ML

Retain the exact current 207-column feature allowlist and order, float casts, target `y_fire_next_7d`, train sample rule, temporal windows and evaluation threshold procedure. Track them in MLflow without changing them. Existing `models/wildfire_xgboost/` artifacts remain in place; import/copy to artifact storage only after checksum and manifest. Training path creates outputs under model directory, so do not run in parity planning. New inference output must add run/model identity without mutating historical file.

### API/Dashboard

No FastAPI code or FastAPI dependency exists in current source search. Build it as a parallel, new read-only service; implement contracts using pages/queries actually present in `wildfire_dashboard.py`, not Blueprint endpoint names alone. Introduce API-backed Streamlit only as a selectable path with exact visual/metric parity and rollback to current local DuckDB reader. Preserve all page filters, threshold/risk labels, null/no-data treatment and data freshness indicators.

## 4. Rollback

- Before cutover, keep current local tree and Gold/model outputs untouched and backed up independently.
- Publish new outputs in unique versioned locations; rollback by switching consumer config/pointer to last accepted dataset/model version, not rewriting files.
- Keep migration copy logs and manifests; failed copy/transform never removes source.
- Keep current dashboard access path while API validation runs. API failure must not affect old app startup.
- Model promotion rollback chooses prior approved artifact version; keep threshold and feature schema coupled to it.
- Define restore procedure and rehearse backup before production cutover.

Rollback configuration keys/path contracts are implementation decisions, not introduced here. Do not create them in current configuration.

## 5. Compatibility risks and decision gates

- Spatial predicates, CRS transforms, raster sampling and nearest-neighbor tie behavior can differ by package/engine; compare exact station/event assignments.
- SQL `ROWS` windows are row-based; calendar gaps must be reported, not silently filled or changed to date-range windows.
- `bridge_forest_gacc` is many-to-many; cardinality/fan-out must be checked in every materialization.
- Missing fire join vs zero, missing weather vs QC-null, and null attribution must remain distinct.
- Inference threshold and displayed risk band may be different concepts; preserve exact stored semantics and model/run provenance.
- Object migration adds S3 path and IAM failure modes; isolation and rollback need be proved first.

**DECISION REQUIRED before cutover:** approve parity tolerances; choose authoritative serving tables; decide FastAPI ownership/authentication; define data and model retention; define whether training is scheduled/manual; approve current-code cleanup for stale retired references.
