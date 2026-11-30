# Kế hoạch triển khai kiến trúc mục tiêu

**Trạng thái: PROPOSAL — chưa triển khai và cần quyết định/approval riêng cho từng phase.** Thiết kế bám `18_WILDFIRE_LAKEHOUSE_TARGET_BLUEPRINT.md`; không thay đổi nghiệp vụ hay ghi vào layer hiện hữu.

- **FACT:** Hiện tại là local Python/filesystem; không thấy service MinIO/Airflow/Spark/FastAPI trong repository. Streamlit đọc Parquet bằng DuckDB.
- **GAP:** Chưa có object storage, orchestration, API serving, model registry, deploy manifests hoặc unified run contracts.
- **PROPOSAL:** Bổ sung service theo từng phase, publish theo version, và tách orchestration khỏi business transforms.
- **RISK:** Storage concurrency/consistency, runtime capacity, spatial/join drift, secrets exposure, API/dashboard metric drift.
- **DECISION REQUIRED:** Deployment hardware, executor, Spark need/mode, access/retention/backup, serving API contract, MLflow scope.

## 1. Phân lớp service đề xuất

| Service | Trách nhiệm | Contract / lưu ý |
|---|---|---|
| MinIO | object storage private, persistent volume, buckets/prefix cho Bronze, Silver, Gold, metadata, artifacts | không phải database hoặc compute; dùng versioned immutable prefixes; backup/restore kiểm chứng |
| Airflow metadata DB | lưu trạng thái orchestration | metadata-only, không lưu Bronze/Silver/Gold |
| Airflow scheduler + UI/API + executor/worker | schedule/manual trigger, DAG dependencies, retries/backfills/status | chọn executor sau khi biết tài nguyên; DAG chỉ điều phối và truyền config |
| Python source adapter image | gọi current source-specific crawler/parser | reuse parser, ghi staging object, checksum/manifest; giữ endpoint-specific logic |
| Validation/transform job image | Bronze preflight, Silver/Gold jobs, quality checks | ban đầu chạy current Python/DuckDB compatible jobs; Spark adapter chỉ khi benchmark/parity cho thấy cần |
| MLflow tracking (optional staged service) | record experiment/model metadata, registry stages | model binaries/artifacts trên MinIO; không auto-promote sau training |
| Batch inference job | đọc pinned model + feature snapshot, output predictions per run | chunked inference; immutable outputs/model identity |
| FastAPI (new) | read-only serving contract cho overview, region/forest/station/fire/prediction/status | chưa tồn tại trong code; không thay đổi endpoint vì chưa có endpoint cũ. Thiết kế API contract phải chốt trước |
| Streamlit (existing app container) | UI; giai đoạn đầu compatibility, sau đó optional API client | giữ nguyên screen/business behavior; test page queries before cutover |
| Observability/backup | structured logs, metrics, health, backup job/runbooks | Prometheus/Grafana là later optional per Blueprint, not initial hard dependency |

### Compose deployment groups

`docker compose` development profile (PROPOSAL): `minio`, `airflow-db`, `airflow-scheduler`, `airflow-ui` and one chosen worker/executor, `pipeline-worker`, optional `mlflow`, optional `api`, `streamlit`. Shared internal network; only explicitly required UI ports exposed. Persistent volumes for MinIO and Airflow DB; separate credentials, no source secrets in image/compose file. Pipeline jobs use a common pinned Python image. Spark service is an optional profile after measured need, not a required initial service.

Resource sizing, healthchecks, image tags, Airflow version-specific service names and executor are **DECISION REQUIRED**; no hardware profile in current repo. Blueprint explicitly says no executor/Spark mode sizing before hardware/SLA assessment.

## 2. MinIO layout and publish protocol

Start with Blueprint buckets:

```text
wildfire-bronze/{source}/{raw|normalized|source_snapshot}/... + manifests
wildfire-silver/{dimensions|facts|integrated|quarantine|quality}/{table}/snapshot={id}/...
wildfire-gold/{ml|dashboard/legacy|dashboard/serving_v2|predictions}/.../version={id}/...
wildfire-metadata/{schemas|manifests|lineage|runs}/...
wildfire-artifacts/{models|mlflow}/...
```

Names and partition columns above are proposals, not final schema contracts. Preserve NetCDF/TIFF/ZIP native assets in Bronze; normalized HMS is a distinct captured product. Select partitions from access patterns/file-size benchmark, avoid tiny files. A writer publishes to a unique staging/run prefix, validates checksums/schema/counts, then records a success manifest and switches a small current-version pointer; never overwrite a published snapshot. ETag is not assumed to be SHA-256. Do not delete local files during migration.

## 3. Airflow task graph and contracts

```mermaid
flowchart TD
  C[Resolve run config/source snapshots] --> I1[Ingest GridMET]
  C --> I2[Ingest HMS]
  C --> I3[Ingest USFS/GACC]
  C --> I4[Ingest LANDFIRE]
  I1 --> B[Bronze validation + immutable manifest]
  I2 --> B
  I3 --> B
  I4 --> B
  B --> S[Silver transforms + DQ/quarantine]
  S --> E[Silver dashboard extension]
  S --> GM[Gold ML features/labels]
  S --> GD[Gold dashboard fire/weather]
  E --> SV[Gold serving build]
  GD --> SV
  GM --> TR[Optional train/evaluate]
  TR --> AP[Approval gate]
  AP --> INF[Batch inference pinned model]
  INF --> PA[Prediction aggregates]
  SV --> PUB[Gold publication + contract checks]
  PA --> PUB
```

Source ingestion tasks can run independently only after config/source contracts allow; dependencies then converge at Bronze quality gate. Training is optional and on its own trigger, not on every ingestion by default. Inference uses approved model and fixed feature snapshot. A failed task must leave last published version unchanged.

Every task contract should include `run_id`, stage/source, date range or source version, input/output URIs, config/code/schema versions, attempt, status/timestamps, row counts, checksums/snapshot IDs, quality results and sanitized error classification. Secrets/signed credentials must never enter XCom, manifest or logs.

## 4. Compatibility and serving architecture

Current Streamlit directly queries local Parquet via DuckDB (`wildfire_dashboard.py:68-173`). No FastAPI service/endpoint is present in repository or dependency list; Blueprint endpoint table is new design. Recommended migration path:

1. Keep Streamlit's current file contracts and query semantics against a read-only local mirror or DuckDB S3 read after driver/performance verification.
2. Add FastAPI as a separate read-only service over Gold-serving read contract, with exact schema and pagination; do not point Dashboard to it yet.
3. Implement optional Streamlit API adapter behind an explicit setting only after page-by-page response parity tests. Keep a rollback setting to existing local queries.
4. Use cache keys that include dataset version, time/filter parameters and inference/model run IDs.

Do not assume DuckDB is a concurrent multi-worker database server. Benchmark object-store access, memory/spill, concurrency and latency. Do not mutate user-facing Dashboard functionality as part of storage migration.

## 5. Model/inference management

Keep current XGBoost estimator and exact 207-column allowlist, input cast/order, deterministic negative sample, temporal train/validation/test windows, F2 threshold selection and evaluation metrics as pinned contract. MLflow can log existing and future runs; it does not change feature computation or model semantics. Store model JSON, feature list/order, training config, data snapshot IDs, code commit, XGBoost/runtime version, selected threshold, metrics and evaluation report under immutable artifact/version prefix. Promotion requires review. Inference outputs identify model version, threshold, input feature snapshot, inference run/time; do not overwrite prior output.

`ROWS` windows currently do not prove seven consecutive calendar dates; first stage should record continuity diagnostics and preserve current row semantics until decision. Do not relabel score as calibrated risk probability.

## 6. Proposed new path candidates

No paths below are created by this task. Before a future implementation, check each exact candidate path and stop if it already exists (per user instruction). Illustrative new project areas: `infra/compose/`, `dags/`, `lakehouse/adapters/`, `lakehouse/jobs/`, `lakehouse/storage/`, `lakehouse/contracts/`, `api/`, and `tests/parity/`. Existing source modules remain untouched until an authorized implementation plan identifies adapter boundaries. Avoid overwriting current root scripts, config, data, or database files.
