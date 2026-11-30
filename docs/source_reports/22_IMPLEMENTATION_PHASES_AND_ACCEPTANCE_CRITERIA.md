# Implementation phases và acceptance criteria

Tất cả phases dưới đây là **kế hoạch**, không phải quyền tự động triển khai. Mỗi phase chỉ bắt đầu sau phê duyệt riêng của người dùng và thỏa điều kiện đầu vào. Tên file là các path candidate mới; trước khi tạo phải kiểm tra chúng chưa tồn tại. Không ghi đè code/config/data hiện hành.

- **FACT:** Repo hiện chạy local; không có orchestration/storage/API services trong codebase. Hiện đang có Parquet outputs, model files và UI local.
- **GAP:** Chưa có baseline parity có thể tái lập theo source snapshot/run, deployment contract hoặc serving API contract.
- **PROPOSAL:** Phases tuần tự từ baseline → MinIO → adapters/copy → Airflow → Silver/Gold → model/API → operations.
- **RISK:** Tiếp tục khi acceptance chưa đạt có thể làm đổi nghiệp vụ, mất lineage, overwrite data, hoặc gây khác biệt Dashboard/ML.
- **DECISION REQUIRED:** Phê duyệt phase riêng, tài nguyên, bucket/policy, parity tolerance, model promotion và UI cutover.

| Phase | Phạm vi / candidate outputs mới | Dependency | Acceptance criteria / tests | Gate |
|---|---|---|---|---|
| 0. Baseline & decisions | `docs/system_audit/` existing evidence (không tạo lại); đề xuất `lakehouse/contracts/`, `tests/parity/` | Chấp thuận audit; current files read-only | Current inventory/schema/hash manifest; code/data snapshot ID; table grain/key; DQ/quarantine counts; ML 207-feature order, target/split/config, threshold/eval metrics; Dashboard KPI baseline; list unknowns/decisions | Không tiếp nếu stale retired-source call chưa được xử lý hoặc baseline không traceable |
| 1. Local platform foundation | New `infra/compose/compose.yaml`, `infra/compose/.env.example`, `docs/runbooks/storage.md` (tên candidate) | Hardware, ports, storage, secrets/backup decisions | Compose config validation; MinIO health/persistence; private bucket/IAM; backup and restore drill; credentials excluded from Git/logs | Persistent data survives container recreation; restore demonstrated |
| 2. Object migration copy | New `lakehouse/storage/` adapter and migration utility, new MinIO prefixes only | Phase 1; inventory/checksum baseline | Dry-run listing; copy-only; file counts/bytes/SHA-256 match; source unchanged; retry/resume does not overwrite published objects; manifest completeness | No source deletion; all exceptions resolved or explicitly accepted |
| 3. Contracts & Python job adapters | New `lakehouse/contracts/`, `lakehouse/adapters/`, `lakehouse/jobs/` | Approved schema/quality contracts; Phase 0–2 | Unit tests for parsing/casting, paths, manifest, idempotency; source adapter tests with fixtures; Silver transformations produce same keys/counts/quality; static checks ensure retired source omitted | Exact business behavior parity; no writes to old path |
| 4. Airflow orchestration | New `dags/wildfire_ingestion.py`, `dags/wildfire_lakehouse_batch.py`; task packages | Phase 1 and 3; executor/resources chosen | DAG import/parse; dependency graph; retry behavior; fail-fast contract; manual date/source params; backfill isolation; task idempotency; failure leaves last pointer unchanged; sanitized logs | Run controlled synthetic/small fixture DAG before real-data authorization |
| 5. Bronze→Silver production | New job adapters; optional `lakehouse/jobs/silver_spark.py` only if justified | Phase 3–4; exact contracts; benchmark | Source-by-source parity for schema, key sets, spatial assignment, weather values, event null matching, quarantine reasons/counts, grain, fanout; calendar continuity diagnostic reported; no silent null/zero changes | User accepts parity report; no unapproved semantic drift |
| 6. Gold ML + serving migration | New Gold job entrypoints and output version prefixes | Phase 5; consumer contracts | Gold table schema/key/metric parity; 207 feature names/order/types; label exact match; same 2023 sample and 2024 date splits; existing F2 threshold selection workflow and test-once rule; Dashboard aggregates/cardinality parity | Do not retire legacy products until all readers tested and approved |
| 7. Model lifecycle/inference | New `lakehouse/ml/` tracking adapter and inference job; MLflow config only after approval | Phase 6; chosen artifact/registry policy | Reproduce run metadata; model checksum; feature schema; approval gate; deterministic inference from pinned model+snapshot; output uniqueness and model/run lineage; no calibration claim unless measured | Model promotion by explicit approval |
| 8. API + Dashboard compatibility | New `api/` service, optional new `wildfire_dashboard_api_client.py` adapter | Phase 6–7; endpoint/auth contracts; concurrency benchmark | Contract tests; response schema/pagination/filter tests; every page comparison; visual/KPI/threshold/null/no-data parity; load/latency/security tests; rollback to existing DuckDB path | Explicit cutover approval; existing Dashboard remains fallback |
| 9. Operations/release | New runbooks/monitoring/backup config | prior phases; deployment target and SLA | End-to-end run trace, alerts, failed-run recovery, backfill rehearsal, backup restore, access review, freshness display, disaster rollback | Production readiness review; no unapproved deletion or migration |

## Cross-phase invariant tests

1. **Data contracts:** source and output schema/types/nullability, grain and keys.
2. **Record identity:** exact keys/anti-joins, no relying solely on total count.
3. **Join behavior:** matched/unmatched rates, expected cardinality, fan-out and null semantics.
4. **Spatial:** CRS, `within` boundary semantics, raster cell selection, nearest station radius/ties, bridge many-to-many.
5. **Temporal:** row-window values, future target and actual date gaps measured separately.
6. **ML:** exact allowlist/order/casts, deterministic negative sampling, train/validation/test boundaries, threshold selection and metric outputs.
7. **Dashboard:** output keys/metrics, current risk labels, filters, missing vs zero and latest-data semantics.
8. **Storage:** checksum, immutability, publish pointer, backup/restore, source data untouched.
9. **Security/operations:** no secret in image/log/manifest; restricted buckets; retries bounded and useful errors surfaced.

## Approval checkpoints

- **P0 decisions:** retired-code cleanup request, deployment hardware, storage/backup policy, source incremental semantics, parity tolerances.
- **Before real data writes:** approve MinIO copy target and isolated prefixes; validate dry-run inventory and IAM.
- **Before full backfill:** approve resource estimate and recovery plan.
- **Before model promotion:** approve model/version, data snapshot, metric threshold and operational monitoring.
- **Before user-facing cutover:** approve API contract, auth, UI parity report and rollback procedure.

No test, job, container, migration or source file is created or executed by this planning document.
