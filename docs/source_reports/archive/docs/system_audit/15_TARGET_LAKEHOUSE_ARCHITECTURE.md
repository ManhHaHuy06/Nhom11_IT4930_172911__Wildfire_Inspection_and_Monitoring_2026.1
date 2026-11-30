# Định hướng Lakehouse mục tiêu (đề xuất, chưa triển khai)

Mục này là **INFERRED / PROPOSED**, không mô tả hệ thống đang chạy. Giữ nguyên business logic và semantics hiện tại cho đến khi có quyết định nghiệp vụ được phê duyệt. MTBS không thuộc kiến trúc mục tiêu hiện tại.

## Hướng kiến trúc

```mermaid
flowchart LR
  SRC[GridMET / HMS / LANDFIRE / USFS / GACC] --> AIR[Airflow orchestration]
  AIR --> ING[Python source adapters]
  ING --> OBJ[(MinIO object storage)]
  OBJ --> BR[Bronze immutable snapshots]
  BR --> SP[Spark batch transforms]
  SP --> SI[Silver typed, validated tables]
  SI --> GM[Gold ML features/labels]
  SI --> GD[Gold dashboard serving]
  GM --> M[Training/inference jobs]
  GD --> APP[Dashboard/API]
  AIR --> OBS[Logs, metrics, manifests, lineage]
  SP --> DQ[Data quality gates/quarantine]
```

User-requested target components are proposed. Hardware, data growth, deployment footprint, security/network constraints and Spark execution mode are not known; do not select standalone/cluster/local Spark mode yet. Kafka/streaming is excluded absent new latency requirement.

## Reuse / refactor / build

| Category | Candidate |
|---|---|
| Reuse after tests/contracts | Source-specific parsing, CRS/geometry handling, weather/HMS transformation formulas, domain/QC rules, feature/label formulas, dashboard metric SQL semantics |
| Refactor | Path/config injection, crawler interfaces, idempotent writes, cache identity, structured logs, manifest schema, transform function boundaries, validation contracts, separate ML/serving outputs |
| Build new | Docker Compose services, MinIO buckets/policies, Airflow DAGs, Spark jobs/runtime, versioned data/catalog metadata, monitoring/alerting, backfill/run registry |
| Undecided | Spark deployment mode, object layout/table format, catalog, compute sizing, retention, SLAs, access control, target incremental boundaries |

## Migration sequence proposal

1. Establish approved current baseline and golden row/key/metric checks without replaying retired-source code.
2. Define source contracts, schemas, config/secrets policy, run IDs and reproducible local environment.
3. Containerize source adapters and validation with no semantic changes.
4. Introduce MinIO Bronze immutable snapshots and manifests; verify checksums/retention.
5. Build Silver transformations with parity comparisons and quarantine metrics.
6. Port Gold ML and dashboard as separate jobs; compare keys/metrics and leakage contract.
7. Add Airflow orchestration, retries, backfill parameters, monitoring after jobs are idempotent.
8. Benchmark selected Spark runtime only after hardware/data growth requirements are established.

The sequence is proposed architecture planning, not code/tasks already completed. Exact target table format and processing mode need a decision record.
