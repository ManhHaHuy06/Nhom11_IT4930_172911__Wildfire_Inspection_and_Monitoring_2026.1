# Báo cáo hoàn tất kiểm toán hệ thống Wildfire

**Snapshot kiểm tra:** 2026-11-18. **Trạng thái:** tài liệu hoàn tất theo bằng chứng có thể đọc an toàn; không thực thi pipeline.

## Đã tạo

Đã tạo 18 tài liệu chính trong `docs/system_audit/`: `00_EXECUTIVE_SUMMARY.md`, `01_PROJECT_STRUCTURE_AND_CODE_INVENTORY.md`, `02_DATA_SOURCE_SPECIFICATION.md`, `03_CRAWLING_AND_INGESTION.md`, `04_BRONZE_LAYER_SPECIFICATION.md`, `05_BRONZE_TO_SILVER_TRANSFORMATION.md`, `06_SILVER_LAYER_DATA_DICTIONARY.md`, `07_SILVER_TO_GOLD_TRANSFORMATION.md`, `08_GOLD_MACHINE_LEARNING_SPECIFICATION.md`, `09_GOLD_DASHBOARD_SPECIFICATION.md`, `10_EDA_KNOWLEDGE_BASE.md`, `11_DATA_QUALITY_RULES.md`, `12_CURRENT_LOCAL_EXECUTION_GUIDE.md`, `13_DATA_LINEAGE_AND_DEPENDENCY_MAP.md`, `14_CURRENT_SYSTEM_GAP_ANALYSIS.md`, `15_TARGET_LAKEHOUSE_ARCHITECTURE.md`, `16_CODE_REFERENCE_INDEX.md`, `17_KNOWLEDGE_BASE_INDEX.md`, và báo cáo này.

## Nguồn đã kiểm tra

- Root `AGENTS.md`, README, `docs/eda/` guidance, requirements, root/src Python entry points và các imports/calls của crawl, Bronze validation, Silver, Gold, ML inference/training/evaluation và dashboard.
- Dữ liệu trực tiếp qua các inventory/schema/Parquet batch scan đã ghi trong báo cáo EDA hiện hành; không chạy lại scan lớn ngoài phạm vi an toàn.
- Báo cáo Bronze `reports/eda/bronze/01–12`, Silver `reports/eda/schema_profiling/01–04`, Gold `reports/eda/gold/01–08` và output CSV/JSON của chúng.
- Không mở `.env`; không chạy crawler, ETL, validator, trainer, inference hoặc dashboard.

## Kết quả tóm tắt

- **Nguồn dữ liệu hiện hành xác minh:** 5 assets logic: GridMET, NOAA HMS, LANDFIRE, USFS và GACC. USFS/GACC là datasets địa lý riêng.
- **Crawler:** 4 acquisition modules trong `src/` (GridMET, HMS, geography, LANDFIRE), cộng root LANDFIRE wrapper. Ngoài crawler có preflight, Silver builder, Silver dashboard extension, hai Gold builders, model/evaluation/inference scripts.
- **Silver:** 10 core logical products và 4 dashboard-v2 extension products theo grouping EDA; physical Parquet/GeoJSON/support/quarantine/backup counts khác với logical count.
- **Gold:** 18 current Parquet table artifacts (6 legacy dashboard, 2 ML, 10 serving/prediction), cộng supporting files. Tổng row sum theo artifacts 69,431,025 trong scan; không phải số entities distinct.
- **Flow:** nguồn → Bronze local files → validation → Silver dims/facts/mart → nhánh Gold ML/legacy dashboard và nhánh serving v2 → training/inference/dashboard. Extension mapping là bước riêng.

## Vấn đề ưu tiên

1. Runner vẫn có code path gọi retired source; không chạy nguyên runner cho tới khi được review/cho phép xử lý.
2. Không có orchestration trung tâm, lineage/run metadata giữa tầng chưa đồng nhất.
3. Idempotency/resume phụ thuộc artifact metadata; reproducibility cần versioned snapshots và atomic publication.
4. HMS unmatched/absence affects interpretation of negative labels; not complete wildfire ground truth.
5. Temporal row windows require a calendar-contiguity contract; label/support columns coexist with model feature artifact.
6. Dashboard aggregates and score semantics need explicit metric/schema contracts; score calibration not verified.

Gap details and proposed priority: [14_CURRENT_SYSTEM_GAP_ANALYSIS.md](14_CURRENT_SYSTEM_GAP_ANALYSIS.md). Target Lakehouse document is proposal only.

## Chưa thể xác minh / mâu thuẫn

- GridMET internal NetCDF metadata (dimensions/time/fill/CRS/units) and LANDFIRE pixel-level class distribution were not verified in source EDA report.
- Full row identity reconciliation from HMS source to Silver/quarantine and exact per-step exclusion counts were not completed.
- Some all-table high-cardinality distinct counts/correlations and full feature-key uniqueness were not measured.
- Existing historic Gold JSON snapshot reported 31 files/one GeoJSON/8,287,662,195 bytes; refreshed current directory/profile reports 30 files/no GeoJSON/7,046,400,427 bytes. Current direct inventory takes precedence.
- A targeted recursive filename check under `data/` found no remaining data file named for the retired source/perimeter at the audit snapshot. Stale code references remain in `run_pipeline.py`, `src/crawl_mtbs.py`, `src/config.py`, `src/common.py`, `src/build_silver.py` and `build_gold_serving.py`; README itself warns not to run affected builders. These remain technical debt and are not represented as active source lineage.
- Presence of local Python/Parquet does not prove anything about untracked machine services; only repository state was searched.

## Safety statement

No source code, configuration, Bronze, Silver, Gold, model or dashboard files were modified. Only Markdown documentation was created under `docs/system_audit/`. No data-generating or model-running script was executed. The retired source remains excluded from current architecture; any residual historic/code references are operational cleanup findings, not active lineage. No physical file was re-created or restored.
