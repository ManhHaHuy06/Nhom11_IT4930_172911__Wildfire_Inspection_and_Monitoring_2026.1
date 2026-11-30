# Wildfire system audit knowledge base index

**Agent starting point.** Read this file first, then follow the order below. The audit documents the current local repository; target architecture is explicitly a proposal. All generated documentation is in `docs/system_audit/`.

## Project at a glance

The project uses local Python scripts and files to collect GridMET, NOAA HMS, LANDFIRE, USFS and GACC data; Bronze inputs are validated and transformed to Silver dimensions/facts/mart; independent builders create Gold ML and dashboard/serving products. No active Docker, Airflow, Spark, MinIO, HDFS or central orchestration implementation was found in the repository search. Do not infer those components are installed nowhere on the user's machine.

## Suggested reading order

1. [00 Executive summary](00_EXECUTIVE_SUMMARY.md)
2. [01 Structure and code inventory](01_PROJECT_STRUCTURE_AND_CODE_INVENTORY.md)
3. [02 Data source specification](02_DATA_SOURCE_SPECIFICATION.md), [03 crawling](03_CRAWLING_AND_INGESTION.md), [04 Bronze](04_BRONZE_LAYER_SPECIFICATION.md)
4. [05 Bronze→Silver](05_BRONZE_TO_SILVER_TRANSFORMATION.md), [06 Silver dictionary](06_SILVER_LAYER_DATA_DICTIONARY.md)
5. [07 Silver→Gold](07_SILVER_TO_GOLD_TRANSFORMATION.md), [08 ML](08_GOLD_MACHINE_LEARNING_SPECIFICATION.md), [09 Dashboard](09_GOLD_DASHBOARD_SPECIFICATION.md)
6. [10 EDA knowledge](10_EDA_KNOWLEDGE_BASE.md), [11 Data Quality](11_DATA_QUALITY_RULES.md)
7. [12 local execution](12_CURRENT_LOCAL_EXECUTION_GUIDE.md), [13 lineage](13_DATA_LINEAGE_AND_DEPENDENCY_MAP.md)
8. [14 gaps](14_CURRENT_SYSTEM_GAP_ANALYSIS.md), [15 target architecture](15_TARGET_LAKEHOUSE_ARCHITECTURE.md)
9. [16 code references](16_CODE_REFERENCE_INDEX.md), then [FINAL_AUDIT_REPORT](FINAL_AUDIT_REPORT.md)

For raw detailed profiling, consult `reports/eda/bronze/`, `reports/eda/schema_profiling/`, and `reports/eda/gold/`. For EDA procedure, consult `docs/eda/01_DATA_OVERVIEW.md` through `05_TOOLING_GUIDE.md` and the `wildfire-data-eda` skill.

## Invariants for future agents

- Root `AGENTS.md` controls: only read data/code unless asked; do not overwrite data, run pipeline, train model, or expose secrets during an EDA-only task.
- **Retired-source invariant:** data source MTBS has been fully removed from the current project architecture. Do not restore/download/process/include it in current architecture or reports unless the user explicitly requests. A historic text or residual code reference is not proof that data exists. If a physical file is found, report its exact location and do not delete/restore/process it.
- HMS is hotspot detections, not complete fire ground truth; no detection does not prove no fire.
- LANDFIRE is versioned reference raster, not daily observation.
- Do not describe score as calibrated probability without calibration evidence.
- Determine grain/cardinality before joins; retain distinctions between NULL, unmatched, filtered, duplicate, quarantined and absent input.
- Do not automatically drop outliers or impute NULL to zero.
- Separate source-code facts, EDA-reported counts, and proposed architecture.

## Known uncertainties

GridMET NetCDF internals (coordinates, units, fill, CRS), LANDFIRE pixel distributions, calendar continuity in row-based windows, full all-key uniqueness, and some current actual run-history semantics remain unverified. EDA row totals are snapshots. Current top-level runner has a retired-source call and should not be run without an authorized code review.

## Source paths

Core pipeline: `run_pipeline.py`, `src/config.py`, `src/common.py`, `src/validate_bronze.py`, `src/build_silver.py`; source adapters under `src/crawl_*.py`; extension `build_silver_dashboard_extension.py`; Gold `gold_pipeline.py`, `build_gold_serving.py`; ML `train_wildfire_xgboost.py`, `evaluate_wildfire_xgboost_after_training.py`, `run_historical_inference.py`; app `wildfire_dashboard.py`. Exact functions/lines: [16_CODE_REFERENCE_INDEX.md](16_CODE_REFERENCE_INDEX.md).
