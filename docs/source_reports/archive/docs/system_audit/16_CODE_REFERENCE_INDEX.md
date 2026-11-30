# Code reference index

Line numbers refer to the repository snapshot inspected 2026-11-18 and can shift after edits.

| Path | Role / important functions | Related docs |
|---|---|---|
| `README.md` | project usage/context | 00, 12 |
| `AGENTS.md` | safety, retired-source invariant | all |
| `run_pipeline.py:18-63` | CLI, crawler order, preflight and Silver call; contains stale retired-source call | 03, 12, 14 |
| `src/config.py:1-75` | paths, env defaults, bbox/date, source settings | 01–04 |
| `src/common.py:24-104` | retries, streamed downloads, ZIP safety, manifests | 03–04 |
| `src/crawl_gridmet.py:8-38` | annual NetCDF acquisition | 02–04 |
| `src/crawl_noaa_hms.py:31-332` | archive normalization/schema/source filters | 02–05 |
| `src/crawl_geography.py:24-132` | USFS/GACC acquisition and geometry normalization | 02–05 |
| `src/crawl_landfire.py:89-609` | LFPS jobs, raster clipping/masking, status | 02–05 |
| `src/validate_bronze.py:12-57` | Bronze preflight checks | 03–05, 11 |
| `src/build_silver.py:88-2085` | checkpoints, quarantine, geometry, station, weather, HMS, facts/mart, validation | 05–06, 11, 13 |
| `build_silver_dashboard_extension.py:116-775` | Silver dashboard dims/map/bridge | 05–07, 13 |
| `gold_pipeline.py:81-468` | Silver audit and legacy dashboard/ML Gold | 07–08, 13 |
| `build_gold_serving.py:39-321` | serving-v2 Gold queries/validation/manifest | 07, 09, 13 |
| `train_wildfire_xgboost.py:17-150` | feature allowlist, date/sample/training logic | 08 |
| `evaluate_wildfire_xgboost_after_training.py:23-299` | temporal evaluation and threshold | 08 |
| `run_historical_inference.py:300-455,555-658` | mapping, batch inference, output contract | 08–09 |
| `wildfire_dashboard.py:68-82` | file paths; query/page consumers from line 93 onward | 09 |
| `validate_gold_dashboard_contract.py` | table/key contract validator (not run) | 09, 11 |
| `inspect_gold_structure.py` | read/report utility (not executed in this audit) | 09, 16 |

Residual retired-source references are explicitly **not active architecture**: `src/crawl_mtbs.py`, `src/config.py:66-67`, `src/common.py:26`, `src/build_silver.py:60,1297-1417,1941-1957,2045`, `run_pipeline.py:54`, and `build_gold_serving.py:291-298`. `README.md:73,126` warns against running affected pipeline code until a separately authorized cleanup. A filesystem filename scan under `data/` found no matching residual data file at audit time. This list is a code-risk note only.
| `requirements.txt` and dashboard requirements | minimum dependency declarations | 01, 14 |

## EDA references

- Bronze reports `reports/eda/bronze/01`–`12`: inventory, per-source, schema, quality, lineage, transformations, joins, quarantine, reconciliation, flow, findings and code index.
- Silver reports `reports/eda/schema_profiling/01`–`04` + CSV catalogs: schema, profile, keys/grain, source metadata.
- Gold reports `reports/eda/gold/01`–`08` + `outputs/`: architecture, dictionary, transformations/joins, EDA/quality, ML, dashboard, lineage, code index.
- Root docs `docs/eda/01`–`05`: analysis method/standard/tooling, read before new EDA.
- Historical/current caveat: `reports/gold_structure_audit/gold_structure_report.json` is stale vs direct current Parquet inventory; use newer report/scan.

No `.env` contents or secret material were read. Historical backup/patch code copies are not listed as active entry points.
