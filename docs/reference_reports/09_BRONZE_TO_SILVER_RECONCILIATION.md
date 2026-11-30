# 09 — Bronze to Silver Reconciliation

## Method and status

Direct Bronze HMS Parquet and Silver Parquet counts/schema/null/ranges were previously scanned using PyArrow record batches (50,000 rows; full files, no table materialized in full). Current reports use those traceable CSVs and stored Silver pipeline reports; code was reread from active `src/`. GridMET internals and vector/raster pixels were not rescanned. This report labels each metric **DATA VERIFIED**, **CODE VERIFIED**, or **LOG VERIFIED**. Counts are not treated as identity equivalence.

## Reconciliation matrix

| Path | Bronze/input | Silver/output | What can be concluded | What cannot |
|---|---:|---:|---|---|
| HMS annual normalized Parquet → detection fact | 1,737,268 + 2,528,167 = 4,265,435 rows, full scan | 4,265,435 rows, full scan | Counts align. Bronze had FRP -999; Silver FRP nulls=666,249, same as each current quarantine file row count. Silver detection_id unique. | Equal row totals do not prove row identity or zero removals offset by any changes. No native ID in Bronze schema; no full canonical multiset comparison. Filter/dedup/attribution intermediate counts not persisted in current audit. Quarantine contents not matched row-by-row. |
| HMS station association | 4,265,435 input rows | 572,770 station matched; 3,692,665 null station | Code says nearest spatial left join ≤2,000m; all detections can remain unmatched (`process_noaa_hms`). Audit counts sum to fact total. | No independent spatial re-run; counts do not tell how many outside threshold vs geometry/index issue; nearest tie handling not audited. |
| HMS forest/GACC | same detections | forest_id null 3,183,353; gacc_id null 617,987 | Output has independent nullable spatial attributions; code left-sjoins polygons with `within`. | Unmatched reason split and actual polygon correctness not recomputed. |
| GridMET sampled coordinates → stations | configured grid coordinates: audit 810,810; forest candidate 53,518; tree rejects 17,242 | 36,276 station rows | Audit arithmetic aligns: 53,518 −17,242=36,276. Final dim_station full scan has 36,276 unique station_id. | Input grid candidate count and raster sampling not recomputed from source data in this task. Forest multi-match before coordinate dedup not counted. No exact identity of chosen forest at overlaps. |
| GridMET → weather | NetCDF: 30 assets present, internals not directly read now | 26,517,756 = 36,276×731, 40 columns | Silver full scan found exact complete station/date domain, no duplicate key, no null fields per prior full profile. Existing audit says 0 missing/incomplete and 0 hard domain violations. | NetCDF date coverage, fill values and grid coordinate alignment not independently verified; audit and Silver output do not prove every source time slice was present. |
| Weather + landcover + fire aggregate → mart | 26,517,756 weather rows; 36,276 landcover rows; 30,536 observed fire station-days | 26,517,756 mart rows, full scan | Mart count equals weather. Code chunk path checks each chunk length and key uniqueness, station landcover many-to-one and fire-day one-to-one. Profile confirms station/date key unique. | Exact row-value equality to a fresh execution not measured. Existing output may be reused from checkpoint; not proof of this specific execution. |
| MTBS archive → perimeter | 1 outer ZIP, 419,182,691 B; contains nested ZIP | audit says 30,089 output perimeters | Output count is stored log evidence; code has nested ZIP support and CONUS clip. | Inner schema, source count, exact geometry identity, filters/dedup deltas not directly checked. |
| Geography → dimensions/bridge | USFS repaired GeoJSON, GACC GeoJSON | audit: USFS 112→109; GACC 10→9; bridge 159 pairs | Code dissolves duplicate IDs, creates forest-GACC polygon intersection in dashboard extension. Actual bridge confirms many-to-many. | No geometry reprocessing; exact IDs/overlay and area sums not compared to Bronze geometries. |

## Exact assertions from current data evidence

- HMS annual row counts add exactly to Silver fact row count; FRP null count and quarantine counts agree numerically. This is **count reconciliation only**.
- 36,276 station rows and 36,276 landcover rows share unique station_id; validation artifact records all station/date key checks as exact. Weather and mart cover full key domain. Fire station-day is sparse, n=30,536 unique station/date.
- Checked non-null foreign keys in Silver had zero unmatched dimension IDs. This validates referential ID membership only, not spatial association semantics.
- Forest/GACC bridge: 159 unique pairs; 39 forests with multiple GACCs. Spatial overlay correctness not freshly evaluated.

## NOT MEASURED / NOT VERIFIABLE

1. HMS row identity Bronze↔Silver and identity of both FRP quarantines. The Bronze schema has no stable native ID; equal total counts cannot stand in for identity comparison.
2. Per-rule HMS drops at crawler and Silver stages, including bbox/year, invalid coords/date, exact duplicate sets, and nearest geometry matches.
3. GridMET source NetCDF→Silver row identity, time completeness and which exact grid cell was picked in ties.
4. LANDFIRE pixel-class frequency, NoData ratio and candidate-station re-sampling; GeoTIFF tags alone do not support this.
5. Bronze USFS/GACC geometry-level feature identity and CRS/topology reconciliation.
6. MTBS inner archive source rows and perimeter identity.
7. Whether current Silver outputs were freshly built from the current Bronze assets: cache/resume can reuse Silver artifacts by physical metadata and stored quality report (`src/build_silver.py:102-135,1830-2019`).
