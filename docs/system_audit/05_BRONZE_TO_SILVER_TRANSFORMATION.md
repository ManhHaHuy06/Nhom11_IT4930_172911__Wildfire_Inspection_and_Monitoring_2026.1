# Bronze → Silver transformation

**Evidence:** `SOURCE-CODE VERIFIED` from `src/build_silver.py`; row totals listed as `EDA-REPORTED` from reports under `reports/eda/bronze/`. This is static code review plus existing scan results; no transformation executed.

## Transformation map

| Output | Bronze inputs / code | Logic and grain | Reported counts / caveat |
|---|---|---|---|
| `dimensions/dim_forest.geojson` | USFS repaired/raw → `transform_usfs` (`:314-378`) | repair invalid geometry, normalize CRS, clip to CONUS, ID/name normalization, dissolve by forest ID | 112→109 IDs in report; intermediate losses not independently replayed |
| `dimensions/dim_gacc.geojson`, `dim_gacc_attributes.parquet` | GACC → `transform_gacc` (`:379-421`) | same geometry path, normalize identifier/name and dissolve; attributes materialized separately | 10→9 outputs, 2 repairs reported |
| `dimensions/dim_station.parquet`, `facts/fact_landcover_station.parquet` | GridMET coords + USFS + LANDFIRE → `_gridmet_coordinates`, `make_station_grid` (`:455-607`) | bbox candidate grid; spatial `within` forest; per-forest raster sample; keep configured EVC codes 110–199; stable hash IDs; duplicate station handling | 810,810 bbox candidates, 53,518 forest candidates, 17,242 raster rejects, 36,276 stations reported; row identities not recomputed |
| `facts/fact_weather_daily.parquet` | GridMET + station grid → `extract_weather` (`:614-1016`) | per-variable nearest coordinate extraction, variable/year concat and station/date merge, type/date normalization, domain/consistency checks, FK validation | 26,517,756 (36,276 × 731) reported; full coverage report historical |
| `facts/fact_fire_detection.parquet` | HMS Parquet + geography + stations → `process_noaa_hms` (`:1023-1237`) | date/coordinate checks, duplicate check, FRP<0 quarantine + null, spatial LEFT joins to forest/GACC, nearest station left match ≤2,000m (EPSG:5070) | 4,265,435 input/output rows reported; station matched 572,770, unmatched 3,692,665 |
| `facts/fact_fire_station_daily.parquet` | Silver detections → `build_fire_station_daily` (`:1268-1293`) | excludes null station attribution then group station/date; detection count and FRP metrics | 30,536 rows reported; HMS negatives/unmatched not equivalent to zero fire |
| `integrated/mart_station_daily.parquet` | weather-led + landcover + fire-day + date → `build_station_daily_to_parquet` (`:1425-1646`) | station/date joins; weather frame anchors coverage; left enrichment; chunks/output checks | 26,517,756 reported; station-day grain |
| `dashboard_v2/*` | Silver geography + station → `build_silver_dashboard_extension.py` (`:116-775`) | region/forest dimensions, station-region mapping, forest-GACC spatial intersection bridge; separate run, not called by base runner | 9 regions, 109 forests, 36,276 station map rows, 159 bridge pairs reported |

## Cleaning, NULL and quarantine semantics

- Geometry invalids are repaired if possible; irreparable geometry/missing IDs can be quarantined (`build_silver.py:234-303,314-421`). This is not the same as a later unmatched spatial join.
- Weather domain failures are quarantined for review and only invalid measurements set NULL; station-day rows retained. Cross-variable inconsistencies are flagged/quarantined; IQR-like review flags are not automatic outlier deletion (`:681-779`). Missing values are not generally filled with zero or forward/backfilled.
- Weather invalid dates, duplicate station-date rows, orphan station references are written to quarantine (`:966-1016`). Exact counts require the associated run report.
- HMS invalid date/coordinates and duplicates have distinct quarantine paths; FRP<0 is quarantined and nulled in the Silver fact, with detection retained. It is broader than checking exactly -999 (`:1100-1140`). Forest/GACC/station joins are LEFT spatial/nearest assignments; unmatched remain NULL, not automatically discarded (`:1152-1237`).
- Fire station-day aggregate omits detections with no station ID (`:1268-1293`); these remain in event fact. That is an aggregation scope filter, not event deletion.
- Mart is weather-led; LEFT joins mean missing fire enrichment can produce NULL. Do not assume NULL means measured zero unless downstream code explicitly uses `COALESCE`.

## Examples (rule-level, not fabricated row records)

| Input | Rule | Output behavior |
|---|---|---|
| HMS FRP `-999` | `FRP < 0` in `process_noaa_hms` | quarantine evidence + FRP becomes NULL; detection row is retained |
| HMS detection outside station radius | nearest station constrained to ≤2 km | station_id remains NULL; event can remain in fact but is excluded from station-day aggregation |
| Grid point on forest boundary | spatial predicate `within` | not considered within polygon under that predicate; no station assignment from that polygon |
| weather hard-domain failure | QC field/domain rule | preserve station-day; null only offending measure and emit review record |

## Detailed lineage and uncertainty

See [existing Bronze-to-Silver lineage](../../reports/eda/bronze/05_BRONZE_TO_SILVER_LINEAGE.md), [transform details](../../reports/eda/bronze/06_SILVER_TABLE_TRANSFORMATION_DETAILS.md), [join analysis](../../reports/eda/bronze/07_JOIN_AND_RELATIONSHIP_ANALYSIS.md), [filter/quarantine](../../reports/eda/bronze/08_FILTER_CLEANING_AND_QUARANTINE.md), and [reconciliation](../../reports/eda/bronze/09_BRONZE_TO_SILVER_RECONCILIATION.md). Those are EDA records, not a fresh full replay. Direct HMS event identity reconciliation with quarantine was not completed; no exact count of records removed at every intermediate step is claimed.
