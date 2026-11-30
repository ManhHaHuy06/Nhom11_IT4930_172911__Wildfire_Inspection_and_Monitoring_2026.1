# 06 — Silver Table Transformation Details

Active transformation code is `src/build_silver.py`; table paths and direct observed schemas are in `reports/eda/schema_profiling/schema_catalog.csv` and counts in `table_profile.csv`. Statements tagged **CODE VERIFIED** describe logic; **DATA VERIFIED** refers to the direct profile; **LOG VERIFIED** is stored run audit. Counts should not be interpreted as measured input-output deltas unless explicitly noted.

## Dimensions and geographic outputs

### `dim_forest` (GeoJSON)
Purpose: canonical USFS forest geometry. Input: repaired GeoJSON preferred, raw fallback. `transform_usfs` (`src/build_silver.py:314-376`) validates/repairs geometry, converts to EPSG:4326, clips to configured rectangle, normalizes string IDs/names, quarantines missing IDs, dissolves by `forest_id` with first name, validates geometry and unique ID. Audit: 112 source features→109 IDs; exact per-filter counts not reconstructed. Geometry attributes preserved only as selected fields plus geometry.

### `dim_gacc` / `dim_gacc_attributes`
Purpose: GACC polygons and nongeometry attributes. `transform_gacc` (`:379-421`) clips CONUS; normalizes strings; uses existing candidate ID or stable hash of name+geometry; dissolves by ID; repairs geometry. GACC source optional: absent source returns None and table is skipped. Audit: 10 input, 2 geometry repairs, 9 final. Hash stability depends on geometry representation when source ID absent.

### `dim_station`
Purpose/grain: one selected gridMET cell center passing forest and LANDFIRE rules. `_gridmet_coordinates` and `make_station_grid` (`:455-607`) use first variable/year coordinates, configured bbox, inner spatial `within` USFS, choose first forest ID after sorting where points hit multiple forest polygons, then sample per-forest tree-only TIFF. Only unmasked finite EVC codes in configured 110–199 retained. `station_key` longitude/latitude to 5 decimals; `station_id` prefix + SHA1 hash; tree percentage = value−100. Candidate counts in audit: 810,810→53,518→36,276; rejected by LANDFIRE 17,242. Duplicate station IDs are quarantined and cause failure, not silently dropped. Silver profile: 36,276 rows, station key/id unique.

### `dim_date`
Purpose/grain: continuous daily calendar from configured dates. `build_dim_date` (`:1425-1442`) creates date, YYYYMMDD date_key, year/quarter/month/day/day-of-year/day-of-week/weekend. Direct profile: 731 rows, dates 2023-01-01…2024-12-31; date and date_key unique.

### `dim_station_region_map`, `dim_region`, `dim_forest` and `bridge_forest_gacc` in `dashboard_v2`
These are outputs of the separate `build_silver_dashboard_extension.py`, not `build_silver.py`. Input Silver station and forest/GACC GeoJSON. Script validates required cols/IDs, projects geometries, drops duplicate IDs, intersects forest/GACC polygons in EPSG:5070; positive-area pairs become bridge rows with area/share. Station map uses left `sjoin(... predicate='within')`; multiple matches sorted by station row/GACC ID and first retained, match count kept; invalid-coordinate stations retained with null GACC. Direct profile: 109 forests, 9 regions, 36,276 map rows, 159 forest-GACC pairs. No report proves which invocation produced current files.

## Facts and integration

### `fact_landcover_station`
One row per station from `make_station_grid` (`:600-605`): station_id, EVC code, derived tree cover percentage, reference year 2024, point sampling label, configured code-set label. Direct profile: 36,276; key station_id unique. It is a static reference sample, not daily observations.

### `fact_weather_daily`
One row per station/date for gridMET-derived daily variables. `extract_weather` (`:870-1016`) samples each configured variable at nearest lat/lon; normalizes date; filters each year to overlap configured start/end; merges variable frames by outer join `validate='one_to_one'`; concatenates years; quarantines invalid date/duplicate station-date; filters configured date range; left joins station attributes with many-to-one validation and removes orphan station rows. Converts tmmx/tmmn to Celsius only if attrs say Kelvin or fallback median>100; otherwise leaves unchanged and notes assumptions (`:648-659`). Applies hard bounds/QC/flags, sorts by station/date. Direct profile: 26,517,756 rows, 40 columns; key unique and complete 36,276×731 domain. Audit says zero missing variable cells and zero hard-domain invalids; audit is run evidence.

### `fact_fire_detection`
HMS observation row after validation and attribution. `process_noaa_hms` (`:1023-1237`) reads normalized yearly Parquets; converts date/time/coord/FRP; invalid date/coordinate/date-range rows quarantined and removed; selected source-identical duplicates quarantined and removed; negative FRP quarantined then nulled, detection retained; generated detection_id hash; left spatial joins to forest and GACC with `within`; first sorted polygon match retained; left nearest station in EPSG:5070 max 2,000m; null station retained with status. Direct profile: 4,265,435 rows, 17 cols, detection_id unique; null station 3,692,665, forest 3,183,353, GACC 617,987; FRP null 666,249. Source identity vs output identity was not exact-compared.

### `fact_fire_station_daily`
Observed station-day aggregation only. `build_fire_station_daily` (`:1268-1293`) normalizes date to UTC-naïve, removes rows with null station_id from aggregation, groups station/date; detection count uses distinct detection_id, FRP sum uses `min_count=1`, mean/max; sets observed true/source constant. Direct profile: 30,536 station-date rows, unique key. It is sparse; no row is generated for no observed HMS.

### `mart_station_daily`
One weather-driven station-day. `build_station_daily_to_parquet` (`:1494-1646`) processes 250k-row chunks; left-joins landcover by station with many-to-one validation, then fire station-day by station/date one-to-one. Missing fire aggregate fields stay null; only observation flag is filled false. Chunk and footer count are checked against weather. Direct profile: 26,517,756 rows, 51 columns; same grain as weather. High HMS null rates reflect sparse unmatched observation table and must not be interpreted as no fire.

## Additional Silver outputs

- `fact_mtbs_perimeter.geojson`: optional separate polygon output (`process_mtbs`, `:1314-1418`); audit output 30,089 rows. No downstream mart join found.
- `station_date_completeness.parquet`, `bronze_source_inventory.parquet`, quarantine Parquets, audit JSON and pipeline checkpoints are reports/evidence artifacts created by the pipeline, not analytical source facts. The current Silver inventory has backup weather parquet as a duplicate artifact; it is not read by active flow.

## Row-change counts

Known counts are explicitly recorded in `data/silver/reports/data_quality_report.json`; not all are fresh data re-executions. Station candidate counts and HMS matched/unmatched counts are from that audit. For HMS date/coordinate filtering, duplicate removal, forest/GACC fan-out resolution, MTBS archive clipping and geometry quarantine, exact per-step row deltas are **NOT MEASURED** in this task.
