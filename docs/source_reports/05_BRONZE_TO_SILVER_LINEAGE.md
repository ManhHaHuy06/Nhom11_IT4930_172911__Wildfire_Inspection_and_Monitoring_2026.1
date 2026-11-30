# 05 — Bronze to Silver Lineage

## Active execution path

**CODE VERIFIED:** `run_pipeline.py:18-63` executes `src.crawl_geography`, `src.crawl_gridmet`, `src.crawl_noaa_hms`, `src.crawl_landfire`, optional `src.crawl_mtbs`, `src.validate_bronze`, then `src.build_silver`. `--silver-only` runs only Bronze preflight and Silver build, but that option was not used. This task invoked none of those commands. `build_silver_dashboard_extension.py` is not called by `run_pipeline.py`; it is an independent additive step that reads Silver and writes `data/silver/dashboard_v2/` (`:116-208,638-775`).

## Data flow, current outputs and evidence

| Bronze input | Silver output(s) | Processing function(s) | Main transformations / joins | Count evidence |
|---|---|---|---|---|
| `geography/usfs_forests_repaired.geojson` (fallback raw) | `dimensions/dim_forest.geojson` | `transform_usfs` | Geometry validity repair, EPSG:4326, CONUS clip, ID/name normalization, dissolve by forest ID. | Existing Silver audit: 112→109 IDs; exact per-step row losses and geometry differences not independently measured. |
| `geography/gacc.geojson` | `dimensions/dim_gacc.geojson`, `dim_gacc_attributes.parquet` | `transform_gacc` | Same CONUS/CRS/validity path; ID/name normalization, missing-ID hash, dissolve by GACC ID. | Audit: 10 input, 2 repaired, 9 output. |
| GridMET annual variables | `dimensions/dim_station.parquet`; `facts/fact_landcover_station.parquet`; `facts/fact_weather_daily.parquet` | `_gridmet_coordinates`, `make_station_grid`, `extract_weather` | Grid point bbox → inner `within` USFS → LANDFIRE tree-code point sample; per-variable nearest lat/lon sampling; outer merge on station/date; weather QC; left FK lookup. | Audit: 810,810 bbox grid candidates, 53,518 forest candidates, 17,242 LANDFIRE rejects, 36,276 stations. Weather: 26,517,756 = station×day. |
| LANDFIRE LF2024 EVC by forest | station dimension and landcover fact | `make_station_grid` | Reproject station point to each raster CRS; sample band 1; keep unmasked finite values in configured 110–199 codes. | 17,242 rejected in existing audit; no pixel-level recount this task. |
| HMS normalized annual Parquets | `facts/fact_fire_detection.parquet`; `integrated/fact_fire_station_daily.parquet`; `integrated/mart_station_daily.parquet` | `process_noaa_hms`, `build_fire_station_daily`, `build_station_daily_to_parquet` | Date/coord checks, exact source duplicate check, FRP negative→quarantine+NULL; left spatial joins forest/GACC, nearest station left join ≤2km; group by station/date; left join fire-day aggregate into weather-led mart. | HMS 4,265,435 Bronze and Silver counts; 572,770 assigned stations, 3,692,665 station-unmatched (audit). Fire days 30,536; mart 26,517,756 (profiles). Identity not compared exactly. |
| Optional MTBS ZIP | `facts/fact_mtbs_perimeter.geojson` if nonempty | `process_mtbs` | Nested archive staging; geometry repair, EPSG:4326, CONUS clip, exact duplicate attribute+geometry removal. No station/day join. | Silver audit reports 30,089 output perimeter rows; not source-rescanned. |
| Silver dimensions/geometries + stations | `dashboard_v2/dim_region`, `dim_forest`, `dim_station_region_map`, `bridge_forest_gacc` (+ GeoJSONs) | `build_silver_dashboard_extension.py:116-775` | EPSG:4326 normalization, Forest-GACC polygon intersection EPSG:5070; station point-within-GACC, deterministic first GACC when multiple; bridge aggregation. | Direct Silver full-profile: 9 regions, 109 forests, 36,276 station map rows, 159 bridge pairs; script not part of base runner. |

## Important lineage limits

- GridMET data is sampled to selected station locations; it is not copied as a complete original spatial grid into Silver.
- Station definition is not “every grid cell”: it is native grid cell centers inside a USFS polygon and a LANDFIRE tree-only pixel. Boundary `within` excludes polygon boundary points.
- HMS Silver uses geometry joins independently against forest and GACC polygons, then nearest station within 2 km. Null attribution can occur independently at each step.
- Forest-to-GACC uses a many-to-many intersection bridge in the extension; station-to-GACC map is a separate one-row-per-station assignment.
- MTBS remains a separate perimeter output; no code path joins it to station-day or treats non-overlap as no-fire.
- Exact per-step input/output counts exist in prior audit for selected stages, but actual row identities at several filters and joins were not recomputed. See reconciliation limitations.
