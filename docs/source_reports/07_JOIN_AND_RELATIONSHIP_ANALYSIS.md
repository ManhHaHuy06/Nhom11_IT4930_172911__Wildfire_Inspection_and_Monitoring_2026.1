# 07 — Join and Relationship Analysis

## Join inventory (active code)

| Left → right | Join type / predicate | Cardinality control and null behavior | Output / evidence |
|---|---|---|---|
| gridMET candidate points → USFS forests | GeoPandas `sjoin`, `how='inner'`, `predicate='within'` | Candidate point can theoretically intersect multiple polygons; sort longitude/latitude/forest_id then deduplicate coordinate, retaining first forest. Boundary points excluded by `within`. Potential fan-out is explicitly collapsed, forest tie-break is lexical. | `dim_station` candidates; `src/build_silver.py:501-513`. |
| station points → LANDFIRE raster by forest group | Raster sample, not relational join | One pixel sample per station coordinate in that forest raster; mask/non-finite/non-tree codes rejected. | Station and landcover; `:526-549`. |
| each variable-year weather frame → accumulated weather frame | Pandas outer merge on `station_id,date`, `validate='one_to_one'` | Requires uniqueness on both inputs, retains keys appearing on either variable. Missing variable values become null. | `fact_weather_daily` pre-QC; `:931-943`. |
| weather → station attributes | Pandas left merge `validate='many_to_one'`, indicator | Orphans quarantined then removed; expected weather keys remain if valid station. | `fact_weather_daily`; `:981-992`. |
| HMS detections → forests | GeoPandas left spatial join `within` | Multiple polygon matches sorted forest_id, first per original index retained; unmatched retains null. | `fact_fire_detection`; `:1152-1160`. |
| HMS detections → GACC | GeoPandas left spatial join `within` | Multiple matches sorted GACC ID, first per original index; unmatched/null if missing GACC layer or outside. | `fact_fire_detection`; `:1165-1181`. |
| HMS detections → stations | GeoPandas nearest spatial left join after EPSG:5070 reprojection, max_distance=2000 m | Unmatched retained with null station_id and explicit status. Equidistant multiple-nearest outcomes are reduced by sorted distance and first per input index; station ID is not tie-sorted. | `fact_fire_detection`; `:1183-1213`. |
| matched HMS detection → station/date aggregation | GroupBy, not JOIN | Drops null station IDs before group; sums/counts FRP by matched station/day. | `fact_fire_station_daily`; `:1274-1293`. |
| weather → landcover | Pandas left merge on station_id, `validate='many_to_one'` | Weather rows preserved if landcover key unique; unmatched landcover would yield null. Chunked path checks one row/non-null key in landcover. | `mart_station_daily`; `:1462-1468`, `:1518-1522`, `:1550-1558`. |
| weather+landcover → fire aggregate | Pandas left merge on station_id/date, `validate='one_to_one'` | Weather rows preserved; unmatched fire-day yields null aggregate, later only observed flag filled false. | Mart; `:1469-1486`, `:1560-1578`. |
| Forest polygons → GACC polygons | GeoPandas overlay `how='intersection'`, EPSG:5070 | Many-to-many pairs by design; empty geometries removed, positive area retained; duplicate forest/GACC pairs group-aggregated. | `bridge_forest_gacc`; extension `:349-431`. |
| station points → GACC polygons (extension) | GeoPandas left spatial join `within` | Counts matches, lexically sorts GACC IDs, first retained; invalid coordinate stations separately retained null. | `dim_station_region_map`; extension `:479-605`. |

## Observed relationship validation

- `dim_station.station_id` unique; fact_weather, fact_fire_station_daily, mart and ML station/date keys unique from direct Parquet validation. Full weather/mart domain is 36,276×731=26,517,756.
- Dashboard extension output: 159 unique forest-GACC pairs; 109 forests and 9 regions; 39 forests have >1 GACC. Therefore Forest↔GACC is many-to-many in actual bridge output, not a 1:1 dimension relation.
- Existing Silver mapping's `dim_station_region_map` is one row/station. It uses point-in-GACC assignment; this is not inherited from forest ID and does not resolve the many-to-many forest bridge.
- HMS unmatched station rows: 3,692,665/4,265,435. Null forest and GACC are independent. Stored audit reports 572,770 station-matched rows.
- Candidate FK scans found 0 non-null unmatched references for checked Silver station/forest/GACC IDs. That validates key membership, not spatial correctness.

## Questions explicitly resolved from code

1. GridMET becomes station-specific by nearest coordinate `sel` for station lat/lon, then variable-year outer merges on station/date (`src/build_silver.py:870-943`). It is not a grid-cell fact in Silver.
2. Station candidates are grid cell centers in bbox and inside forest polygons, then require a valid EVC tree pixel (`:455-607`).
3. LANDFIRE rule is pixel-sample and configured code membership; it is not a station polygon overlap/fraction (`:533-549`).
4. HMS nearest station threshold is 2,000 metres after EPSG:5070 projection (`:1191-1200`).
5. Out-of-threshold HMS records are retained with null station ID; forest/GACC attribution is separately based on `within` (`:1150-1213`).
6. Fire-day aggregation is by station/date; mart starts from weather and left joins it (`:1268-1293`, `:1494-1588`).

## Unverified join risks

Current data validates key uniqueness and output counts, but does not recompute geometry joins. Forest/GACC boundary overlaps, HMS points on boundaries, multiple nearest stations/equidistance, station coverage outside polygons, CRS fidelity of Bronze geometry, and fan-out counts before tie resolution were **NOT MEASURED**. A successful join call is not proof of semantically correct assignment.
