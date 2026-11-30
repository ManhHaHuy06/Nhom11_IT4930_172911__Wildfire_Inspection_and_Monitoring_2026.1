# 03 — Bronze Schema and Data Dictionary

## Method

Parquet schemas were read from Parquet footers with PyArrow; Bronze HMS annual Parquets were also full-scanned in 50,000-row batches. Vector source properties were not parsed directly in this Phase; NetCDF internals and raster pixels were not read. Therefore this is an evidence-limited dictionary, not a complete semantic dictionary. `nullable` is physical schema metadata; observed nulls are separate. No units are inferred from field names.

## NOAA HMS normalized Bronze Parquet

Source: `data/bronze/noaa_hms/noaa_hms_{2023,2024}.parquet`; n=1,737,268 (2023) and 2,528,167 (2024), full scan. Bronze has no stable native detection key in this schema; row grain is normalized HMS point observation after crawler filters/dedup (CODE VERIFIED; source identity not independently verified).

| Field | Arrow type | Schema nullable | Observed nulls | Meaning / unit evidence |
|---|---|---:|---:|---|
| `date` | timestamp[ns] | yes | 0 both years | Daily date derived from UTC observation datetime; code uses normalized naïve timestamp. |
| `datetime_utc` | timestamp[ns, UTC] | yes | 0 both | Observation time from HMS date/time fields; UTC by code. |
| `latitude` | double | yes | 0 both | Geometry latitude after EPSG:4326 reprojection; degrees implied by CRS. |
| `longitude` | double | yes | 0 both | Geometry longitude after EPSG:4326 reprojection; degrees implied by CRS. |
| `frp` | double | yes | 0 both | Source attribute normalized numeric. Unit **NOT VERIFIED**. Observed -999 sentinel-like value, interpretation unresolved. |
| `satellite` | string | yes | 0 both | Alias of source satellite/platform field; categorical value semantics not catalogued. |
| `method` | string | yes | 0 both | Source field; exact value dictionary not catalogued. |
| `ecosystem` | int32 | yes | 0 both | Source HMS attribute; code preserves it as provided; semantic codebook not inspected. |
| `source` | string | yes | 0 both | Crawler constant `NOAA_HMS`. |
| `source_year` | int64 | yes | 0 both | Annual bundle year inserted by crawler. |

Aliases for `confidence`, `instrument`, `daynight`, and `fire_id` are supported by crawler code but are absent from observed Parquet schema. `YearDay` and `Time` are source fields used to build time but not retained. The source shapefile's full field schema and CRS were not freshly read in this task.

## GridMET, LANDFIRE, vector and MTBS source schemas

| Asset | Observed structure | Types / units / grain | Status |
|---|---|---|---|
| GridMET `.nc` | 30 files named variable_year; HDF5 signature. | Variables/dimensions/types/fill attrs/time coordinate unavailable to direct reader. Silver audit reports units and conversion; see source EDA. Expected daily grid cell × date comes from code, not confirmed NetCDF schema. | Partial; internals NOT VERIFIED. |
| LANDFIRE `.tif` | 109 extracted, 109 clipped, 109 tree-only. TIFF tags available. | GeoTIFF dimensions and pixel scale 30×30, nodata -9999; pixel type/class values not profiled. Per-forest raster. | Metadata-only, no pixel schema distribution. |
| USFS/GACC GeoJSON | 2 Bronze GeoJSON, plus original USFS shapefile ZIP. | Feature properties and geometry types/CRS not freshly catalogued. Silver transform expects geometry and candidate ID/name fields; resulting Silver IDs are strings. | Source property schema NOT VERIFIED. |
| MTBS nested ZIP | Outer archive contains one inner ZIP. | Inner shapefile fields/types, geometry and temporal grain not read. Silver code reads shapefile and preserves its attributes plus `source_archive`. | NOT VERIFIED beyond outer listing and Silver audit count. |

## Transform-created fields (code facts)

- HMS Silver: `detection_id` hash over date/time/coordinates/FRP/satellite/method; `distance_m`, station-match method/status, `station_id`, `forest_id`, `gacc_id`, and constant source. This is downstream, not a Bronze column (`src/build_silver.py:1134-1237`).
- LANDFIRE/station: `station_key` formatted longitude/latitude, hash-based `station_id`, and `tree_cover_pct = landfire_value - 100`; landcover fact includes year 2024, point-sampling method and EVC code-set label (`:568-607`).
- Weather: daily date key, 15 configured variables, weather missing/completeness counts, cross-variable QC flags and IQR outlier flags (`:870-1016`, `:681-777`).
- Source and output columns for each Silver table are catalogued in `reports/eda/schema_profiling/schema_catalog.csv`; use it for exact observed Silver schema.

Semantic notes: HMS is hotspot detection evidence, not a complete fire census; no detection is not a no-fire fact. LANDFIRE is a 2024 reference layer, not a daily observation. MTBS perimeter output is separate from daily station labels.
