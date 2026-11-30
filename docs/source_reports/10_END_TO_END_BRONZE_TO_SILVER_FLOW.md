# 10 — End-to-End Bronze to Silver Flow

The diagram follows active source code; it does not imply all crawler stages were run during this EDA. The dashboard extension is separate from `run_pipeline.py`.

```mermaid
flowchart TD
  RUN[run_pipeline.py:18-63]
  RUN --> CRAWL[Optional acquisition stages]
  CRAWL --> GEO[src/crawl_geography.py]
  CRAWL --> GRID[src/crawl_gridmet.py]
  CRAWL --> HMS[src/crawl_noaa_hms.py]
  CRAWL --> LF[src/crawl_landfire.py]
  CRAWL --> MT[src/crawl_mtbs.py optional]
  GEO --> USFS[data/bronze/geography/usfs_forests_repaired.geojson]
  GEO --> GACC[data/bronze/geography/gacc.geojson]
  GRID --> NC[data/bronze/gridmet/{variable}_{year}.nc]
  HMS --> HZIP[data/bronze/noaa_hms/hms_fire{year}.zip]
  HZIP --> HPARQ[data/bronze/noaa_hms/noaa_hms_{year}.parquet]
  LF --> RAWS[data/bronze/landfire/raw + extracted]
  RAWS --> CLIP[clipped EVC and tree_only per forest]
  MT --> MZIP[data/bronze/mtbs/*.zip]
  USFS --> BUILD[src/build_silver.py:1741-2081]
  GACC --> BUILD
  NC --> BUILD
  HPARQ --> BUILD
  CLIP --> BUILD
  MZIP --> BUILD
  BUILD --> DF[dimensions/dim_forest.geojson]
  BUILD --> DG[dimensions/dim_gacc.geojson + attributes]
  BUILD --> STA[dimensions/dim_station.parquet]
  CLIP --> LCV[facts/fact_landcover_station.parquet]
  NC --> W[facts/fact_weather_daily.parquet]
  STA --> W
  HPARQ --> DET[facts/fact_fire_detection.parquet]
  DF --> DET
  DG --> DET
  STA --> DET
  DET --> FD[integrated/fact_fire_station_daily.parquet]
  W --> MART[integrated/mart_station_daily.parquet]
  LCV --> MART
  FD --> MART
  MZIP --> MTFACT[facts/fact_mtbs_perimeter.geojson optional]
  STA --> EXT[build_silver_dashboard_extension.py separate/manual]
  DF --> EXT
  DG --> EXT
  EXT --> MAP[dashboard_v2 dim map and bridge outputs]
  EXT --> BRIDGE[bridge_forest_gacc.parquet]
```

## Execution and caveats

- `run_pipeline.py` calls geography, GridMET, HMS, LANDFIRE, optional MTBS, preflight, and core Silver build in that order. Existing sources may be skipped by crawler code. MTBS crawler is also a no-op if no existing ZIP and no URL configured.
- `src/build_silver.py` has resume/cache branches. Current stored Silver artifacts may be reused after physical schema/row checks; existing code and output alone do not prove current Bronze was reprocessed.
- `build_silver_dashboard_extension.py` has no caller in `run_pipeline.py`; current `data/silver/dashboard_v2/` outputs are lineage-consistent with it, but exact invocation history is not available from code alone.
- Forest-GACC bridge is in dashboard extension, not core Silver builder. Station-to-GACC uses point-within; forest-to-GACC uses polygon intersection. The two relationships are distinct.
- MTBS is a standalone perimeter output; no daily station mart edge is drawn because no such join exists in active code.
