# Data lineage và dependency map

```mermaid
flowchart LR
  GM[GridMET annual NetCDF] --> CG[src/crawl_gridmet.py]
  HMS[NOAA HMS archive] --> CH[src/crawl_noaa_hms.py]
  GEO[USFS + GACC boundaries] --> CGE[src/crawl_geography.py]
  LF[LANDFIRE EVC] --> CLF[src/crawl_landfire.py]
  CG --> B[data/bronze/gridmet]
  CH --> B2[data/bronze/noaa_hms]
  CGE --> B3[data/bronze/geography]
  CLF --> B4[data/bronze/landfire]
  B --> V[validate_bronze preflight]
  B2 --> V
  B3 --> V
  B4 --> V
  V --> S[src/build_silver.py]
  B --> S
  B2 --> S
  B3 --> S
  B4 --> S
  S --> DIM[Silver dimensions + landcover]
  S --> WX[fact_weather_daily]
  S --> HMSF[fact_fire_detection]
  HMSF --> FD[fact_fire_station_daily]
  WX --> MART[mart_station_daily]
  FD --> MART
  DIM --> MART
  DIM --> EXT[manual Silver dashboard extension]
  MART --> LEG[gold_pipeline.py]
  HMSF --> LEG
  LEG --> ML[Gold ML features + labels]
  LEG --> OLD[Legacy dashboard Gold]
  MART --> SERV[build_gold_serving.py]
  HMSF --> SERV
  EXT --> SERV
  SERV --> DASH[Dashboard app]
  OLD --> DASH
  ML --> TRAIN[training/evaluation scripts]
  ML --> INF[historical inference]
  INF --> PRED[station prediction detail]
  PRED --> SERV
```

Sơ đồ thể hiện code dependencies, không khẳng định lệnh chạy tự động. Base Silver runner và extension/Gold là các entrypoint riêng. Current flow deliberately contains only sources accepted by root agent guidance.

## Dependency specifics

- GridMET grid-cell selection is spatially limited to USFS forest polygons and LANDFIRE EVC tree-code sample; station is not every grid cell.
- HMS events independently receive spatial forest/GACC attribution and nearest station within 2 km; LEFT/unmatched attribution may remain NULL.
- Forest-GACC bridge is many-to-many; station-region map is a distinct station assignment. Do not join bridge to facts without cardinality control.
- Mart is weather-led: weather station/day is enriched by landcover and fire-day facts, so missing fire match is not proof no wildfire.
- Gold ML consumes mart; Gold event/dashboard outputs consume HMS fact and geography; serving aggregates also need extension mapping and optional predictions.

Detailed edges and line references: [05 Bronze→Silver](05_BRONZE_TO_SILVER_TRANSFORMATION.md), [07 Silver→Gold](07_SILVER_TO_GOLD_TRANSFORMATION.md), and prior EDA lineage reports under `reports/eda/`.
