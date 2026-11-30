# Silver → Gold transformation và lineage

Hai builder Gold độc lập được xác minh trong code: `gold_pipeline.py` tạo `dashboard/` và `ml/`; `build_gold_serving.py` tạo `serving_v2/`. Historical station inference được tạo bởi `run_historical_inference.py`, sau đó serving builder có thể aggregate prediction detail. Không có bằng chứng runner local gọi các bước Gold.

## Source mapping

| Gold output group | Silver input | Biến đổi / code |
|---|---|---|
| Legacy `gold_fire_hotspots` | `fact_fire_detection` | projection/normalization cho map; `gold_pipeline.py:238-385` |
| `gold_fire_daily`, `gold_fire_forest_daily`, `gold_fire_gacc_daily` | `fact_fire_detection` | group theo date, forest/date, GACC/date với detection counts/FRP stats |
| `gold_weather_forest_daily` | `mart_station_daily`, station geography/forest attribution | aggregate weather theo forest/date |
| `gold_forest_monthly` | daily forest weather/fire outputs | month-level aggregation |
| `gold_ml_station_day_features`, `gold_ml_label_index` | `mart_station_daily` | station/date rows, windows/lags/history and forward target; 7 history + 7 future rows rule |
| `gold_region_daily`, `gold_forest_daily` | mart, fact detection, dashboard-v2 region/forest/map, dim_date | station weather aggregation; fire daily grouping; join to date spine |
| serving overviews/monthly | region/forest daily outputs and dimensions | aggregate counts/means/percentiles and reporting-period summaries |
| prediction region/forest | historical station prediction detail + station map | risk score grouping by region/forest |
| prediction station | produced by inference script | per station/run/date predictions |

## Join and aggregation behavior

- Serving weather aggregates INNER JOIN `mart_station_daily` to `dim_station_region_map` on `station_id`, then exclude null region/GACC assignment. Rows without a map entry disappear from that region-based summary (source `build_gold_serving.py:98-192`). Map uniqueness is validated in code/EDA report, but output row cardinality must still be treated as join-sensitive.
- Daily fire counts group `fact_fire_detection` by available forest/GACC attribution and date; left joins to date spines retain dimension-date rows with no matching event. SQL determines where nulls remain vs aggregate zero; see exact SQL in builder.
- Forest/region daily and monthly summaries are precomputed. Monthly/overview means over daily means can be unweighted by station-day denominators; do not interpret as a weighted mean without code evidence.
- Legacy builder groups detection directly. `fact_fire_station_daily` is an input audited as required but not read into Gold transformations according to inspected SQL.
- `bridge_forest_gacc` is required by serving preflight but is not used by output SQL. This unused required dependency is a maintenance risk, not evidence it influences output.

## ML transformations

`gold_pipeline.py:238-385` forms per-station ordered windows over `mart_station_daily`: 7-row history (lags T-6 through T), rolling AVG/MIN/MAX/STDDEV_POP, last and delta (T minus T-6), month sine/cosine, fire-history fields and HMS-at-T fields. Label target is fire during T+1..T+7 with supporting future count/day fields. It filters rows lacking seven prior/future rows. “7 rows” is code behavior; it does not establish that all seven are consecutive calendar dates absent an explicit continuity condition.

## Current outputs and detailed proof

Current physical row/schema inventory is [Gold architecture report](../../reports/eda/gold/01_GOLD_ARCHITECTURE_AND_INVENTORY.md); SQL, exact joins and output contracts are detailed in [Gold transformation EDA](../../reports/eda/gold/03_SILVER_TO_GOLD_TRANSFORMATION_AND_JOINS.md) and [pipeline/code lineage](../../reports/eda/gold/07_GOLD_PIPELINE_AND_CODE_LINEAGE.md). Those EDA outputs were made by batch scans, not builder execution. No Gold table was regenerated.
