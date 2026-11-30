# Gold Dashboard and serving specification

Dashboard consumes both legacy `data/gold/dashboard/`, serving-v2 `data/gold/serving_v2/`, and selected Silver dashboard assets, as wired in `wildfire_dashboard.py:68-82` and page queries. Gold is split into detailed event outputs and precomputed daily/monthly/overview products.

## Current physical tables

| Group/table | Rows × columns | Grain/use |
|---|---:|---|
| `gold_fire_hotspots` | 4,265,435 × 17 | event-level map points |
| `gold_fire_daily` | 731 × 8 | date-level fire totals |
| `gold_fire_forest_daily` | 13,972 × 7 | forest/date fire counts/metrics |
| `gold_fire_gacc_daily` | 6,305 × 7 | GACC/date fire counts/metrics |
| `gold_weather_forest_daily` | 79,679 × 20 | forest/date weather summary |
| `gold_forest_monthly` | 2,616 × 15 | forest/month metrics |
| `gold_region_daily` | 6,579 × 59 | region/date serving record |
| `gold_forest_daily` | 79,679 × 59 | forest/date serving record |
| `gold_station_latest` | 36,276 × 25 | latest station state snapshot |
| `gold_region_overview` | 9 × 12 | one region overview row |
| `gold_forest_overview` | 109 × 10 | one forest overview row |
| `gold_system_overview` | 1 × 10 | system overview |
| `gold_region_monthly` | 216 × 13 | region/month |
| `gold_prediction_region` | 3,177 × 12 | region/run/time prediction aggregate |
| `gold_prediction_forest` | 38,477 × 12 | forest/run/time prediction aggregate |
| `gold_prediction_station_historical` | 12,805,428 × 15 | station/run/date detail |

All counts are **EDA-REPORTED** from current Parquet batch scan recorded in `reports/eda/gold/01_GOLD_ARCHITECTURE_AND_INVENTORY.md`; not query execution by serving builder. Full per-column schema/types/nullable is in [column dictionary CSV](../../reports/eda/gold/outputs/gold_column_dictionary.csv). Current filesystem had no Gold GeoJSON; stale structure JSON must not be used for current inventory.

## Transform and consumer

- Legacy Gold (`gold_pipeline.py`) projects detections to hotspot details and makes date, forest-date, GACC-date, forest weather daily, and forest-month products.
- Serving-v2 (`build_gold_serving.py`) creates weather/fire region and forest daily tables, station-latest, overview/monthly tables, and optionally region/forest prediction rollups when prediction detail is present.
- Weather is aggregated through station-region mapping; fire detection carries forest/GACC attribution from Silver. Date spines and LEFT enrichment keep dates/entities even without matching fire rows where SQL establishes that behavior. Dashboard may apply display-time grouping/filtering on queried datasets; it does not exclusively rely on a single serving table.
- `gold_station_latest` is a latest snapshot by station selected with row-number ordering. Prediction detail is historical run-specific. Region/forest prediction outputs aggregate scores and threshold/risk counts; score is not calibrated probability.

Dashboard files are read via DuckDB SQL in app code; environment availability is not a statement about user machine. The exact UI routes and query code are in `wildfire_dashboard.py`; no Streamlit app was run. Current Gold physical tables and full aggregation details: [Gold Dashboard EDA](../../reports/eda/gold/06_GOLD_DASHBOARD_AND_SERVING_ANALYSIS.md).
