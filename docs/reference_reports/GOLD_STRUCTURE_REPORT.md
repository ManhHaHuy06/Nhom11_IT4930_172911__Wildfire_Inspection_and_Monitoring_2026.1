# GOLD LAYER STRUCTURE AUDIT

- Generated: 2026-11-14T03:56:45.724570+07:00
- Gold root: `C:\Users\admin\Downloads\wildfire_bronze_silver_bronze_to_silver_complete\data\gold`
- Parquet files: 18
- GeoJSON files: 1
- JSON files: 8
- Total files: 31
- Total size: 7.72 GB

> This report describes files found on disk. It does not infer undocumented business definitions or relationships.

## 1. File inventory

| File | Format | Rows / Features | Columns | Size |
|---|---:|---:|---:|---:|
| `dashboard/gold_fire_daily.parquet` | Parquet | 731 | 8 | 22.67 KB |
| `dashboard/gold_fire_forest_daily.parquet` | Parquet | 13972 | 7 | 221.11 KB |
| `dashboard/gold_fire_gacc_daily.parquet` | Parquet | 6305 | 7 | 124.17 KB |
| `dashboard/gold_fire_hotspots.parquet` | Parquet | 4265435 | 17 | 96.22 MB |
| `dashboard/gold_forest_monthly.parquet` | Parquet | 2616 | 15 | 140.06 KB |
| `dashboard/gold_weather_forest_daily.parquet` | Parquet | 79679 | 20 | 5.84 MB |
| `gold.duckdb` | DUCKDB | — | — | 12.00 KB |
| `gold_serving_v2_manifest.json` | JSON | — | — | 3.85 KB |
| `ml/gold_ml_label_index.parquet` | Parquet | 26046168 | 8 | 1.69 MB |
| `ml/gold_ml_station_day_features.parquet` | Parquet | 26046168 | 221 | 6.35 GB |
| `reports/gold_manifest.json` | JSON | — | — | 5.62 KB |
| `reports/gold_pipeline.log` | LOG | — | — | 4.60 KB |
| `reports/gold_validation_report.json` | JSON | — | — | 1.64 KB |
| `reports/silver_audit.json` | JSON | — | — | 34.83 KB |
| `reports/silver_null_profile_full.csv` | CSV | — | — | 3.74 KB |
| `serving_v2/gold_forest_daily.parquet` | Parquet | 79679 | 59 | 9.76 MB |
| `serving_v2/gold_forest_overview.parquet` | Parquet | 109 | 10 | 7.67 KB |
| `serving_v2/gold_mtbs_perimeters.geojson` | GeoJSON | — | — | 1.16 GB |
| `serving_v2/gold_prediction_forest.parquet` | Parquet | 38477 | 12 | 796.51 KB |
| `serving_v2/gold_prediction_region.parquet` | Parquet | 3177 | 12 | 71.34 KB |
| `serving_v2/gold_region_daily.parquet` | Parquet | 6579 | 59 | 1.11 MB |
| `serving_v2/gold_region_monthly.parquet` | Parquet | 216 | 13 | 12.86 KB |
| `serving_v2/gold_region_overview.parquet` | Parquet | 9 | 12 | 2.72 KB |
| `serving_v2/gold_serving.duckdb` | DUCKDB | — | — | 268.00 KB |
| `serving_v2/gold_serving_v2_manifest.json` | JSON | — | — | 4.16 KB |
| `serving_v2/gold_serving_v2_validation.json` | JSON | — | — | 3.17 KB |
| `serving_v2/gold_station_latest.parquet` | Parquet | 36276 | 25 | 953.65 KB |
| `serving_v2/gold_system_overview.parquet` | Parquet | 1 | 10 | 1.54 KB |
| `serving_v2/prediction/gold_prediction_station_historical.parquet` | Parquet | 12805428 | 15 | 98.33 MB |
| `serving_v2/prediction/historical_inference_progress.json` | JSON | — | — | 677 B |
| `serving_v2/prediction/historical_inference_report.json` | JSON | — | — | 1.85 KB |

## 2. Parquet schemas

### `dashboard/gold_fire_daily.parquet`

- Rows: 731
- Columns: 8
- Row groups: 1
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `date` | `date32[day]` | True |
| 1 | `hms_detection_count` | `int64` | True |
| 2 | `matched_detection_count` | `int64` | True |
| 3 | `unmatched_detection_count` | `int64` | True |
| 4 | `stations_with_detection` | `int64` | True |
| 5 | `total_frp` | `double` | True |
| 6 | `mean_frp` | `double` | True |
| 7 | `max_frp` | `double` | True |

### `dashboard/gold_fire_forest_daily.parquet`

- Rows: 13,972
- Columns: 7
- Row groups: 1
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `date` | `date32[day]` | True |
| 1 | `forest_id` | `string` | False |
| 2 | `hms_detection_count` | `int64` | True |
| 3 | `stations_with_detection` | `int64` | True |
| 4 | `total_frp` | `double` | True |
| 5 | `mean_frp` | `double` | True |
| 6 | `max_frp` | `double` | True |

### `dashboard/gold_fire_gacc_daily.parquet`

- Rows: 6,305
- Columns: 7
- Row groups: 1
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `date` | `date32[day]` | True |
| 1 | `gacc_id` | `string` | False |
| 2 | `hms_detection_count` | `int64` | True |
| 3 | `stations_with_detection` | `int64` | True |
| 4 | `total_frp` | `double` | True |
| 5 | `mean_frp` | `double` | True |
| 6 | `max_frp` | `double` | True |

### `dashboard/gold_fire_hotspots.parquet`

- Rows: 4,265,435
- Columns: 17
- Row groups: 17
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `detection_id` | `string` | False |
| 1 | `datetime_utc` | `timestamp[ns, tz=UTC]` | False |
| 2 | `date` | `date32[day]` | True |
| 3 | `latitude` | `double` | False |
| 4 | `longitude` | `double` | False |
| 5 | `frp` | `double` | True |
| 6 | `station_id` | `string` | True |
| 7 | `distance_m` | `double` | True |
| 8 | `station_match_method` | `string` | False |
| 9 | `station_match_status` | `string` | False |
| 10 | `forest_id` | `string` | True |
| 11 | `gacc_id` | `string` | True |
| 12 | `source` | `string` | False |
| 13 | `satellite` | `string` | False |
| 14 | `method` | `string` | False |
| 15 | `ecosystem` | `int32` | False |
| 16 | `source_year` | `int64` | False |

### `dashboard/gold_forest_monthly.parquet`

- Rows: 2,616
- Columns: 15
- Row groups: 1
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `year` | `int64` | False |
| 1 | `month` | `int64` | False |
| 2 | `forest_id` | `string` | False |
| 3 | `station_day_rows` | `int64` | True |
| 4 | `station_count` | `int64` | True |
| 5 | `avg_tmmx` | `double` | True |
| 6 | `max_tmmx` | `double` | True |
| 7 | `avg_pr` | `double` | True |
| 8 | `total_pr` | `double` | True |
| 9 | `avg_vpd` | `double` | True |
| 10 | `avg_erc` | `double` | True |
| 11 | `max_erc` | `double` | True |
| 12 | `avg_bi` | `double` | True |
| 13 | `hms_detection_count` | `double` | True |
| 14 | `hms_total_frp` | `double` | True |

### `dashboard/gold_weather_forest_daily.parquet`

- Rows: 79,679
- Columns: 20
- Row groups: 1
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `date` | `date32[day]` | False |
| 1 | `forest_id` | `string` | False |
| 2 | `station_count` | `int64` | True |
| 3 | `avg_tmmx` | `double` | True |
| 4 | `max_tmmx` | `double` | True |
| 5 | `avg_tmmn` | `double` | True |
| 6 | `avg_pr` | `double` | True |
| 7 | `total_pr` | `double` | True |
| 8 | `avg_rmax` | `double` | True |
| 9 | `avg_rmin` | `double` | True |
| 10 | `avg_vs` | `double` | True |
| 11 | `avg_vpd` | `double` | True |
| 12 | `avg_erc` | `double` | True |
| 13 | `max_erc` | `double` | True |
| 14 | `avg_bi` | `double` | True |
| 15 | `avg_fm100` | `double` | True |
| 16 | `avg_fm1000` | `double` | True |
| 17 | `avg_tree_cover_pct` | `double` | True |
| 18 | `avg_weather_qc_flag_count` | `double` | True |
| 19 | `complete_station_days` | `int64` | True |

### `ml/gold_ml_label_index.parquet`

- Rows: 26,046,168
- Columns: 8
- Row groups: 104
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `station_id` | `string` | False |
| 1 | `date` | `date32[day]` | False |
| 2 | `forest_id` | `string` | False |
| 3 | `y_fire_next_7d` | `int32` | False |
| 4 | `target_fire_days_7d` | `int64` | True |
| 5 | `target_hms_detection_count_7d` | `int64` | False |
| 6 | `history_days_available` | `int64` | False |
| 7 | `future_days_available` | `int64` | False |

### `ml/gold_ml_station_day_features.parquet`

- Rows: 26,046,168
- Columns: 221
- Row groups: 104
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `station_id` | `string` | False |
| 1 | `date` | `date32[day]` | False |
| 2 | `forest_id` | `string` | False |
| 3 | `latitude` | `double` | False |
| 4 | `longitude` | `double` | False |
| 5 | `landfire_value` | `int16` | False |
| 6 | `tree_cover_pct` | `int16` | False |
| 7 | `landfire_year` | `int64` | False |
| 8 | `weather_complete` | `bool` | False |
| 9 | `weather_missing_count` | `int64` | False |
| 10 | `weather_qc_flag_count` | `int64` | False |
| 11 | `tmmx_day_6` | `double` | True |
| 12 | `tmmx_day_5` | `double` | True |
| 13 | `tmmx_day_4` | `double` | True |
| 14 | `tmmx_day_3` | `double` | True |
| 15 | `tmmx_day_2` | `double` | True |
| 16 | `tmmx_day_1` | `double` | True |
| 17 | `tmmx_day_0` | `double` | False |
| 18 | `tmmx_mean7` | `double` | True |
| 19 | `tmmx_min7` | `double` | True |
| 20 | `tmmx_max7` | `double` | True |
| 21 | `tmmx_std7` | `double` | True |
| 22 | `tmmx_last` | `double` | False |
| 23 | `tmmx_delta7` | `double` | True |
| 24 | `tmmn_day_6` | `double` | True |
| 25 | `tmmn_day_5` | `double` | True |
| 26 | `tmmn_day_4` | `double` | True |
| 27 | `tmmn_day_3` | `double` | True |
| 28 | `tmmn_day_2` | `double` | True |
| 29 | `tmmn_day_1` | `double` | True |
| 30 | `tmmn_day_0` | `double` | False |
| 31 | `tmmn_mean7` | `double` | True |
| 32 | `tmmn_min7` | `double` | True |
| 33 | `tmmn_max7` | `double` | True |
| 34 | `tmmn_std7` | `double` | True |
| 35 | `tmmn_last` | `double` | False |
| 36 | `tmmn_delta7` | `double` | True |
| 37 | `pr_day_6` | `double` | True |
| 38 | `pr_day_5` | `double` | True |
| 39 | `pr_day_4` | `double` | True |
| 40 | `pr_day_3` | `double` | True |
| 41 | `pr_day_2` | `double` | True |
| 42 | `pr_day_1` | `double` | True |
| 43 | `pr_day_0` | `double` | False |
| 44 | `pr_mean7` | `double` | True |
| 45 | `pr_min7` | `double` | True |
| 46 | `pr_max7` | `double` | True |
| 47 | `pr_std7` | `double` | True |
| 48 | `pr_last` | `double` | False |
| 49 | `pr_delta7` | `double` | True |
| 50 | `rmax_day_6` | `double` | True |
| 51 | `rmax_day_5` | `double` | True |
| 52 | `rmax_day_4` | `double` | True |
| 53 | `rmax_day_3` | `double` | True |
| 54 | `rmax_day_2` | `double` | True |
| 55 | `rmax_day_1` | `double` | True |
| 56 | `rmax_day_0` | `double` | False |
| 57 | `rmax_mean7` | `double` | True |
| 58 | `rmax_min7` | `double` | True |
| 59 | `rmax_max7` | `double` | True |
| 60 | `rmax_std7` | `double` | True |
| 61 | `rmax_last` | `double` | False |
| 62 | `rmax_delta7` | `double` | True |
| 63 | `rmin_day_6` | `double` | True |
| 64 | `rmin_day_5` | `double` | True |
| 65 | `rmin_day_4` | `double` | True |
| 66 | `rmin_day_3` | `double` | True |
| 67 | `rmin_day_2` | `double` | True |
| 68 | `rmin_day_1` | `double` | True |
| 69 | `rmin_day_0` | `double` | False |
| 70 | `rmin_mean7` | `double` | True |
| 71 | `rmin_min7` | `double` | True |
| 72 | `rmin_max7` | `double` | True |
| 73 | `rmin_std7` | `double` | True |
| 74 | `rmin_last` | `double` | False |
| 75 | `rmin_delta7` | `double` | True |
| 76 | `sph_day_6` | `double` | True |
| 77 | `sph_day_5` | `double` | True |
| 78 | `sph_day_4` | `double` | True |
| 79 | `sph_day_3` | `double` | True |
| 80 | `sph_day_2` | `double` | True |
| 81 | `sph_day_1` | `double` | True |
| 82 | `sph_day_0` | `double` | False |
| 83 | `sph_mean7` | `double` | True |
| 84 | `sph_min7` | `double` | True |
| 85 | `sph_max7` | `double` | True |
| 86 | `sph_std7` | `double` | True |
| 87 | `sph_last` | `double` | False |
| 88 | `sph_delta7` | `double` | True |
| 89 | `srad_day_6` | `double` | True |
| 90 | `srad_day_5` | `double` | True |
| 91 | `srad_day_4` | `double` | True |
| 92 | `srad_day_3` | `double` | True |
| 93 | `srad_day_2` | `double` | True |
| 94 | `srad_day_1` | `double` | True |
| 95 | `srad_day_0` | `double` | False |
| 96 | `srad_mean7` | `double` | True |
| 97 | `srad_min7` | `double` | True |
| 98 | `srad_max7` | `double` | True |
| 99 | `srad_std7` | `double` | True |
| 100 | `srad_last` | `double` | False |
| 101 | `srad_delta7` | `double` | True |
| 102 | `vs_day_6` | `double` | True |
| 103 | `vs_day_5` | `double` | True |
| 104 | `vs_day_4` | `double` | True |
| 105 | `vs_day_3` | `double` | True |
| 106 | `vs_day_2` | `double` | True |
| 107 | `vs_day_1` | `double` | True |
| 108 | `vs_day_0` | `double` | False |
| 109 | `vs_mean7` | `double` | True |
| 110 | `vs_min7` | `double` | True |
| 111 | `vs_max7` | `double` | True |
| 112 | `vs_std7` | `double` | True |
| 113 | `vs_last` | `double` | False |
| 114 | `vs_delta7` | `double` | True |
| 115 | `bi_day_6` | `double` | True |
| 116 | `bi_day_5` | `double` | True |
| 117 | `bi_day_4` | `double` | True |
| 118 | `bi_day_3` | `double` | True |
| 119 | `bi_day_2` | `double` | True |
| 120 | `bi_day_1` | `double` | True |
| 121 | `bi_day_0` | `double` | False |
| 122 | `bi_mean7` | `double` | True |
| 123 | `bi_min7` | `double` | True |
| 124 | `bi_max7` | `double` | True |
| 125 | `bi_std7` | `double` | True |
| 126 | `bi_last` | `double` | False |
| 127 | `bi_delta7` | `double` | True |
| 128 | `fm100_day_6` | `double` | True |
| 129 | `fm100_day_5` | `double` | True |
| 130 | `fm100_day_4` | `double` | True |
| 131 | `fm100_day_3` | `double` | True |
| 132 | `fm100_day_2` | `double` | True |
| 133 | `fm100_day_1` | `double` | True |
| 134 | `fm100_day_0` | `double` | False |
| 135 | `fm100_mean7` | `double` | True |
| 136 | `fm100_min7` | `double` | True |
| 137 | `fm100_max7` | `double` | True |
| 138 | `fm100_std7` | `double` | True |
| 139 | `fm100_last` | `double` | False |
| 140 | `fm100_delta7` | `double` | True |
| 141 | `fm1000_day_6` | `double` | True |
| 142 | `fm1000_day_5` | `double` | True |
| 143 | `fm1000_day_4` | `double` | True |
| 144 | `fm1000_day_3` | `double` | True |
| 145 | `fm1000_day_2` | `double` | True |
| 146 | `fm1000_day_1` | `double` | True |
| 147 | `fm1000_day_0` | `double` | False |
| 148 | `fm1000_mean7` | `double` | True |
| 149 | `fm1000_min7` | `double` | True |
| 150 | `fm1000_max7` | `double` | True |
| 151 | `fm1000_std7` | `double` | True |
| 152 | `fm1000_last` | `double` | False |
| 153 | `fm1000_delta7` | `double` | True |
| 154 | `erc_day_6` | `double` | True |
| 155 | `erc_day_5` | `double` | True |
| 156 | `erc_day_4` | `double` | True |
| 157 | `erc_day_3` | `double` | True |
| 158 | `erc_day_2` | `double` | True |
| 159 | `erc_day_1` | `double` | True |
| 160 | `erc_day_0` | `double` | False |
| 161 | `erc_mean7` | `double` | True |
| 162 | `erc_min7` | `double` | True |
| 163 | `erc_max7` | `double` | True |
| 164 | `erc_std7` | `double` | True |
| 165 | `erc_last` | `double` | False |
| 166 | `erc_delta7` | `double` | True |
| 167 | `etr_day_6` | `double` | True |
| 168 | `etr_day_5` | `double` | True |
| 169 | `etr_day_4` | `double` | True |
| 170 | `etr_day_3` | `double` | True |
| 171 | `etr_day_2` | `double` | True |
| 172 | `etr_day_1` | `double` | True |
| 173 | `etr_day_0` | `double` | False |
| 174 | `etr_mean7` | `double` | True |
| 175 | `etr_min7` | `double` | True |
| 176 | `etr_max7` | `double` | True |
| 177 | `etr_std7` | `double` | True |
| 178 | `etr_last` | `double` | False |
| 179 | `etr_delta7` | `double` | True |
| 180 | `pet_day_6` | `double` | True |
| 181 | `pet_day_5` | `double` | True |
| 182 | `pet_day_4` | `double` | True |
| 183 | `pet_day_3` | `double` | True |
| 184 | `pet_day_2` | `double` | True |
| 185 | `pet_day_1` | `double` | True |
| 186 | `pet_day_0` | `double` | False |
| 187 | `pet_mean7` | `double` | True |
| 188 | `pet_min7` | `double` | True |
| 189 | `pet_max7` | `double` | True |
| 190 | `pet_std7` | `double` | True |
| 191 | `pet_last` | `double` | False |
| 192 | `pet_delta7` | `double` | True |
| 193 | `vpd_day_6` | `double` | True |
| 194 | `vpd_day_5` | `double` | True |
| 195 | `vpd_day_4` | `double` | True |
| 196 | `vpd_day_3` | `double` | True |
| 197 | `vpd_day_2` | `double` | True |
| 198 | `vpd_day_1` | `double` | True |
| 199 | `vpd_day_0` | `double` | False |
| 200 | `vpd_mean7` | `double` | True |
| 201 | `vpd_min7` | `double` | True |
| 202 | `vpd_max7` | `double` | True |
| 203 | `vpd_std7` | `double` | True |
| 204 | `vpd_last` | `double` | False |
| 205 | `vpd_delta7` | `double` | True |
| 206 | `month_sin` | `double` | True |
| 207 | `month_cos` | `double` | True |
| 208 | `fire_days_7d` | `double` | True |
| 209 | `fire_any_7d` | `int32` | True |
| 210 | `last_fire_date_asof_t` | `date32[day]` | True |
| 211 | `hms_detection_count_at_t` | `double` | True |
| 212 | `hms_total_frp_at_t` | `double` | True |
| 213 | `target_fire_days_7d` | `double` | True |
| 214 | `target_hms_detection_count_7d` | `double` | True |
| 215 | `future_days_available` | `int64` | True |
| 216 | `history_days_available` | `int64` | True |
| 217 | `y_fire_next_7d` | `int32` | True |
| 218 | `_future_n` | `int64` | True |
| 219 | `_history_n` | `int64` | True |
| 220 | `days_since_fire_asof_t` | `int64` | True |

### `serving_v2/gold_forest_daily.parquet`

- Rows: 79,679
- Columns: 59
- Row groups: 1
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `forest_id` | `string` | False |
| 1 | `forest_name` | `string` | False |
| 2 | `date` | `date32[day]` | False |
| 3 | `station_day_rows` | `int64` | True |
| 4 | `station_count` | `int64` | True |
| 5 | `complete_station_days` | `int64` | True |
| 6 | `avg_weather_qc_flag_count` | `double` | True |
| 7 | `avg_tmmx` | `double` | True |
| 8 | `min_tmmx` | `double` | True |
| 9 | `max_tmmx` | `double` | True |
| 10 | `avg_tmmn` | `double` | True |
| 11 | `min_tmmn` | `double` | True |
| 12 | `max_tmmn` | `double` | True |
| 13 | `avg_pr` | `double` | True |
| 14 | `min_pr` | `double` | True |
| 15 | `max_pr` | `double` | True |
| 16 | `avg_rmax` | `double` | True |
| 17 | `min_rmax` | `double` | True |
| 18 | `max_rmax` | `double` | True |
| 19 | `avg_rmin` | `double` | True |
| 20 | `min_rmin` | `double` | True |
| 21 | `max_rmin` | `double` | True |
| 22 | `avg_sph` | `double` | True |
| 23 | `min_sph` | `double` | True |
| 24 | `max_sph` | `double` | True |
| 25 | `avg_srad` | `double` | True |
| 26 | `min_srad` | `double` | True |
| 27 | `max_srad` | `double` | True |
| 28 | `avg_vs` | `double` | True |
| 29 | `min_vs` | `double` | True |
| 30 | `max_vs` | `double` | True |
| 31 | `avg_bi` | `double` | True |
| 32 | `min_bi` | `double` | True |
| 33 | `max_bi` | `double` | True |
| 34 | `avg_fm100` | `double` | True |
| 35 | `min_fm100` | `double` | True |
| 36 | `max_fm100` | `double` | True |
| 37 | `avg_fm1000` | `double` | True |
| 38 | `min_fm1000` | `double` | True |
| 39 | `max_fm1000` | `double` | True |
| 40 | `avg_erc` | `double` | True |
| 41 | `min_erc` | `double` | True |
| 42 | `max_erc` | `double` | True |
| 43 | `avg_etr` | `double` | True |
| 44 | `min_etr` | `double` | True |
| 45 | `max_etr` | `double` | True |
| 46 | `avg_pet` | `double` | True |
| 47 | `min_pet` | `double` | True |
| 48 | `max_pet` | `double` | True |
| 49 | `avg_vpd` | `double` | True |
| 50 | `min_vpd` | `double` | True |
| 51 | `max_vpd` | `double` | True |
| 52 | `hms_detection_count` | `int64` | True |
| 53 | `stations_with_detection` | `int64` | True |
| 54 | `unmatched_station_detections` | `int64` | True |
| 55 | `frp_observed_count` | `int64` | True |
| 56 | `total_frp` | `double` | True |
| 57 | `mean_frp` | `double` | True |
| 58 | `max_frp` | `double` | True |

### `serving_v2/gold_forest_overview.parquet`

- Rows: 109
- Columns: 10
- Row groups: 1
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `forest_id` | `string` | False |
| 1 | `forest_name` | `string` | False |
| 2 | `snapshot_date` | `date32[day]` | True |
| 3 | `station_count` | `int64` | True |
| 4 | `hms_detections_period` | `double` | True |
| 5 | `avg_erc_period` | `double` | True |
| 6 | `max_erc_period` | `double` | True |
| 7 | `avg_vpd_period` | `double` | True |
| 8 | `avg_tmmx_period` | `double` | True |
| 9 | `weather_completeness_ratio` | `double` | True |

### `serving_v2/gold_prediction_forest.parquet`

- Rows: 38,477
- Columns: 12
- Row groups: 1
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `forest_id` | `string` | False |
| 1 | `prediction_as_of_date` | `string` | False |
| 2 | `prediction_run_id` | `string` | False |
| 3 | `model_version` | `string` | False |
| 4 | `prediction_horizon_days` | `int64` | False |
| 5 | `station_count` | `int64` | True |
| 6 | `mean_risk_score` | `double` | True |
| 7 | `median_risk_score` | `float` | True |
| 8 | `p90_risk_score` | `float` | True |
| 9 | `max_risk_score` | `float` | True |
| 10 | `stations_over_threshold` | `int64` | True |
| 11 | `very_high_station_count` | `int64` | True |

### `serving_v2/gold_prediction_region.parquet`

- Rows: 3,177
- Columns: 12
- Row groups: 1
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `gacc_id` | `string` | False |
| 1 | `prediction_as_of_date` | `string` | False |
| 2 | `prediction_run_id` | `string` | False |
| 3 | `model_version` | `string` | False |
| 4 | `prediction_horizon_days` | `int64` | False |
| 5 | `station_count` | `int64` | True |
| 6 | `mean_risk_score` | `double` | True |
| 7 | `median_risk_score` | `float` | True |
| 8 | `p90_risk_score` | `float` | True |
| 9 | `max_risk_score` | `float` | True |
| 10 | `stations_over_threshold` | `int64` | True |
| 11 | `very_high_station_count` | `int64` | True |

### `serving_v2/gold_region_daily.parquet`

- Rows: 6,579
- Columns: 59
- Row groups: 1
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `gacc_id` | `string` | False |
| 1 | `gacc_name` | `string` | False |
| 2 | `date` | `date32[day]` | False |
| 3 | `station_day_rows` | `int64` | True |
| 4 | `station_count` | `int64` | True |
| 5 | `complete_station_days` | `int64` | True |
| 6 | `avg_weather_qc_flag_count` | `double` | True |
| 7 | `avg_tmmx` | `double` | True |
| 8 | `min_tmmx` | `double` | True |
| 9 | `max_tmmx` | `double` | True |
| 10 | `avg_tmmn` | `double` | True |
| 11 | `min_tmmn` | `double` | True |
| 12 | `max_tmmn` | `double` | True |
| 13 | `avg_pr` | `double` | True |
| 14 | `min_pr` | `double` | True |
| 15 | `max_pr` | `double` | True |
| 16 | `avg_rmax` | `double` | True |
| 17 | `min_rmax` | `double` | True |
| 18 | `max_rmax` | `double` | True |
| 19 | `avg_rmin` | `double` | True |
| 20 | `min_rmin` | `double` | True |
| 21 | `max_rmin` | `double` | True |
| 22 | `avg_sph` | `double` | True |
| 23 | `min_sph` | `double` | True |
| 24 | `max_sph` | `double` | True |
| 25 | `avg_srad` | `double` | True |
| 26 | `min_srad` | `double` | True |
| 27 | `max_srad` | `double` | True |
| 28 | `avg_vs` | `double` | True |
| 29 | `min_vs` | `double` | True |
| 30 | `max_vs` | `double` | True |
| 31 | `avg_bi` | `double` | True |
| 32 | `min_bi` | `double` | True |
| 33 | `max_bi` | `double` | True |
| 34 | `avg_fm100` | `double` | True |
| 35 | `min_fm100` | `double` | True |
| 36 | `max_fm100` | `double` | True |
| 37 | `avg_fm1000` | `double` | True |
| 38 | `min_fm1000` | `double` | True |
| 39 | `max_fm1000` | `double` | True |
| 40 | `avg_erc` | `double` | True |
| 41 | `min_erc` | `double` | True |
| 42 | `max_erc` | `double` | True |
| 43 | `avg_etr` | `double` | True |
| 44 | `min_etr` | `double` | True |
| 45 | `max_etr` | `double` | True |
| 46 | `avg_pet` | `double` | True |
| 47 | `min_pet` | `double` | True |
| 48 | `max_pet` | `double` | True |
| 49 | `avg_vpd` | `double` | True |
| 50 | `min_vpd` | `double` | True |
| 51 | `max_vpd` | `double` | True |
| 52 | `hms_detection_count` | `int64` | True |
| 53 | `stations_with_detection` | `int64` | True |
| 54 | `unmatched_station_detections` | `int64` | True |
| 55 | `frp_observed_count` | `int64` | True |
| 56 | `total_frp` | `double` | True |
| 57 | `mean_frp` | `double` | True |
| 58 | `max_frp` | `double` | True |

### `serving_v2/gold_region_monthly.parquet`

- Rows: 216
- Columns: 13
- Row groups: 1
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `gacc_id` | `string` | False |
| 1 | `gacc_name` | `string` | False |
| 2 | `year` | `int64` | False |
| 3 | `month` | `int64` | False |
| 4 | `hms_detection_count` | `double` | True |
| 5 | `station_count` | `int64` | True |
| 6 | `avg_tmmx` | `double` | True |
| 7 | `max_tmmx` | `double` | True |
| 8 | `avg_pr` | `double` | True |
| 9 | `monthly_sum_of_daily_station_means` | `double` | True |
| 10 | `avg_erc` | `double` | True |
| 11 | `max_erc` | `double` | True |
| 12 | `avg_vpd` | `double` | True |

### `serving_v2/gold_region_overview.parquet`

- Rows: 9
- Columns: 12
- Row groups: 1
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `gacc_id` | `string` | False |
| 1 | `gacc_name` | `string` | False |
| 2 | `snapshot_date` | `date32[day]` | True |
| 3 | `hms_detections_period` | `double` | True |
| 4 | `station_count` | `int64` | True |
| 5 | `station_detection_days` | `double` | True |
| 6 | `avg_erc_period` | `double` | True |
| 7 | `max_erc_period` | `double` | True |
| 8 | `avg_vpd_period` | `double` | True |
| 9 | `avg_tmmx_period` | `double` | True |
| 10 | `avg_pr_period` | `double` | True |
| 11 | `weather_completeness_ratio` | `double` | True |

### `serving_v2/gold_station_latest.parquet`

- Rows: 36,276
- Columns: 25
- Row groups: 1
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `station_id` | `string` | False |
| 1 | `forest_id` | `string` | False |
| 2 | `gacc_id` | `string` | True |
| 3 | `gacc_name` | `string` | True |
| 4 | `latitude` | `double` | False |
| 5 | `longitude` | `double` | False |
| 6 | `latest_data_date` | `date32[day]` | False |
| 7 | `tmmx` | `double` | False |
| 8 | `tmmn` | `double` | False |
| 9 | `pr` | `double` | False |
| 10 | `rmax` | `double` | False |
| 11 | `rmin` | `double` | False |
| 12 | `sph` | `double` | False |
| 13 | `srad` | `double` | False |
| 14 | `vs` | `double` | False |
| 15 | `bi` | `double` | False |
| 16 | `fm100` | `double` | False |
| 17 | `fm1000` | `double` | False |
| 18 | `erc` | `double` | False |
| 19 | `etr` | `double` | False |
| 20 | `pet` | `double` | False |
| 21 | `vpd` | `double` | False |
| 22 | `weather_complete` | `bool` | False |
| 23 | `weather_missing_count` | `int64` | False |
| 24 | `weather_qc_flag_count` | `int64` | False |

### `serving_v2/gold_system_overview.parquet`

- Rows: 1
- Columns: 10
- Row groups: 1
- Created by: `DuckDB version v2.0.0 (build d54cbbe3df)`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `snapshot_date` | `date32[day]` | True |
| 1 | `gacc_count` | `int64` | True |
| 2 | `hms_detections_period` | `double` | True |
| 3 | `station_detection_days` | `double` | True |
| 4 | `assigned_station_count` | `double` | True |
| 5 | `avg_erc_period` | `double` | True |
| 6 | `max_erc_period` | `double` | True |
| 7 | `avg_vpd_period` | `double` | True |
| 8 | `avg_tmmx_period` | `double` | True |
| 9 | `avg_pr_period` | `double` | True |

### `serving_v2/prediction/gold_prediction_station_historical.parquet`

- Rows: 12,805,428
- Columns: 15
- Row groups: 2605
- Created by: `parquet-cpp-arrow version 25.0.1`

| # | Column | Data type | Nullable |
|---:|---|---|---|
| 0 | `station_id` | `string` | True |
| 1 | `date` | `timestamp[ns]` | True |
| 2 | `forest_id` | `string` | True |
| 3 | `latitude` | `double` | True |
| 4 | `longitude` | `double` | True |
| 5 | `gacc_id` | `string` | True |
| 6 | `gacc_name` | `string` | True |
| 7 | `prediction_run_id` | `string` | True |
| 8 | `prediction_as_of_date` | `string` | True |
| 9 | `prediction_horizon_days` | `int64` | True |
| 10 | `model_version` | `string` | True |
| 11 | `risk_score` | `float` | True |
| 12 | `threshold` | `float` | True |
| 13 | `risk_flag_at_validation_threshold` | `bool` | True |
| 14 | `risk_level_display_band` | `string` | True |

## 3. GeoJSON files

Large GeoJSON files may be inventoried without fully parsing their feature collections to avoid excessive memory use.

### `serving_v2/gold_mtbs_perimeters.geojson`

- note: `"Large GeoJSON (>100 MB): not fully parsed to avoid high memory use."`

## 4. JSON metadata and reports

- `gold_serving_v2_manifest.json` — status: `None`, keys: `version, created_at_utc, region_definition, period, source_paths, existing_gold_modified, artifacts`
- `reports/gold_manifest.json` — status: `None`, keys: `gold_version, created_at_utc, silver_root, gold_root, config, source_fingerprints, artifacts, finished_at_utc`
- `reports/gold_validation_report.json` — status: `succeeded`, keys: `status, finished_at_utc, silver_mutated, gold_artifacts, silver_audit_file, manifest_file`
- `reports/silver_audit.json` — status: `None`, keys: `audit_version, created_at_utc, silver_root, silver_mutated, tables, checks, null_profile_full_scan, duplicate_file_candidates_not_deleted, interpretation`
- `serving_v2/gold_serving_v2_manifest.json` — status: `None`, keys: `version, created_at_utc, region_definition, period, source_paths, existing_gold_modified, artifacts, finished_at_utc`
- `serving_v2/gold_serving_v2_validation.json` — status: `succeeded`, keys: `status, created_at_utc, existing_gold_modified, region_daily_duplicate_keys, forest_daily_duplicate_keys, region_count, forest_count, station_count, unassigned_station_count, date_count, artifacts`
- `serving_v2/prediction/historical_inference_progress.json` — status: `succeeded`, keys: `status, started_at_utc, updated_at_utc, start_date, batch_rows, batch_number, scanned_input_rows, total_input_rows, scan_progress_percent, predicted_rows, prediction_rows_per_second, elapsed_seconds, elapsed_hhmmss, last_processed_date, output`
- `serving_v2/prediction/historical_inference_report.json` — status: `succeeded`, keys: `status, created_at_utc, started_at_utc, elapsed_seconds, elapsed_hhmmss, input, output, inference, quality, caveat, risk_bands, progress_file, progress_percent_semantics`

## 5. Interpretation and limitations

- Row counts and schemas are read from Parquet metadata.
- Null profiling is performed only when `--profile-values` is enabled.
- Distinct counts, uniqueness constraints, referential integrity, and business grain are not asserted by schema inspection alone.
- Large GeoJSON files are not fully parsed by default.
- Use the source pipeline definitions and validation reports to establish business meaning and relationships.
