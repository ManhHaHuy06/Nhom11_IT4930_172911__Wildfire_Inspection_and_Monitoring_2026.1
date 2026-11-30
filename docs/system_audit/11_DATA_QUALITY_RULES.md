# Data Quality rules và hiện trạng kiểm soát

| Loại | Quy tắc hiện tại (source evidence) | Hành động khi fail | Coverage/giới hạn |
|---|---|---|---|
| Schema | Bronze preflight kiểm tra required files/vars/columns; Silver output checks | raise/warn tùy rule | `src/validate_bronze.py:12-57`; không chạy lần này |
| Type | parse HMS time/coordinates, cast source columns; NetCDF extraction casts | invalid parse thường quarantine/filter theo code | không quy mọi parse failure thành cùng loại |
| Range | bbox filter, HMS coords/date; weather variable domain constraints | source filter hoặc quarantine/null offending measure | không phải thống kê outlier |
| Null | HMS null date/coords dropped in Bronze normalization; weather nulls preserved; unmatched attribution null | khác nhau theo stage | HMS filter applies before Bronze output |
| Uniqueness | HMS exact row dedup; Silver detection duplicate check; station/date weather duplicate key checks; dimension key checks | duplicate rows quarantined / output validations | not all keys have a stable source identity |
| Referential | station FK checks for weather/mart; orphan records quarantined | quarantine/validation error | scope follows actual checks |
| Spatial | geometry validity repair; polygon clipping; station `within`; raster sample; point-to-station nearest ≤2km | repair, exclude from station set, or unmatched NULL | no silent equivalence between unmatched and filtered |
| Temporal | date parse, range/year filter, date dimension; ML 7 history/future row availability | invalid dates quarantine/filter; ML rows lacking window excluded | consecutive-date guarantee needs validation |
| Business | FRP<0 review/quarantine and NULL; weather consistency flags | quarantine/review; preserve event/station-day where code says so | -999 included as negative sentinel, not specific-only test |
| ML | target future HMS occurrence, windows and train allowlist | rows lacking windows omitted; predictor allowlist excludes support fields | HMS absence is not wildfire absence |
| Gold consistency | builder checks required inputs/artifact metadata; serving validation file exists | exceptions/report status | old snapshots may not match current files |

## Distinctions that must be preserved

`NULL` = no value stored; unmatched spatial/join row = join did not assign a key; filtered row = fails explicit predicate; duplicate = repeated according to defined key/rows; quarantined = retained separately for review; no input coverage = no source observation. None alone implies “no fire” or “zero”.

Source references: `src/build_silver.py:234-303,681-779,835-850,966-1016,1100-1237,1268-1293,1660-1738`; `gold_pipeline.py:94-210,238-385`; `build_gold_serving.py:39-321`; source EDA details in `reports/eda/bronze/04_BRONZE_DATA_QUALITY.md`, `08_FILTER_CLEANING_AND_QUARANTINE.md` and `reports/eda/gold/04_GOLD_EDA_AND_DATA_QUALITY.md`. No validation script was executed.
