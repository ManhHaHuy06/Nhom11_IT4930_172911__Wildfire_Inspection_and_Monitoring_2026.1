# EDA knowledge base đã có

Tài liệu này tổng hợp kết quả **đã ghi nhận** trong repository; số liệu không được coi là tự động cập nhật. Mốc hiện tại của các lần scan được ghi trong từng report, phần lớn 2026-11-17/18. Phân biệt: EDA reports = kết quả scan/profiling; code = intended logic; không có pipeline replay.

## Nguồn và Silver

- Bronze inventory: 1,059 files / 15.39 GB theo `reports/eda/bronze/01_BRONZE_DATA_INVENTORY.md`.
- HMS normalized Bronze: 4,265,435 rows, 10 fields, không thấy null ở scan, FRP min chứa -999; full scan theo report.
- LANDFIRE: metadata-only raster inventory; 30m scale, nodata tag -9999; pixel distributions chưa scan.
- GridMET NetCDF internals chưa xác minh do reader stack không sẵn trong lần đó.
- Silver 36,276 stations, 731 dates, 26,517,756 weather/mart rows, 4,265,435 detection rows, 30,536 station-fire-day rows, 36,276 landcover rows. Đây là report snapshots.
- HMS-to-station: 572,770 attributed; 3,692,665 station NULL; forest NULL 3,183,353; GACC NULL 617,987. Quarantine FRP negative 666,249 reported. Distinct concepts, not all “dropped”.
- Silver schema/key/grain/source metadata: [schema profiling index](../../reports/eda/schema_profiling/01_SCHEMA_CATALOG.md), [profile](../../reports/eda/schema_profiling/02_DATA_PROFILING.md), [key validation](../../reports/eda/schema_profiling/03_KEY_AND_GRAIN_VALIDATION.md), [source metadata](../../reports/eda/schema_profiling/04_SOURCE_METADATA.md).

## Gold

Current directory scan: 18 Parquet outputs, 69,431,025 rows summed by artifact; no GeoJSON. PyArrow 26.0.1 scanned in 65,536-row batches. Feature parquet 26,046,168 × 221; label positive rate 0.46345%; all current saved ML rows report seven future days. Prediction detail 12,805,428 rows, risk-score scan range 0.000117–0.999575, mean 0.237 (descriptive score distribution, not calibration). Gold file counts/schema/known unmeasured fields are in [Gold EDA](../../reports/eda/gold/04_GOLD_EDA_AND_DATA_QUALITY.md).

## Method and cautions

- Full scans, metadata-only checks and projections are explicitly distinguished inside each linked EDA report.
- Exact percentiles, correlations, high-cardinality distinct counts and full candidate uniqueness were not measured for every Gold field/table.
- Prior `gold_structure_report.json` is stale relative to refreshed current filesystem; current Parquet scan and Gold architecture Markdown supersede it for inventory.
- EDA profile snapshots do not establish causal impact, ground truth, calibration, or future data coverage.
- Do not replace missing measures with zero or remove outliers merely from these reports; transformations are governed by source code.
