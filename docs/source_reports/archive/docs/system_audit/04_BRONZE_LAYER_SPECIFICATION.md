# Đặc tả Bronze Layer

## Inventory hiện được báo cáo

Theo lần scan inventory ngày 2026-11-18 trong `reports/eda/bronze/01_BRONZE_DATA_INVENTORY.md`: 1,059 files / 15,389,823,213 bytes. Số này là EDA-reported snapshot, không bảo đảm giữ nguyên về sau. Cây nguồn:

```text
data/bronze/
├── geography/       # USFS/GACC boundary assets
├── gridmet/         # annual variable NetCDF
├── landfire/        # AOI, archives, TIFF stages, manifests/logs
├── manifests/       # download/source metadata
└── noaa_hms/        # archive + normalized annual Parquet
```

| Nhóm | Files / bytes (EDA-reported) | Dạng chính | Lưu ý |
|---|---:|---|---|
| geography | 3 / 472,504,235 | GeoJSON, ZIP | USFS/GACC; bản raw/repaired cần phân biệt |
| gridmet | 30 / 3,830,271,338 | NetCDF | 15 variables × 2 years theo tên cấu hình |
| landfire | 986 / 10,589,449,006 | TIFF, ZIP, sidecars, JSON/CSV | staged raster + status/log; không đồng nghĩa 986 rasters |
| manifests | 36 | JSON | retrieval/file metadata |
| noaa_hms | 4 / 497,581,500 | ZIP, Parquet, manifests | 2 annual normalized Parquets + archives |

Count/extension methodology is recorded in Bronze inventory report and CSV catalog. “Bronze” có cả raw archives và products đã normalize/stage; không phải mọi file là byte-identical raw source.

## Định dạng, grain và coverage

- GridMET Bronze: NetCDF per variable/year theo naming convention code; Silver extraction samples grid values by selected station/day. Dimensions/time/fill/CRS chưa verified trực tiếp.
- HMS Bronze Parquet: normalized detection event row; 2023+2024 reported total 4,265,435 rows, full scan. Có 10 fields; FRP includes -999; no nulls observed in fields per report. Count không chứng minh event uniqueness.
- Geography: polygon boundary features; CRS and geometry repair/normalization occur in crawler and downstream Silver; exact Bronze spatial extent not freshly profiled here.
- LANDFIRE: rasters by forest/AOI and processing stage. TIFF metadata scan reports 30m pixel scale, nodata -9999; 109 TIFF per stage stated in prior source report. Pixel counts/class histograms not read.

## Validation/manifests

`src/validate_bronze.py` checks selected file existence, CRS, GridMET variable presence, HMS required fields and LANDFIRE tree-only assets. Its annual HMS path reads data through pandas; this is code description, not executed. `src/common.py` creates download manifests with retrieval time, URL, bytes, SHA-256. Avoid publishing full URLs/credentials from manifests. Per-run status JSON/CSV reside in LANDFIRE directory.

Physical file formats and table schemas: [Bronze source EDA](../../reports/eda/bronze/02_BRONZE_SOURCE_EDA.md), [Bronze dictionary](../../reports/eda/bronze/03_BRONZE_SCHEMA_AND_DATA_DICTIONARY.md). All counts here are prior EDA snapshots; no new multi-GB ingest/scan was run for this audit.
