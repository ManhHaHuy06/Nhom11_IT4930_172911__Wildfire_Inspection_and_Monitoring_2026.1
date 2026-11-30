# Đặc tả nguồn dữ liệu

**Hiện hành theo root `AGENTS.md`:** GridMET, NOAA HMS, LANDFIRE, USFS Forest boundaries, GACC boundaries. Năm dòng nguồn logic trong bảng dưới; USFS và GACC là hai dataset geography riêng. Dòng đã nghỉ hưu không được đưa vào catalog hiện hành.

| Nguồn | Vai trò/định dạng | Thu thập và Bronze | Schema/đơn vị/grain được xác minh | Hạn chế |
|---|---|---|---|---|
| GridMET | Daily gridded meteorology; annual NetCDF theo biến/năm | `src/crawl_gridmet.py`; `data/bronze/gridmet/` | Code cấu hình 15 variables (`tmmx,tmmn,pr,rmax,rmin,sph,srad,vs,bi,fm100,fm1000,erc,etr,pet,vpd`) và năm 2023–24. Silver lấy native grid coordinates và daily values. NetCDF coordinate/units/fill/CRS chưa xác minh trực tiếp trong EDA report. | Không được tự gán đơn vị cho mọi biến; weather variables được chuyển đổi riêng trong Silver chỉ khi code/attrs chứng minh. |
| NOAA HMS | Hotspot/detection; annual ZIP đầu vào, normalized annual Parquet Bronze | `src/crawl_noaa_hms.py`; `data/bronze/noaa_hms/` | Schema normalized gồm date/datetime_utc, lat/lon, FRP, satellite/method/source, ecosystem; annual rows được báo cáo 1,737,268 (2023) và 2,528,167 (2024). Code parse YearDay + HHMM UTC, aliases fields và filters. | Không có stable native ID được xác minh; FRP sentinel -999 hiện diện. HMS không phải ground truth đầy đủ cháy. |
| LANDFIRE | EVC raster; ZIP jobs → extracted/clipped/tree-only TIFF | `src/crawl_landfire.py`; `data/bronze/landfire/` | Code cấu hình LF2024_EVC và tree class codes 110–199; tạo raster theo AOI/forest. Metadata report thấy 30m cell scale, NoData tag -9999 (EDA-reported). Pixel distribution không quét. | Version/year specific; manifest ghi 109 successful, 6 failed; không suy ra toàn bộ forest coverage chỉ từ đó. |
| USFS | Forest polygons; GeoJSON/Shapefile ZIP | `src/crawl_geography.py`; `data/bronze/geography/` | Raw/repaired geography, CRS normalization và geometry repair ở crawler/Silver. EDA báo 112 input → 109 dissolved forest IDs ở Silver. | Polygon validity/coverage thay đổi qua repair/dissolve; geometry cần kiểm tra bằng dữ liệu cụ thể. |
| GACC | Geographic Area Coordination Center polygons; GeoJSON/ArcGIS | `src/crawl_geography.py`; `data/bronze/geography/` | EDA báo 10 input features, 2 repaired, 9 dissolved outputs; code treats as separate polygon layer. | Forest↔GACC many-to-many; không áp đặt 1:1. |

## Crawler/config evidence

- `src/config.py:1-75` định nghĩa paths, dates 2023-01-01..2024-12-31, bbox mặc định, source URLs/layer IDs và LANDFIRE request settings. Đây là default code, env có thể override; không đọc secret values.
- Crawler modules: GridMET (`src/crawl_gridmet.py:8-38`), HMS (`src/crawl_noaa_hms.py:31-332`), geography (`src/crawl_geography.py:24-132`), LANDFIRE (`src/crawl_landfire.py:89-609`). Chi tiết cơ chế tại [03_CRAWLING_AND_INGESTION.md](03_CRAWLING_AND_INGESTION.md).
- Các endpoint/URL được nêu trong code là cơ chế hiện tại được cấu hình, không chứng minh endpoint luôn sẵn sàng.

## Chưa xác minh

GridMET coordinate arrays, time convention, units/fill values/CRS; LANDFIRE pixel value distributions và coverage theo polygon; geometry-level USFS/GACC bounds hiện thời; đầy đủ lineage trường nguồn cho từng biến thể schema HMS giữa năm. Xem `reports/eda/bronze/02_BRONZE_SOURCE_EDA.md`, `03_BRONZE_SCHEMA_AND_DATA_DICTIONARY.md`, `04_BRONZE_DATA_QUALITY.md`.
