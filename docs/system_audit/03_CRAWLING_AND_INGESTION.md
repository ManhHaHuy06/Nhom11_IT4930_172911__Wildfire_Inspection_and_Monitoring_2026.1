# Crawling và ingestion local

Không có scheduler được xác minh. Các crawler là script Python; `run_pipeline.py` gọi chúng theo thứ tự nhưng không được chạy trong kiểm toán. Invocation được nêu từ CLI/source, không phải xác nhận rằng lần chạy lại sẽ thành công.

## Crawler

| Nguồn | Thực thi | Input → output | Retry/skip/validation và giới hạn |
|---|---|---|---|
| GridMET | `src/crawl_gridmet.py:8-38` | URL theo variable/year → NetCDF trong Bronze và manifest | Mở/kiểm tra NetCDF và biến; hợp lệ + tồn tại thì skip; invalid artifact có thể tải lại/ghi đè. Không chạy để tránh network/write. |
| NOAA HMS | `src/crawl_noaa_hms.py:31-332` | NOAA annual bundle ZIP → normalized annual Parquet + manifests | Parse ngày `YYYYDDD`, giờ UTC, geometry → EPSG:4326, alias fields, drop null date/coords, bbox và year filter, exact row dedup. Không stable source ID được xác minh. |
| USFS/GACC | `src/crawl_geography.py:24-132` | ArcGIS/official ZIP → raw/repaired GeoJSON, GACC GeoJSON | Pagination/batching, CRS/geometry handling, fallback. Exact retry/status semantics phụ thuộc `src/common.py`; không chạy. |
| LANDFIRE | `src/crawl_landfire.py:89-609` | AOI forest polygons → LFPS jobs → downloaded ZIP/TIFF → clipped/tree-only raster, per-area status/manifest | Submit/poll/download, extract safely, reproject/clip, `all_touched=False`, tree code range 110–199. 109 success/6 failed theo manifest EDA report. |

`src/common.py:24-104` xây HTTP session retry (total/connect/read 5, backoff 1.2, status 429/500/502/503/504), streamed download `.part`, kiểm tra file rỗng/ZIP rồi replace; ZIP extraction kiểm tra integrity/path traversal. Code này có khả năng ghi file, vì thế không thực thi.

## Flow và thứ tự local

```mermaid
flowchart LR
  A[GridMET NOAA USFS GACC LANDFIRE] --> B[Python crawler modules]
  B --> C[data/bronze/* + manifests/logs]
  C --> D[src/validate_bronze.py preflight]
  D --> E[src/build_silver.py]
  E --> F[data/silver core]
  F --> G[build_silver_dashboard_extension.py thủ công]
  F --> H[gold_pipeline.py]
  G --> I[build_gold_serving.py]
  F --> I
```

**Cảnh báo vận hành:** `run_pipeline.py` còn gọi mã crawler retired-source. Root `AGENTS.md` quy định không phục hồi/đưa nguồn đó vào hiện trạng. Vì vậy không cung cấp “lệnh chạy lại toàn pipeline” như một hướng dẫn có thể thực thi; chỉ tham khảo thứ tự code. Cần xử lý code residue theo yêu cầu riêng trước khi chạy runner. Gold builder, extension, training/evaluation/inference/dashboard là các entry points độc lập, không được kiểm toán chạy.

## Bằng chứng vận hành

`run_pipeline.py:18-63` là runner và CLI; `src/config.py` cho phép override paths, dates, bbox; `src/validate_bronze.py:12-57` là preflight. Không xác minh được HTTP timeout cụ thể cho từng caller ngoài common utility, thông báo thành công ngoài logs/manifests hiện có, hoặc scheduler ngoài repo. `.env` không được đọc.
