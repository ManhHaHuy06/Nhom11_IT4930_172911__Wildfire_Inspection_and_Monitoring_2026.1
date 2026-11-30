# Hướng dẫn vận hành local hiện tại (được tái dựng tĩnh)

Tài liệu này mô tả thứ tự code và điều kiện, **không phải lệnh chạy an toàn đã kiểm thử**. Không có script nào được thực thi trong cuộc kiểm toán. Runner có stale source call; root `AGENTS.md` cấm khôi phục nguồn đã retire. Vì vậy không chạy `run_pipeline.py` hoặc crawler/builders chỉ dựa vào tài liệu này.

| Thứ tự logic | Giai đoạn / entry point | Inputs → outputs | Ghi chú |
|---:|---|---|---|
| 1 | `src/crawl_geography.py` | USFS/GACC → `data/bronze/geography/` | network + ghi dữ liệu |
| 2 | `src/crawl_gridmet.py` | annual variable NetCDF → `data/bronze/gridmet/` | tải/skip/re-download |
| 3 | `src/crawl_noaa_hms.py` | annual archives → normalized Parquet `data/bronze/noaa_hms/` | năm cấu hình |
| 4 | `src/crawl_landfire.py` | AOIs/jobs → raster assets `data/bronze/landfire/` | network, long jobs, file writes |
5 | `src/validate_bronze.py` | Bronze assets → preflight status | annual HMS path reads rows |
| 6 | `src/build_silver.py` | Bronze → Silver dimensions/facts/mart/quarantine | write/replace outputs; resume behavior |
| 7 | `build_silver_dashboard_extension.py` | Silver geography/station → `silver/dashboard_v2/` | separate, not base runner step |
| 8 | `gold_pipeline.py` | Silver → Gold dashboard + ML | separate CLI; resume/audit flags |
| 9 | `build_gold_serving.py` | Silver dashboard extension + predictions → Gold serving_v2 | separate; prediction rollups conditional |
| 10 | training/eval/inference/dashboard | Gold/model → metrics, prediction output, UI | distinct scripts; not part of data builder |

The flow above is SOURCE-CODE VERIFIED from entry points and calls, not run history. Exact CLI args should be read from each script before an authorized future run. Do not put actual secret/env values in command history or docs. `src/config.py` supports paths/date/bbox overrides; `.env` values were not read.

**Safe audit action:** inspect source, existing reports/manifests, and Parquet metadata. **Not performed:** crawl, preflight, Silver/Gold build, training/evaluation/inference, Streamlit launch. A future runnable guide requires explicit code review/removal of the retired call and separate authorization to run write-capable stages.
