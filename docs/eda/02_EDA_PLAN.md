# 02. Kế hoạch EDA

## Phase 0 – Repository discovery
Đọc README, AGENTS, config, requirements, Docker, pipeline. Xác định root dữ liệu, mount/volume, local/container/remote. Không in secrets. Tạo repository inventory.

## Phase 1 – Data inventory
Theo Bronze/Silver/Gold: file count, extension, size, partition, manifest, bảng, phiên bản, file rỗng/không đọc được. Tạo `file_inventory.csv`, `table_inventory.csv`, `inventory_summary.md`.

## Phase 2 – Schema, grain, data dictionary
Với mỗi bảng: schema, types, nullable, row count, candidate keys, duplicate key rate, grain, min/max, distinct, examples an toàn. Chỉ ghi đơn vị khi có bằng chứng. Tạo schema catalog, data dictionary, grain/key report.

## Phase 3 – Data quality
Missing/null/blank; duplicate rows/business keys; cast failures; domain/range; invalid coordinates; temporal gaps; CRS/geometry; referential integrity; join cardinality; partition completeness; outliers. Mỗi rule ghi logic, số vi phạm, tỷ lệ, ví dụ, severity và đề xuất (không tự sửa).

## Phase 4 – Univariate
Numeric: count/null/mean/std/min/quantiles/median/max/histogram. Categorical: frequency/distinct/rare/unknown. Datetime: coverage/frequency/gaps. Geospatial: bounds/CRS/geometry validity.

## Phase 5 – Multivariate/domain
Pearson/Spearman với n và cách xử lý missing; season/month/day-of-year; GACC/Forest/station comparisons sau khi join được xác minh; weather-HMS mô tả; landcover/fuel. Không kết luận nhân quả.

## Phase 6 – Temporal
Coverage theo ngày/tháng/năm; counts theo vùng; station-day gaps; seasonality; cùng tháng qua năm; source/version shifts; leakage theo timestamp dự báo.

## Phase 7 – Spatial
CRS, bounds, invalid geometry, station distribution, station ngoài polygon, overlaps, boundary matches, HMS/LANDFIRE coverage. Ghi rõ số điểm hiển thị và aggregation.

## Phase 8 – Cross-layer validation
Bronze↔Silver↔Gold: row/key coverage, aggregates, transformations, missing/duplication/unit changes. Không kỳ vọng row counts bằng nhau nếu grain khác nhau.

## Phase 9 – Báo cáo
Executive summary; scope/method; lineage; inventory/dictionary; quality; univariate/temporal/spatial/multivariate; findings; limitations; recommendations; SQL/scripts/environment.

Ưu tiên P0 inventory/schema/grain/key; P1 quality/cross-layer; P2 temporal/spatial/univariate; P3 multivariate/report. Không bỏ P0/P1.
