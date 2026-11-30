# 05. Công cụ cho EDA dữ liệu lớn

| Công cụ | Vai trò |
|---|---|
| DuckDB | SQL trực tiếp trên Parquet/CSV, profiling, aggregation |
| PyArrow | metadata/schema Parquet, Arrow |
| Pandas | bảng kết quả nhỏ, báo cáo |
| Polars | lazy scan/columnar nếu có lợi |
| Plotly | biểu đồ tương tác |
| Matplotlib | biểu đồ tĩnh |
| GeoPandas/Shapely | geometry và spatial joins |
| Rasterio/rioxarray | raster LANDFIRE |
| Jupyter | notebook có thể tái lập |

Không cài mọi thứ theo danh sách. Kiểm tra package hiện có trước.

## Quy tắc hiệu năng
- Parquet lớn: DuckDB `read_parquet`, chọn cột cần, filter partition sớm.
- `LIMIT` chỉ preview, không đại diện toàn bộ.
- Dùng sample có seed cho biểu đồ; lưu cách lấy mẫu.
- Aggregate trong DuckDB rồi mới chuyển sang Pandas/Plotly.
- Không export toàn bộ bảng lớn sang CSV để vẽ.
- Approximate quantile/histogram phải được ghi rõ.

## SQL mẫu – thay tên sau khi xác minh schema
```sql
DESCRIBE SELECT * FROM read_parquet('path/to/file.parquet');

SELECT COUNT(*) AS row_count
FROM read_parquet('path/to/file.parquet');

SELECT COUNT(*) AS n,
       COUNT(*) FILTER (WHERE metric IS NULL) AS n_null,
       COUNT(*) FILTER (WHERE metric = 0) AS n_zero
FROM read_parquet('path/to/file.parquet');

SELECT MIN(date_col), MAX(date_col), COUNT(DISTINCT date_col)
FROM read_parquet('path/to/file.parquet');

SELECT date_col, AVG(metric) AS metric_mean, COUNT(*) AS n
FROM read_parquet('path/to/file.parquet')
GROUP BY date_col ORDER BY date_col;
```
