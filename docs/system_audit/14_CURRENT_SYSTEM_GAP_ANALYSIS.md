# Gap analysis hiện trạng

Ưu tiên là đánh giá hướng xử lý, không thay đổi code. P0 = prerequisite trước pipeline mới; P1 = quan trọng; P2 = tối ưu sau.

| Ưu tiên | Hiện trạng và bằng chứng | Hạn chế / tác động | Hướng giải quyết đề xuất |
|---|---|---|---|
| P0 | Base runner gọi một crawler retired-source; `run_pipeline.py` | Có thể tái tạo/đòi input đã loại bỏ, trái trạng thái dataset hiện hành | Review và loại bỏ call theo change request; sau đó dry-run/test riêng được phê duyệt |
| P0 | Pipeline nhiều script local độc lập, không có orchestration implementation trong repo | Thứ tự, retry, dependency và rerun phụ thuộc người vận hành | Đặc tả DAG/task contracts trước khi triển khai orchestrator |
| P0 | Có thể overwrite/reuse artifacts; builders ghi filesystem outputs | Reproducibility và rollback chưa đủ rõ | Bất biến hóa outputs theo run/version, atomic publish, manifest lineage |
| P1 | Bronze manifests và Silver/Gold reports hiện diện; không thấy thống nhất registry/lineage | Khó truy dấu một bảng về source snapshot/config | Chuẩn hóa run ID, schema version, source hash, code revision và row metrics |
| P1 | QC có quarantine/review paths, nhưng behavior giữa stage khác nhau | Không có evidence về central rules registry/threshold review SLA | Chuyển quy tắc thành declarative checks, expose counts/decision reasons |
| P1 | HMS matching để nhiều station_id NULL; negative labels dùng absence of HMS detection | Target mang observation uncertainty; potential spatial ambiguity | Giữ semantics hiện hành, đánh giá sensitivity/coverage và tài liệu hóa class interpretation |
| P1 | SQL windows dùng row windows; calendar continuity chưa được chứng minh | 7 rows có thể không đồng nghĩa 7 consecutive dates | Thêm kiểm chứng temporal continuity trước khi sửa nghiệp vụ |
| P1 | Wide ML feature artifact chứa labels/support alongside feature columns | Consumer khác có thể nhầm dùng target làm predictor | Duy trì explicit feature allowlist và publish schema contract riêng |
| P1 | Score consumers gọi risk score/threshold band | Chưa có calibration evidence trong audit | Ghi rõ score semantics; calibration study riêng trước khi gọi probability |
| P1 | bridge input required by serving preflight nhưng not used in SQL | Dependency có thể gây fail không cần thiết; lineage khó đọc | Xác nhận thiết kế rồi giảm input contract hoặc dùng bridge thật sự |
| P2 | Monthly/overview means có thể average daily aggregates unweighted | Metric có thể khác weighted population mean | Chọn denominator/business definition rồi giữ versioned metric contract |
| P2 | Feature file ~6.82GB reported; local DuckDB limits configured 4GB in builders | Tài nguyên/runtime pressure trên máy nhỏ | Benchmark trên hardware thật; partitioning/projection strategy |
| P2 | Requirements use lower bounds; not pinned | Rebuild environment may differ | Pin/lock and record compatible environment after reproducibility plan |
| P2 | Duplicate legacy and serving-v2 dashboard outputs | Storage/semantic divergence | Consolidate only after dashboard contract and sign-off |

## Residual code references to the retired source (not current lineage)

Read-only search confirmed stale executable references in `run_pipeline.py:54`, `src/config.py:66-67`, `src/common.py:26`, `src/build_silver.py:60,1297-1417,1941-1957,2045`, `src/crawl_mtbs.py`, and `build_gold_serving.py:291-298`. README pipeline warnings (`README.md:73,126`) explicitly state not to run builders until cleanup is separately authorized. A recursive file-name check under `data/` found no matching residual file at this snapshot. These references are recorded as a safety/maintenance gap only; they do not reinstate the retired dataset in current source inventory or architecture. No code was changed.

Nguồn bằng chứng: code references in `16_CODE_REFERENCE_INDEX.md`, Gold/Bronze EDA reports. Impact statements are engineering risk assessments (**INFERRED**); they are not observed production incidents.
