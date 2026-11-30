# BUSINESS_RULES — Bất biến nghiệp vụ Wildfire Lakehouse V3

**Phiên bản:** 3.1 — Forest FRP Classification  
**Phạm vi dữ liệu baseline:** 2023-01-01 đến 2024-12-31  
**Kiến trúc:** MinIO Bronze / Silver / Gold, Airflow, Spark, XGBoost Classification  
**Trạng thái:** Quy tắc nghiệp vụ mục tiêu V3; một số điều kiện Gold và ML cần nghiệm thu sau khi pipeline chạy thành công.

Tài liệu này quy định các bất biến nghiệp vụ xuyên suốt hệ thống Wildfire Lakehouse V3 Fresh Rebuild. Các thành phần ingest, Silver, Gold, huấn luyện, dự báo và Dashboard phải tuân thủ cùng một định nghĩa dữ liệu.

Tài liệu được cập nhật từ các quy tắc Bronze–Silver và những thay đổi đã thống nhất cho Gold V3. Các tài liệu thiết kế và báo cáo triển khai phải được đồng bộ nếu còn sử dụng quy tắc cũ.

---

## 1. Phạm vi và nguyên tắc hệ thống

- Phạm vi địa lý là **CONUS**, giới hạn vĩ độ 24.0–49.5 và kinh độ −125.0 đến −66.5; không bao gồm Alaska.
- Baseline xử lý là **2023-01-01 đến 2024-12-31**, tương ứng 731 ngày. Khoảng thời gian có thể cấu hình, nhưng dữ liệu đầu vào, cửa sổ thời gian, nhãn và các partition phải nhất quán với cấu hình.
- Dữ liệu Bronze được tải lên MinIO **thủ công**. Operational pipeline không tự động crawl hoặc tải lại toàn bộ dữ liệu nguồn.
- Không xử lý lại Bronze, Source Silver hoặc Spark Silver nếu kết quả hiện có đã đạt nghiệm thu và không có thay đổi thực sự ảnh hưởng đến đầu ra.
- **MTBS hoàn toàn nằm ngoài active architecture**, không tham gia ingestion, ETL, Data Quality, join, feature engineering, training, inference hoặc Dashboard.

## 2. Kiến trúc lưu trữ và pipeline

Ba bucket dữ liệu chính:

- `wildfire-bronze`: dữ liệu nguồn đã được upload.
- `wildfire-silver`: dữ liệu đã chuẩn hóa, làm sạch, tích hợp và ánh xạ.
- `wildfire-gold`: dữ liệu phân tích, đặc trưng ML, nhãn, dự báo và các bảng phục vụ Dashboard.

Dữ liệu phải được tổ chức trực tiếp theo nhóm nghiệp vụ và bảng dữ liệu, chẳng hạn:

```text
wildfire-silver/
├── dimensions/
├── facts/
└── integrated/

wildfire-gold/
├── dashboard/
├── ml/
└── predictions/  # Khi pipeline dự báo tạo đầu ra tương ứng
```

- Partition sử dụng các khóa thời gian có ý nghĩa như `year`, `month`, `date`, tùy grain của bảng.
- Không tạo các lớp thư mục trung gian không cần thiết như `legacy_import`, `snapshot`, `run_id` hoặc các cấu trúc bao ngoài làm thay đổi đường dẫn nghiệp vụ.
- Checkpoint, staging, log tạm và dữ liệu phục hồi được lưu riêng, không trộn với các bảng nghiệp vụ chính thức.
- File checkpoint chỉ được đánh dấu hoàn thành sau khi toàn bộ sản phẩm tương ứng được ghi thành công và vượt qua các kiểm tra bắt buộc.
- Dữ liệu Gold không được công bố là hợp lệ chỉ vì một task đã ghi ra file; cần kiểm tra schema, khóa, số dòng, partition và các bất biến nghiệp vụ.

**Thứ tự pipeline Airflow hiện tại:**

```text
preflight
  → stage
  → normalize_hms
  → bronze_quality
  → landfire
  → silver
  → spark_silver
  → geography
  → gold
  → spark_serving
  → train
  → inference
  → spark_predictions
  → publish
```

Task `publish` chịu trách nhiệm công bố kết quả lên MinIO sau các bước xử lý. Việc xóa hoặc làm rỗng bucket trước publish chỉ được thực hiện khi đã xác minh dữ liệu nguồn cục bộ và khả năng khôi phục, không được tự động xóa Bronze hoặc các bảng hợp lệ.

## 3. Quy tắc trạm GridMET và LANDFIRE

- Mỗi `station` đại diện cho tâm một cell GridMET, với độ phân giải không gian xấp xỉ 4 km.
- Trạm hợp lệ thuộc phạm vi nghiên cứu phải có tọa độ nằm **within** polygon rừng USFS theo quy tắc spatial filtering đã thống nhất.
- Chỉ giữ các trạm có mã LANDFIRE EVC thuộc nhóm **tree-only 110–199** theo quy tắc hiện tại.
- `station_key` được xây dựng từ tọa độ làm tròn 5 chữ số thập phân; `station_id` sử dụng cơ chế hash ổn định.
- Không được thay đổi quy tắc sinh ID giữa Silver, Gold và ML.
- `tree_cover_pct = evc_code - 100` theo cách diễn giải hiện tại của dự án; đây là giá trị suy ra từ mã EVC, **không phải tỷ lệ diện tích cây che phủ được tính bằng phân tích pixel hoặc diện tích polygon**.
- Trường `landfire_year` chỉ được sử dụng khi có nguồn hoặc quy tắc suy ra được xác minh. Không tự gán năm tùy ý để thay thế dữ liệu thiếu.

Một trạm phải được ánh xạ nhất quán đến rừng tương ứng. Không được nhân bản bản ghi station-day khi kết nối các dimension.

## 4. Quy tắc khu rừng USFS và GACC

- `dim_forest` được xử lý geometry theo chuỗi repair → clip → dissolve theo `forest_id`.
- `dim_gacc` được chuẩn hóa geometry và dissolve theo khóa GACC.
- Các polygon phải được kiểm tra geometry không hợp lệ, rỗng hoặc trùng khóa.
- Quan hệ forest–GACC là **many-to-many**. Một khu rừng có thể giao với nhiều GACC và ngược lại.
- Diện tích giao nhau được tính trên hệ tọa độ phù hợp cho phép tính diện tích, hiện sử dụng **EPSG:5070**.
- Baseline Geography hiện có **109 khu rừng USFS, 9 vùng GACC, 36.276 trạm và 159 cặp giao nhau forest–GACC**.
- Không gộp hoặc loại bỏ các cặp giao nhau chỉ vì một khu rừng thuộc nhiều vùng.
- Các trường hiển thị trên Dashboard phải ưu tiên `forest_name` và `gacc_name`, không hiển thị ID số khi người sử dụng cần tên vùng.

Nếu một detection hoặc trạm có quan hệ địa lý chưa xác định, hệ thống phải ghi nhận trạng thái thiếu ánh xạ thay vì tùy tiện gán vào một rừng hoặc GACC khác.

## 5. Quy tắc dữ liệu thời tiết GridMET

- Hệ thống sử dụng 15 biến khí tượng: `tmmx`, `tmmn`, `pr`, `rmax`, `rmin`, `sph`, `srad`, `vs`, `bi`, `fm100`, `fm1000`, `erc`, `etr`, `pet`, `vpd`.
- Giá trị `tmmx` và `tmmn` được chuyển từ Kelvin sang Celsius khi dữ liệu nguồn có đơn vị Kelvin, căn cứ metadata và cơ chế fallback đã được định nghĩa.
- Giá trị ngoài miền hợp lệ được đưa về `NULL` theo từng phép đo. **Không xóa station-day chỉ vì một biến thời tiết bất thường hoặc thiếu dữ liệu.**
- IQR outlier được dùng để đánh dấu bất thường, không tự động xóa bản ghi.
- Các điều kiện `tmmn > tmmx` và `rmin > rmax` phải được đánh dấu bằng QC flag.
- Không tự động impute dữ liệu thời tiết thiếu tại Silver.
- Những biến thời tiết được dùng làm đặc trưng ML phải giữ đúng ý nghĩa, đơn vị và chất lượng dữ liệu đã chuẩn hóa.

Baseline Silver đã xác nhận:

- 36.276 trạm GridMET.
- 731 ngày trong giai đoạn 2023–2024.
- 26.517.756 station-day trong `fact_weather_daily` và `mart_station_daily`.
- 30 checkpoint GridMET theo năm–biến được tái sử dụng.

## 6. Quy tắc NOAA HMS Detection

- HMS là nguồn quan sát vệ tinh phục vụ phát hiện hoạt động cháy/khói, **không phải dữ liệu xác nhận hoàn hảo mọi vụ cháy rừng thực tế**.
- Dữ liệu nguồn ban đầu gồm 4.265.435 detection.
- **Chỉ giữ detection nằm trong polygon rừng USFS.** Detection không thuộc bất kỳ khu rừng nào bị loại khỏi `fact_fire_detection` chính thức.
- Baseline giữ lại **1.082.082 detection trong rừng**.
- Deduplicate chỉ áp dụng đối với các detection được xác định trùng theo khóa và quy tắc đã chuẩn hóa; không tùy tiện xóa những quan sát khác nhau chỉ vì gần nhau về tọa độ hoặc thời gian.
- Detection hợp lệ về không gian phải được giữ lại ngay cả khi không có trạm GridMET phù hợp.
- Giá trị `frp < 0` không làm mất detection; FRP không hợp lệ được đưa về `NULL` và ghi nhận trong dữ liệu chất lượng/quarantine.
- Những giá trị FRP `NULL`, NaN, vô hạn hoặc không hợp lệ không được cộng vào tổng FRP.

**Ánh xạ HMS với trạm:**

- Chỉ tìm trạm thuộc cùng khu rừng.
- Khoảng cách nearest station tối đa 2 km.
- Nếu không tìm được trạm hợp lệ, `station_id = NULL`, nhưng detection vẫn được giữ trong `fact_fire_detection`.

Baseline:

| Nhóm HMS | Số detection |
|---|---:|
| Tổng detection trong rừng | 1.082.082 |
| Gắn được trạm | 554.115 |
| Không gắn được trạm | 527.967 |
| Detection ngoài rừng trong fact chính thức | 0 |

Các thống kê HMS cấp rừng, GACC và toàn hệ thống phải tính cả detection không gắn trạm.

## 7. Quy tắc Silver Fact và Mart

- `fact_weather_daily` có grain **station_id + date**.
- `fact_fire_detection` có grain **một detection hợp lệ**, không phải station-day.
- `fact_fire_station_daily` tổng hợp HMS có `station_id` hợp lệ theo trạm-ngày.
- `mart_station_daily` sử dụng weather làm bảng nền, kết hợp dữ liệu landcover và thống kê HMS gắn trạm theo `station_id + date`.
- Không để các phép JOIN làm mất station-day hoặc nhân đôi station-day.
- Chỉ fill `false` cho `hms_detection_observed` theo quy tắc Silver đã thống nhất; không tự động biến các phép đo thời tiết hoặc FRP thiếu thành 0 trong Silver.
- Các trường `forest_id`, `forest_name` và thuộc tính địa lý khác có thể được lấy từ `dim_station` khi bảng mart không lưu trực tiếp. JOIN phải sử dụng khóa ổn định và kiểm tra uniqueness.

**Đặc biệt:** Không được dùng tổng HMS ở `mart_station_daily` để thay thế tổng số detection của toàn khu rừng, vì mart cấp trạm không bao gồm toàn bộ detection không gắn trạm.

## 8. Quy tắc Gold — Tổng hợp FRP theo khu rừng

Gold xây dựng bảng nhãn hoạt động cháy ở grain **forest_id + date**, dự kiến lưu tại:

`ml/gold_forest_fire_daily`

Với mỗi khu rừng `f` và ngày `t`, tổng FRP được xác định bằng tổng FRP hợp lệ của **tất cả detection thuộc khu rừng trong ngày**, bao gồm detection có và không có `station_id`.

\[
FRP_{f,t}=\sum_{i\in HMS(f,t)}FRP_i
\]

Trong đó chỉ các giá trị FRP hợp lệ được đưa vào phép cộng.

Ngưỡng Classification baseline thử nghiệm:

`FOREST_FRP_THRESHOLD_MW = 100.0`

Đây là **ngưỡng mô hình thử nghiệm**, không phải ngưỡng pháp lý hoặc ngưỡng khoa học đã được xác nhận về một vụ cháy rừng.

Quy tắc tạo `forest_fire_label`:

- **1 — Positive:** Tổng FRP hợp lệ của khu rừng trong ngày đạt hoặc vượt 100 MW.
- **0 — Negative theo proxy HMS:** Không có detection, hoặc tất cả FRP của các detection đều hợp lệ và tổng FRP thấp hơn 100 MW.
- **NULL — Unknown:** Tổng FRP hợp lệ chưa đạt ngưỡng nhưng có detection thiếu FRP hợp lệ, nên chưa đủ thông tin để xác định nhãn âm.

Nhãn `0` có nghĩa là **không quan sát được hoạt động HMS vượt ngưỡng theo dữ liệu đang sử dụng**, không phải chứng cứ chắc chắn khu rừng không cháy.

Trường hợp tổng FRP hợp lệ đã vượt ngưỡng, nhãn được đặt bằng `1` dù còn một số detection có FRP thiếu.

Không được nhân bản hoặc làm thay đổi tổng FRP khi join với các station-day.

## 9. Quy tắc nhãn Classification cho trạm

Mỗi bản ghi station-day được liên kết với khu rừng tương ứng thông qua `forest_id`.

Các trạm thuộc cùng khu rừng trong cùng một ngày nhận cùng `forest_fire_label`, vì đây là **nhãn hoạt động cháy cấp rừng**, không phải bằng chứng mỗi vị trí trạm đều đang cháy.

Mô hình sử dụng dữ liệu đến ngày `t` để dự đoán:

`y_fire_next_7d`

Định nghĩa:

- **1:** Khu rừng có ít nhất một ngày trong khoảng `t+1` đến `t+7` được xác định vượt ngưỡng FRP.
- **0:** Đủ 7 ngày tương lai, cả 7 ngày có nhãn hợp lệ và không có ngày nào vượt ngưỡng.
- **NULL:** Không đủ 7 ngày tương lai hoặc không có ngày dương và tồn tại ít nhất một ngày chưa xác định.

Nếu có ít nhất một ngày dương đã biết trong cửa sổ đầy đủ, nhãn 7 ngày bằng `1` ngay cả khi ngày khác có FRP thiếu.

Nhãn này biểu diễn **xác suất xuất hiện hoạt động cháy quan sát được vượt ngưỡng FRP trong khu rừng**, không phải xác suất mọi trạm hoặc toàn bộ diện tích rừng bốc cháy.

## 10. Quy tắc 207 đặc trưng ML

Hệ thống sử dụng **một mô hình XGBoost Classification** với đúng 207 đặc trưng theo allowlist và thứ tự cố định trong `feature_columns.json`.

Các nhóm đặc trưng gồm:

**Thuộc tính tĩnh và mùa vụ**

- `latitude`, `longitude`.
- `tree_cover_pct`, `landfire_value`, `landfire_year`.
- `month_sin`, `month_cos`.

**Lịch sử hoạt động cháy**

- `fire_days_7d`.
- `fire_any_7d`.
- `days_since_fire_asof_t`.
- `hms_detection_count_at_t`.
- `hms_total_frp_at_t`.

Các chỉ số lịch sử cháy được thiết kế phản ánh tình trạng khu rừng và phải bao gồm các quan sát HMS không gắn trạm khi sử dụng thống kê cấp rừng.

**15 biến thời tiết**

Mỗi biến được tạo 13 đặc trưng:

- 7 giá trị từ `day_0` đến `day_6`.
- `mean7`, `min7`, `max7`, `std7`.
- `last`.
- `delta7`.

Tổng số đặc trưng: 12 thuộc tính tĩnh/mùa vụ/lịch sử cháy + 15 × 13 = **207 đặc trưng**.

Không được tự động thêm, xóa, đổi tên hoặc thay thứ tự đặc trưng mà không cập nhật đồng bộ Gold, Training, Inference và hợp đồng mô hình.

## 11. Quy tắc chống Data Leakage

Đây là bất biến bắt buộc đối với toàn bộ pipeline ML.

**Cửa sổ đầu vào X:**

`[t-6, t-5, t-4, t-3, t-2, t-1, t]`

**Cửa sổ nhãn Y:**

`[t+1, t+2, t+3, t+4, t+5, t+6, t+7]`

- Các đặc trưng thời tiết, HMS và FRP chỉ được sử dụng nếu dữ liệu đã có sẵn tại thời điểm dự báo.
- FRP quá khứ được phép đưa vào đặc trưng học, dù nhãn được suy ra từ FRP tương lai.
- Tuyệt đối không đưa `y_fire_next_7d`, `target_fire_days_7d`, `target_hms_detection_count_7d`, nhãn ngày tương lai hoặc bất kỳ thông tin nào từ `t+1` đến `t+7` vào input của mô hình.
- Các trường tương lai được phép tồn tại trong bảng dữ liệu huấn luyện để lưu nhãn hoặc phục vụ đánh giá, nhưng không được nằm trong allowlist đặc trưng X.
- Khi sử dụng dữ liệu của ngày `t`, phải xác định thời điểm phát dự báo sau khi các quan sát của ngày `t` thực sự khả dụng. Độ trễ công bố HMS phải được xem xét.
- Mỗi cửa sổ 7 ngày phải là 7 ngày lịch liên tục, không chỉ là 7 bản ghi liên tiếp.
- Không được sử dụng dữ liệu tương lai để tính thống kê quá khứ, chuẩn hóa hoặc lựa chọn đặc trưng theo cách gây rò rỉ thông tin.

## 12. Quy tắc Training, Validation và Inference

- Chỉ sử dụng **một XGBoost Classifier** cho mục tiêu `y_fire_next_7d`.
- Không bổ sung mô hình hồi quy FRP hoặc mô hình thứ hai khi chưa được phê duyệt.
- Tập huấn luyện phải có đủ lịch sử 7 ngày và nhãn tương lai hợp lệ.
- Không đưa các mẫu có `y_fire_next_7d = NULL` vào supervised training.
- Temporal split phải tôn trọng thứ tự thời gian, không random shuffle xuyên qua ranh giới thời gian.
- Khi phân chia tập theo thời gian, các cửa sổ nhãn không được tràn qua ranh giới train/validation/test theo cách làm rò rỉ nhãn hoặc thông tin tương lai.
- Các trạm cùng một khu rừng có thể dùng chung nhãn. Đánh giá mô hình phải xem xét sự phụ thuộc này, tránh coi các trạm cùng rừng-ngày là những quan sát mục tiêu hoàn toàn độc lập.
- Các kết quả như Precision, Recall, F1, PR-AUC, ROC-AUC và Calibration phải được tính trên tập đánh giá phù hợp.
- Điểm mô hình chưa được diễn giải là xác suất cháy rừng thực tế đã hiệu chỉnh nếu chưa có bước calibration và đánh giá tương ứng.
- Inference không sử dụng các trường nhãn tương lai, kể cả khi dữ liệu Gold lưu chúng để huấn luyện.

## 13. Quy tắc Dashboard và Serving

- Dashboard có các cấp tổng quan toàn hệ thống, GACC, khu rừng và thông tin trạm.
- Các thống kê HMS chính thức phải sử dụng detection thuộc rừng USFS, không bao gồm detection ngoài rừng.
- Tổng detection theo GACC/rừng phải bao gồm cả detection không gắn được trạm.
- Biểu đồ HMS theo ngày, rừng và GACC phải sử dụng grain phù hợp, không cộng trùng detection do join với station-day.
- Các thống kê thời tiết và nguy cơ theo trạm phải phân biệt rõ với thống kê cháy cấp rừng.
- Kết quả Classification dự báo cấp trạm với nhãn rừng phải được diễn giải là **nguy cơ hoạt động cháy của khu rừng chứa trạm**, không phải xác suất xảy ra cháy ngay tại tọa độ trạm.
- Các dự báo tổng hợp theo khu rừng/GACC phải có quy tắc tổng hợp được tài liệu hóa. Không được cộng các xác suất như cộng số lượng detection.
- Cửa sổ dự báo 7 ngày phải hiển thị rõ ngày bắt đầu và ngày kết thúc.
- Không sử dụng nhãn HMS quan sát làm kết quả dự đoán mô hình; dữ liệu quan sát và dữ liệu dự báo phải được phân biệt rõ ràng.

## 14. Quy tắc hiệu năng, checkpoint và khả năng phục hồi

- Spark phải được cấu hình phù hợp giới hạn RAM Docker và khối lượng dữ liệu thực tế.
- Ưu tiên xử lý theo partition/batch thay vì tập trung toàn bộ dữ liệu 26,5 triệu station-days vào bộ nhớ.
- Các phép tính lag và rolling window phải có vùng dữ liệu chồng lấn đủ để xử lý ranh giới batch.
- Không được tính sai cửa sổ 7 ngày khi đi qua ranh giới tháng hoặc năm.
- Dữ liệu đã xử lý thành công và được checkpoint hợp lệ phải được tái sử dụng khi chạy lại.
- Không được đánh dấu checkpoint hoàn tất trước khi toàn bộ đầu ra tương ứng được ghi và kiểm tra thành công.
- Không được xóa dữ liệu Silver hợp lệ để xử lý lỗi Gold.
- Các thay đổi về feature contract, ngưỡng FRP, target definition hoặc code xử lý phải được kiểm soát phiên bản để tránh trộn kết quả không tương thích.

## 15. Bất biến kiểm thử và nghiệm thu

Các điều kiện quan trọng:

1. Silver có đúng grain nghiệp vụ, không trùng khóa.
2. HMS trong `fact_fire_detection` đều thuộc rừng USFS.
3. HMS không gắn trạm vẫn được giữ và tính vào số liệu rừng/GACC.
4. Mỗi cặp `forest_id + date` có tối đa một bản ghi nhãn Gold.
5. Tổng FRP cấp rừng được tính từ detection, không được suy ra bằng cách cộng riêng các trạm đã khớp HMS.
6. Các trạm cùng rừng-ngày nhận cùng nhãn hoạt động cháy cấp rừng.
7. Nhãn thiếu thông tin FRP được xử lý theo quy tắc `NULL`, không âm hóa tự động.
8. Toàn bộ 207 đặc trưng đúng tên và thứ tự hợp đồng.
9. Không có dữ liệu thuộc 7 ngày tương lai trong đầu vào X.
10. Các bảng Gold có thể được chạy lại hoặc phục hồi mà không tạo trùng dữ liệu hoặc trộn phiên bản.
11. Training, Inference và Dashboard sử dụng đúng cùng một định nghĩa nhãn.
12. Các bảng published trên MinIO phải khớp với sản phẩm đã nghiệm thu.

---

## 16. Kiểm soát thay đổi nghiệp vụ

Mọi thay đổi đối với phạm vi không gian, grain dữ liệu, thuật toán sinh ID, quy tắc LANDFIRE, ngưỡng FRP, định nghĩa nhãn, cửa sổ dự báo, tập đặc trưng, quan hệ rừng–GACC hoặc cấu trúc lưu trữ phải được:

- Ghi nhận rõ lý do và phiên bản thay đổi.
- Đánh giá tác động đến Bronze, Silver, Gold, ML và Dashboard.
- Kiểm thử Data Quality và tính tương thích với các sản phẩm hiện có.
- Đối chiếu số liệu trước/sau thay đổi.
- Được phê duyệt trước khi áp dụng vào pipeline chính thức.

**Nguyên tắc cuối cùng:** Hệ thống phải bảo đảm tính đúng đắn của dữ liệu và ý nghĩa nghiệp vụ trước khi tối ưu hiệu năng hoặc cải thiện chỉ số mô hình. Không được âm thầm thay đổi định nghĩa cháy rừng, cách tổng hợp FRP hay cách diễn giải xác suất dự báo.