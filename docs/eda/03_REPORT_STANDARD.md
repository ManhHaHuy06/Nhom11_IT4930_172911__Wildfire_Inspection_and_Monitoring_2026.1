# 03. Chuẩn báo cáo và bằng chứng

## Phân loại kết luận
- Fact: tính trực tiếp từ dữ liệu hoặc xác nhận từ source/code.
- Inference: suy luận có logic từ facts.
- Hypothesis: giả thuyết cần kiểm định.
- Limitation: điều dữ liệu/phương pháp không thể xác nhận.

## Metadata bắt buộc cho bảng/biểu đồ
Nguồn và đường dẫn tương đối; bảng/cột; grain; thời gian; geography; filters/joins; n; phương pháp; full/partition/sample/approximate; đơn vị đã xác minh; script/query; thời điểm chạy.

Nếu sample: ghi size, method, seed, tỷ lệ. Không ngoại suy sample thành toàn bộ nếu chưa có căn cứ.

## Quy tắc thống kê
- Hiển thị n hợp lệ và n_missing.
- Phân biệt zero và null.
- Không thay null bằng 0 khi chưa rõ ý nghĩa.
- Quantile cần nêu phương pháp nếu khác mặc định.
- Outlier không mặc nhiên là lỗi.
- Correlation ghi method, n và missing handling.
- Dữ liệu mất cân bằng không chỉ dùng accuracy.

## Biểu đồ
Tiêu đề rõ; đơn vị trục; thời gian/phạm vi; n; legend; nguồn; ghi chú aggregation/sample. Không nối đường qua ngày thiếu nếu gây hiểu nhầm.

## Severity
Critical: có thể làm sai nghiêm trọng; High: ảnh hưởng lớn; Medium: ảnh hưởng một phần; Low: metadata/trình bày nhỏ. Mỗi issue ghi evidence, impact, recommendation.

## Checklist
- [ ] Số liệu có nguồn và phương pháp.
- [ ] Schema/grain/join đã xác minh.
- [ ] Đơn vị có bằng chứng.
- [ ] Null/zero phân biệt.
- [ ] Sample/approximation ghi rõ.
- [ ] Fact/inference/hypothesis tách biệt.
- [ ] HMS/LANDFIRE limitations được nêu; nguồn đã ngừng sử dụng không xuất hiện trong mô tả kiến trúc hiện tại.
- [ ] Không sửa dữ liệu nguồn.
- [ ] Có thể chạy lại script.
