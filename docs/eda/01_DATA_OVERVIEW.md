# 01. Tổng quan dữ liệu Wildfire

*Tài liệu định hướng; không thay thế việc xác minh repo hiện tại.*

## Kiến trúc
- Bronze: dữ liệu nguồn gần dạng gốc.
- Silver: dữ liệu chuẩn hóa, làm sạch, kiểm tra và tích hợp.
- Gold: bảng serving/aggregate phục vụ dashboard, phân tích và ML.

## Nguồn dữ liệu đã được đề cập
| Nguồn | Vai trò dự kiến | Cần xác minh |
|---|---|---|
| GridMET | Khí tượng và chỉ số thời tiết cháy rừng | biến, đơn vị, độ phân giải, lịch ngày, station mapping |
| NOAA HMS | Phát hiện điểm nóng | timestamp, tọa độ, confidence, duplicate, coverage |
| LANDFIRE | Thảm phủ, vegetation/fuel | năm/version, class code, resolution, CRS |
| USFS | Ranh giới Forest/đơn vị quản lý | ID, tên, CRS, topology |
| GACC | Vùng điều phối địa lý | ID, tên, CRS, quan hệ với Forest |

Không giả định tất cả nguồn đều có trong phiên bản repo hiện tại.

## Thực thể cần khám phá
Date, Station/Grid cell, Forest, GACC/Region, HMS detection, Landcover/Fuel, station-day features và predictions. Mỗi bảng phải có grain được chứng minh bằng dữ liệu và code.

## Quan hệ giả thuyết cần kiểm chứng
`GACC → Forest → Station → Station-Day`
HMS detection có thể liên kết station/grid theo không gian; LANDFIRE có thể được lấy mẫu theo station/grid. Đây chưa phải quan hệ đã xác nhận.

Codex phải kiểm tra khóa, cardinality, CRS, boundary behavior, multiple polygon matches, temporal matching và nguy cơ nhân bản sau join.

## Lưu ý ngữ nghĩa
- HMS detection không mặc nhiên là một fire event riêng biệt.
- Không có HMS detection không chứng minh không có cháy.
- LANDFIRE không phải dữ liệu thời tiết hàng ngày.
- MTBS đã bị loại khỏi dự án hiện tại; tài liệu lịch sử còn nhắc đến nó không được dùng làm bằng chứng dữ liệu hiện hành.
- Model score không mặc định là xác suất đã calibration.

## Catalog cần tạo
File/bảng theo layer; format/size/partition/row count; schema/nullability; grain/key; min/max thời gian; phạm vi tọa độ; lineage; đơn vị có bằng chứng; điểm chưa xác minh.
