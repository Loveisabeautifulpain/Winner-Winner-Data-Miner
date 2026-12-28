# Tổng quan dự án

**Đã chốt.** Winner Winner Data Miner (WWDM) thu thập, lưu, chuẩn hóa và phân tích dữ liệu PUBG quy mô lớn. [Tầm nhìn dài hạn](../roadmap.md) gồm hồ sơ, hiệu suất vũ khí, khám phá trận, replay 2D, phân tích không gian, thống kê lịch sử, giải đấu, phân tích luồng và nhận diện chiến thuật.

## Người dùng và bài toán

- Người chơi muốn xem lại thời điểm đội mình bị một đội khác xen vào, cùng chuỗi damage trước và sau mốc đó.
- Nhóm nghiên cứu muốn so sánh tần suất theo bản đồ, mode và phase, đồng thời biết bao nhiêu tình huống thiếu dữ liệu.
- Kỹ sư dữ liệu cần kiểm tra nguồn, biến đổi dữ liệu, độ tin cậy của nhãn và chi phí khi tăng số trận.

## Ví dụ kiểm chứng third-party

Chọn bản đồ và mode → xem số trận đủ dữ liệu → chọn một giao tranh có đội thứ ba → đọc timeline A đánh B, B đáp trả, C đánh A → mở lý do gắn nhãn và một phản ví dụ. Hiển thị phiên bản rule và cỡ mẫu bên cạnh tỷ lệ.

## Câu hỏi nghiên cứu

1. Một máy xử lý được bao nhiêu trận mỗi giờ và tốn bao nhiêu byte cho mỗi trận hợp lệ?
2. Thêm điều kiện không gian vào cửa sổ thời gian có giảm nhận nhầm hai giao tranh riêng biệt không?
3. Khi khối lượng tăng, Spark có cải thiện throughput đủ để bù chi phí khởi động và shuffle không?

Thống kê phản ánh tập mẫu đã thu. Tránh suy ra ý đồ, nhân quả, trình độ người chơi hay quy mô toàn bộ cộng đồng.
