# Tổng quan dự án

**Đã chốt.** Winner Winner Data Miner là đồ án Big Data học thuật, phi thương mại. Nhóm ưu tiên kiểm chứng khả năng thu thập dữ liệu và nhận diện tình huống chiến thuật trong PUBG sau trận.

## Người dùng và bài toán

- Người chơi muốn xem lại thời điểm đội mình bị một đội khác xen vào, cùng chuỗi damage trước và sau mốc đó.
- Nhóm nghiên cứu muốn so sánh tần suất theo bản đồ, mode và phase, đồng thời biết bao nhiêu tình huống thiếu dữ liệu.
- Người đánh giá đồ án cần kiểm tra nguồn, biến đổi dữ liệu, độ tin cậy của nhãn và chi phí khi tăng số trận.

## Demo đích

Chọn bản đồ và mode → xem số trận đủ dữ liệu → chọn một giao tranh có đội thứ ba → đọc timeline A đánh B, B đáp trả, C đánh A → mở lý do gắn nhãn và một phản ví dụ. Hiển thị phiên bản rule và cỡ mẫu bên cạnh tỷ lệ.

## Câu hỏi nghiên cứu

1. Một máy xử lý được bao nhiêu trận mỗi giờ và tốn bao nhiêu byte cho mỗi trận hợp lệ?
2. Thêm điều kiện không gian vào cửa sổ thời gian có giảm nhận nhầm hai giao tranh riêng biệt không?
3. Khi khối lượng tăng, Spark có cải thiện throughput đủ để bù chi phí khởi động và shuffle không?

Thống kê phản ánh tập mẫu đã thu. Tránh suy ra ý đồ, nhân quả, trình độ người chơi hay quy mô toàn bộ cộng đồng.
