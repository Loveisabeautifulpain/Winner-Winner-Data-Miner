# Nhật ký quyết định · 25/12/2026

| ADR | Trạng thái | Lựa chọn và hệ quả | Khi nào xem lại |
|---|---|---|---|
| 001 | Đã chốt định hướng | Phân tích sau trận, data acquisition và semantic PoC trước mở rộng | Chủ dự án đổi mục tiêu |
| 002 | Đề xuất cho pilot | Go CLI, standard library cho HTTP, JSON, concurrency, local filesystem và test. Worker pool nhỏ, một process, chưa cần service | Khi nhóm có ràng buộc ngôn ngữ hoặc triển khai nhiều node |
| 003 | Đề xuất cho pilot | Python cho normalize và rule tham chiếu, JSONL để debug. Giữ contract logic khi chuyển sang PySpark và Parquet | Khi xác nhận môi trường môn học, tài nguyên và kích thước mẫu |
| 004 | Đề xuất | Raw Bronze → Silver chuẩn hóa → Gold tổng hợp. Local trước, S3-compatible/MinIO khi cần chia sẻ với worker khác | Đĩa local hoặc băng thông trở thành nút thắt |
| 005 | Đề xuất | Rule tất định có version, so với baseline thời gian. Hoãn ML và CEP engine | Có đủ nhãn và biết rule sai ở đâu |
| 006 | Chưa chọn | Spark SQL trên Parquet cho batch. ClickHouse nếu cần truy vấn tương tác. Athena chỉ xét nếu đã dùng AWS | Sau benchmark và xác nhận ngân sách |
| 007 | Chưa chọn | Dashboard đọc API truy vấn Gold. Redis, queue và distributed limiter phục vụ tra cứu theo yêu cầu khi phát sinh | Có traffic thật, nhiều worker hoặc nhiều request trùng |
| 008 | Đang áp dụng · 25/12/2026 | Theo [quy ước dự án](../../AGENTS.md), dùng [`tools/wwdm.py`](../../README.md#tự-động-hóa) để điều phối agent, chạy test và lưu checkpoint. Mở rộng controller chung cho các task sau. Codex tổng hợp kết quả. Chủ dự án quyết định nghiệm thu và quản lý Git trên repo chính. | Khi thay đổi quyền của agent hoặc cách áp dụng patch |

## Quy tắc thay đổi

Giao TASK-001 theo baseline chỉ áp dụng lựa chọn liên quan cho task đó. Tech Lead ghi trạng thái, ngày, chủ quyết định, căn cứ, hệ quả và ADR thay thế khi có thay đổi. Không suy diễn việc phê duyệt các phase khác. Chốt phiên bản Go trong go.mod theo toolchain chạy được và ghi trong PR. Python, Spark, Java phải được kiểm tra tương thích và pin trước benchmark.

Còn mở gồm rubric môn học, cấu hình cluster, ngân sách đĩa, quyền API thực tế và nguồn replay để gán nhãn. Các mục này không cản trở test offline.
