# Nhật ký quyết định · 25/12/2026

| ADR | Trạng thái | Lựa chọn và hệ quả | Khi nào xem lại |
|---|---|---|---|
| 001 | Đã chốt định hướng | Phân tích sau trận, data acquisition và semantic PoC trước mở rộng | Chủ dự án đổi mục tiêu |
| 002 | Đề xuất cho pilot | Go CLI, standard library cho HTTP, JSON, concurrency, local filesystem và test. Worker pool nhỏ, một process, chưa cần service | Khi nhóm có ràng buộc ngôn ngữ hoặc triển khai nhiều node |
| 003 | Đề xuất cho pilot | Python cho normalize và rule tham chiếu, JSONL để debug. Giữ contract logic khi chuyển sang PySpark và Parquet | Khi xác nhận môi trường chạy, tài nguyên và kích thước mẫu |
| 004 | Đề xuất | Raw Bronze → Silver chuẩn hóa → Gold tổng hợp. Local trước, S3-compatible/MinIO khi cần chia sẻ với worker khác | Đĩa local hoặc băng thông trở thành nút thắt |
| 005 | Đề xuất | Rule tất định có version, so với baseline thời gian. Hoãn ML và CEP engine | Có đủ nhãn và biết rule sai ở đâu |
| 006 | Chưa chọn | Spark SQL trên Parquet cho batch. ClickHouse nếu cần truy vấn tương tác. Athena chỉ xét nếu đã dùng AWS | Sau benchmark và xác nhận ngân sách |
| 007 | Chưa chọn | Dashboard đọc API truy vấn Gold. Redis, queue và distributed limiter phục vụ tra cứu theo yêu cầu khi phát sinh | Có traffic thật, nhiều worker hoặc nhiều request trùng |
| 008 | Đang áp dụng · 25/12/2026 | Theo [quy ước dự án](../../AGENTS.md), dùng [`tools/wwdm.py`](../../README.md#tự-động-hóa) để điều phối agent, chạy test và lưu checkpoint. Mở rộng controller chung cho các task sau. Codex tổng hợp kết quả. Chủ dự án quyết định nghiệm thu và quản lý Git trên repo chính. | Khi thay đổi quyền của agent hoặc cách áp dụng patch |

## 30/12/2026 · ADR 012 · Bronze trên S3

Chủ dự án chọn chia sẻ raw giữa các môi trường qua S3. Mở rộng ADR 004 và 010 cho `collect` Steam. Dùng AWS SDK for Go v2 với SeaweedFS single-node hoặc endpoint S3 khác. Giữ filesystem cho chạy cục bộ và giải đấu. Một tiến trình ghi mỗi bucket, manifest ghi cuối. Silver và Gold giữ nguyên. Đây là cấu hình một máy, cần sao lưu riêng nếu ổ đĩa hỏng.

## 31/12/2026 · ADR 013 · Silver và Gold trên S3

Chủ dự án chọn S3 làm nơi giữ cả ba lớp. Thay câu "Silver và Gold giữ nguyên" của ADR 012. Normalize và Spark đọc Bronze từ S3 theo `WWDM_STORAGE_BACKEND`. Spark ghi và kiểm batch trên đĩa tạm, rồi tải lên `lake/{batch_id}/` trong cùng bucket, `manifest.json` ghi cuối. PostgreSQL phục vụ dashboard và nạp lại được từ batch. Quy tắc một tiến trình ghi áp dụng cho từng thư mục: collector ghi `bronze/`, pipeline ghi `lake/`. Batch cũ không tự xóa. Schema, công thức và test offline giữ nguyên.

## Quy tắc thay đổi

Giao TASK-001 theo baseline chỉ áp dụng lựa chọn liên quan cho task đó. Tech Lead ghi trạng thái, ngày, chủ quyết định, căn cứ, hệ quả và ADR thay thế khi có thay đổi. Không suy diễn việc phê duyệt các phase khác. Chốt phiên bản Go trong go.mod theo toolchain chạy được và ghi trong PR. Python, Spark, Java phải được kiểm tra tương thích và pin trước benchmark.

Còn mở gồm cấu hình cluster, ngân sách đĩa, quyền API thực tế và nguồn replay để gán nhãn. Các mục này không cản trở test offline.

## 28/12/2026 · Product Owner phê duyệt

Giữ các dòng cũ để truy vết. Các lựa chọn tiếp theo chưa chứng minh triển khai.

- ADR 009 thay thứ tự của 001. Một sản phẩm, repo, codebase, nhánh tích hợp `main`, hai [lộ trình](../roadmap.md). Ưu tiên dữ liệu để tránh nhân đôi pipeline. Giữ 008 và giả thuyết detector 005.
- ADR 010 chốt 002–004 và thay lựa chọn mở 006–007 cho giai đoạn đầu. Một máy Windows, WSL2 Ubuntu, filesystem Linux, Docker Compose cho dịch vụ hỗ trợ. Go thu thập và mô phỏng, Python tham chiếu, Spark với PySpark và Spark SQL, Structured Streaming, Apache Kafka một broker ưu tiên KRaft, PostgreSQL phục vụ và quản lý metadata, Streamlit và Plotly. JSON Bronze, Apache Parquet Silver/Gold là Data Lake cục bộ. Xét lại khi đo được giới hạn tài nguyên. Chưa cần HDFS, Delta Lake hay Apache Iceberg.
- ADR 011 chọn Lambda để đọc kết quả gần nhất trong khi tính lại lịch sử. Hai đường xử lý phải kiểm tra tương đương. [Hợp đồng luồng](streaming.md) cô lập mô phỏng. Xem lại khi có nguồn trực tiếp được cấp quyền hoặc cần HA.

Trước tích hợp, ghi ma trận phiên bản và thử đọc/ghi, restart với đúng Java, Python, Spark, Scala binary, Kafka connector/broker, driver PostgreSQL và image liên quan. Pin bộ đã qua thử nghiệm. Thiếu bằng chứng ghi NOT RUN.
