# Từ điển nghiệp vụ

| Thuật ngữ | Nghĩa dùng trong repo |
|---|---|
| Match / shard | Một trận và phân vùng nguồn API. Giữ cả hai khi join |
| Telemetry | Chuỗi bản ghi sau trận. Một dòng có thể chỉ phản ánh một phần hành động |
| Hit | Trong rule v0.1 là damage dương giữa hai đội biết rõ và khác nhau |
| Knock / DBNO | Người chơi bị hạ gục tạm thời, có thể được cứu |
| Kill | Kết quả loại người chơi. Có thể khác thời điểm và tác nhân knock |
| Rotation / đi bo | Di chuyển theo diễn biến vòng bo. Cần nhiều mốc vị trí và trạng thái vòng |
| Engagement / episode | Đoạn hit giữa một cặp đội, tách theo ngưỡng im lặng |
| Third-party | Đội khác can thiệp vào giao tranh đang diễn ra. Proxy v0.1 chỉ xét sát thương từ đội mới |
| Candidate | Thỏa điều kiện quan sát. Không xác nhận động cơ |
| Negative | Không có bằng chứng đạt rule trong cửa sổ đủ quan sát |
| Ambiguous | Có nhiều cách lý giải hoặc thiếu dữ kiện quan trọng |
| Ground truth | Nhãn tham chiếu do người xem độc lập thống nhất, kèm bằng chứng và giới hạn |
| Evidence | Các index gốc để kiểm tra lại nhãn trong telemetry của đúng trận |

## Dữ liệu và thời gian

- Snapshot đóng băng đầu vào theo manifest và checksum, độc lập phiên bản mã.
- Canonical gồm lịch sử chuẩn và phần mới chưa đưa vào batch. Simulation là lần phát lại riêng theo simulation_id. Live chỉ trạng thái luồng đang chạy, luôn ghi nguồn.
- Eligibility là điều kiện cho từng chỉ số sau kiểm tra cấu trúc.
