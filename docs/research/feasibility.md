# Tổng hợp tính khả thi

| Vấn đề từng đặt ra | Giả thuyết trước pilot | Bằng chứng còn thiếu |
|---|---|---|
| Có cần scraping không? | Luồng Samples → Match → Asset → Telemetry dùng API chính thức, đủ để thử pipeline | Chạy thật trên shard chọn và đếm asset lỗi |
| Có bị giới hạn ở 10 trận/phút? | Quota áp theo endpoint. Với ID sẵn có, tải match và telemetry không trừ quota key | Đo throughput mạng, lỗi CDN, giải nén và ghi đĩa |
| Có đủ dữ liệu cho Big Data? | Có thể tích lũy theo ngày và tái xử lý raw. Chưa có số liệu dung lượng | Đo p50/p95 bytes, event count, số match duy nhất mỗi ngày |
| Có hiểu chiến thuật? | Có thể suy ra chuỗi hành động quan sát được. Ý định và tầm nhìn còn bất định | Gán nhãn độc lập và xem false positive/negative |
| Có nên dùng ML ngay? | Rule có bằng chứng dễ kiểm tra cho pilot | Chỉ cân nhắc khi baseline và tập nhãn đủ tin cậy |
| Có thể chia sẻ dataset? | Tách source code, fixture tổng hợp và kho dữ liệu thật | Đối chiếu điều khoản trước khi phát hành |

## Thí nghiệm thu thập

Cố định shard, mốc lấy mẫu, seed và phiên bản. Lưu danh sách ID riêng. Bắt đầu 1 trận, sau đó 10 và hướng đến 100 cặp hợp lệ, giới hạn 150 ID duy nhất cho pilot. Báo cáo cả lỗi và số ID không đủ. Chạy lại cùng đầu vào để đo số lần bỏ qua. Đo throughput trên các tập mới tương đương nếu so concurrency, tránh so cold run với cache hit.

- Tỷ lệ hoàn tất = số cặp hợp lệ / số ID duy nhất đã thử. Mẫu số 0 ghi N/A.
- Dung lượng dự kiến = số trận mục tiêu × trung bình tổng byte của cặp đã lưu. Báo thêm p95, dung lượng tạm và phần Silver/Gold riêng.
- Tốc độ hữu ích = số cặp mới hợp lệ / giờ thực chạy. Tách thời gian retry và số byte truyền nếu đo được.
- Dự báo chỉ áp dụng cho cùng cách lưu, map/mode tương tự. Không dùng kích thước JSON giải nén làm băng thông.

## Nguồn và quyền sử dụng

Đọc [PUBG Developer Terms of Use, API và Intellectual Property Rights](https://developer.pubg.com/tos) trước khi phát hành. Điều khoản cho phép lưu và xử lý dữ liệu gắn với sản phẩm trong phạm vi giấy phép, có hạn chế phân phối dữ liệu độc lập và sử dụng nhãn hiệu. Giữ thông báo sở hữu. Không đưa dump thật, khóa, logo hay tài nguyên bản đồ vào repo công khai. Dùng fixture tự tạo và biểu đồ do nhóm dựng. Cửa sổ truy xuất của API và chính sách giữ dữ liệu local là hai vấn đề riêng.

Xem [hợp đồng API](pubg-api.md) và [giới hạn tín hiệu](telemetry.md).

## Bằng chứng và giới hạn

[Pilot 004](../../reports/pilot.md) ghi 100/100 cặp và 0 GET khi phát lại offline. Thiếu GET/RPM live. Chủ dự án xác nhận TASK-001–004 đã hoàn thành. Báo cáo lưu đề xuất GO cho thu thập và trạng thái CR-004-01, CR-004-02 tại thời điểm lập. Xác nhận hoàn thành không bổ sung số đo hoặc kết quả QA vào báo cáo.

Chủ dự án báo riêng 1.000 cặp Steam duy nhất, 33.888.528 event, 0 ID trận trùng, 973 cặp đạt kiểm tra hiện hành và 27 cặp Training Mode bị đánh dấu do participant rỗng. Một số `attributes.duration` thiếu tin cậy, nhiều bot ở `airoyale`. Chưa đối soát snapshot này. Không cộng hai mẫu.
