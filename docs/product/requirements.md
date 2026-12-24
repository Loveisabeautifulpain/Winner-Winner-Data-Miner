# PRD · Phân tích chiến thuật sau trận

**Phạm vi pilot đề xuất** gồm Steam, thu trận từ Samples và danh sách ID, ưu tiên phân tích squad và squad-fpp riêng. Giữ số lượng trận loại theo mode. Không loại âm thầm trận thiếu dữ liệu.

| ID | Yêu cầu | Nghiệm thu quan sát được | Task |
|---|---|---|---|
| FR01 | Khám phá trận | ID kèm shard, nguồn và mốc UTC. Trùng ID cùng shard được gộp | 001–002 |
| FR02 | Thu thập và phục hồi | Có cặp match và telemetry hợp lệ. Chạy lại bỏ qua cặp hoàn chỉnh, phục hồi phần hỏng | 002–004 |
| FR03 | Chuẩn hóa | Mỗi dòng damage truy về được trận và vị trí trong mảng gốc. Có thống kê lỗi | 005 |
| FR04 | Nhận diện | Nhãn có phiên bản, mốc thời gian, đội tham gia, bằng chứng và lý do loại | 006 |
| FR05 | Đánh giá | Báo cáo nhãn người, baseline, lỗi và tỷ lệ không kết luận được | 007 |
| FR06 | Tổng hợp | Đếm theo map, mode và phase với mẫu số hiển thị. Chạy lại không cộng đôi | 008 |
| FR07 | Tra cứu | Chọn nhóm → mở timeline cụ thể và dữ kiện dẫn tới nhãn | Sau 008 |

## Tiêu chí chất lượng

- Mỗi lần chạy có run ID, cấu hình đã bỏ bí mật, phiên bản và số lượng theo trạng thái. Dùng UTC và đơn vị rõ ràng.
- Bộ test mặc định chạy offline. Mô phỏng lỗi bằng HTTP server local. Tách thời gian tải mạng khỏi thời gian xử lý batch.
- Báo cáo số mẫu thật. Nếu chỉ có 37 trận hợp lệ thì ghi 37 và phần thiếu so với mục tiêu 100.
- Dashboard chỉ đọc kết quả đã xử lý. Không hiển thị API key, raw account ID hay URL telemetry.

## Phạm vi sau pilot

P1 gồm thống kê vũ khí, heatmap, di chuyển theo bo và phân tích khoảng cách. P2 gồm nhận diện công thủ nhà, học máy và gợi ý chiến thuật nếu có dữ liệu gán nhãn. Không xây live overlay, scraping, bảng xếp hạng toàn cầu hay bot chơi game trong MVP.
