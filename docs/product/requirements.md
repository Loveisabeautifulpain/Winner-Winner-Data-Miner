# PRD · Winner Winner Data Miner

**Phạm vi riêng của pilot** gồm Steam, thu trận từ Samples và danh sách ID, ưu tiên phân tích squad và squad-fpp riêng. Giữ số lượng trận loại theo mode. Không loại âm thầm trận thiếu dữ liệu.

## Tiêu chí chất lượng

- Mỗi lần chạy có run ID, cấu hình đã bỏ bí mật, phiên bản và số lượng theo trạng thái. Dùng UTC và đơn vị rõ ràng.
- Bộ test mặc định chạy offline. Mô phỏng lỗi bằng HTTP server local. Tách thời gian tải mạng khỏi thời gian xử lý batch.
- Báo cáo số mẫu thật. Nếu chỉ có 37 trận hợp lệ thì ghi 37 và phần thiếu so với mục tiêu 100.
- Dashboard chỉ đọc kết quả đã xử lý. Không hiển thị API key, raw account ID hay URL telemetry.


## Danh mục và truy vết

FR giữ ID và tiêu chí gốc trong bảng, task theo [mapping](../../tasks/README.md). Nhóm CORE dùng chung, DATA xử lý và phân tích, PRODUCT trải nghiệm và PLATFORM vận hành. Chủ trì D là Data Engineering & Analytics, P là Product & Platform. Nhóm độc lập với trạng thái. Các mã mới dùng cột cuối làm tiêu chí tối thiểu ngoài AC task. Mỗi task bao gồm unit và QA độc lập theo [chiến lược](../testing/test-strategy.md).

| ID | Nhóm | Chủ trì và ưu tiên | Phụ thuộc và dữ liệu | Task | Trạng thái | Giá trị và kiểm chứng |
|---|---|---|---|---|---|---|
| FR01 | CORE | D P0 | Samples, ID | 001–002, pilot 004 | Đã triển khai | Snapshot tái sử dụng, Q1 · Khám phá trận. ID kèm shard, nguồn và mốc UTC. Trùng ID cùng shard được gộp |
| FR02 | CORE | D P0 | FR01, match, asset | 002–004 | Đã hoàn thành theo chủ dự án | Phục hồi tránh tải thừa, Q2–Q5, Q9 · Thu thập và phục hồi. Có cặp match và telemetry hợp lệ. Chạy lại bỏ qua cặp hoàn chỉnh, phục hồi phần hỏng |
| FR03 | CORE | D P0 | FR02 collector, Bronze | 006 | PLANNED | Truy vết và đối soát Q6 · Chuẩn hóa. Mỗi dòng damage truy về được trận và vị trí trong mảng gốc. Có thống kê lỗi |
| FR04 | CORE | D P1 | FR03, FR06, Silver | 013 | Thử nghiệm dự kiến | Tìm can thiệp có bằng chứng Q7 · Nhận diện. Nhãn có phiên bản, mốc thời gian, đội tham gia, bằng chứng và lý do loại |
| FR05 | DATA | D P1 | FR04, episode và nhãn | 013 | PLANNED | Biết sai số hai rule trên holdout · Đánh giá. Báo cáo nhãn người, baseline, lỗi và tỷ lệ không kết luận được |
| FR06 | DATA | D P0 | FR03, Silver | 007 | PLANNED | So nhóm không cộng trùng Q8 · Tổng hợp. Đếm theo map, mode và phase với mẫu số hiển thị. Chạy lại không cộng đôi |
| FR07 | PRODUCT | D P1 | FR04, episode | 013 | PLANNED | Kiểm tra nhãn tới index · Tra cứu. Chọn nhóm → mở timeline cụ thể và dữ kiện dẫn tới nhãn |
| CORE01 | CORE | D P0 | FR02 collector, listing | 005 | PLANNED | Xác minh từng bước giải, thiếu nguồn vẫn dùng Steam |
| DATA01 | DATA | D P0 | FR02 collector, Bronze | 008 | PLANNED | Tái hiện thứ tự và khoảng phát theo hệ số |
| DATA02 | DATA | D P0 | FR03, DATA01, envelope | 009 | PLANNED | Thống kê cửa sổ giữ tổng sau restart |
| DATA03 | DATA | D P0 | FR06, DATA02, Gold và ledger | 010 | PLANNED | Đọc thống nhất, simulation giữ nguyên lịch sử |
| DATA04 | DATA | D P0 | DATA03, overview và history | 011 | PLANNED | Đếm người chơi duy nhất và so cohort với mẫu số sau lọc |
| DATA05 | DATA | D P0 | DATA03, session_view, giải tùy nguồn | 012 | PLANNED | Xem tiến độ và so baseline không rò tương lai |
| PLATFORM01 | PLATFORM | D P1 | DATA04, DATA05, FR05, FR07, snapshot | 014 | PLANNED | Định cỡ bằng đo lặp và kiểm parity |
| PLATFORM02 | PLATFORM | D P1 | PLATFORM01, manifest | 015 | PLANNED | Dựng lại offline khớp checksum logic |

## Yêu cầu dài hạn

ID trùng mã [epic](../roadmaps/product-platform.md), cùng chủ trì P, ưu tiên P2, PLANNED, chưa giao task. Mục tiêu, dữ liệu, phụ thuộc và đầu ra chi tiết nằm tại từng hàng epic.

| ID | Nhóm | Nghiệm thu cấp epic |
|---|---|---|
| P01 | PRODUCT | Hai IGN trùng không trộn lịch sử, chỉ số khớp cohort |
| P02 | PRODUCT | Từ scoreboard truy về đúng kill và knock |
| P03 | PRODUCT | So hai vũ khí với cùng mẫu và biên khoảng cách |
| P04 | PRODUCT | Seek và chạy tuần tự cho cùng vị trí, gap có cờ |
| P05 | PRODUCT | Ô không có exposure trả null |
| P06 | PRODUCT | Mỗi detector có phản ví dụ, evidence và báo cáo lỗi |
| P07 | PRODUCT | Tái tạo đặc trưng và điểm đánh giá trên holdout |
| P08 | PRODUCT | Cache đổi snapshot không trả bản cũ, đo latency theo truy vấn |
| P09 | PLATFORM | Lỗi worker và hết lease không nhân đôi kết quả, báo tải nhiều node |

Ngoài phạm vi ban đầu gồm live overlay, scraping, bảng xếp hạng toàn cầu và bot chơi game.
