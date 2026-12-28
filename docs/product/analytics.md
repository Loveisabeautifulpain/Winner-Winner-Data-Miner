# Chỉ số và dashboard

Streamlit và Plotly gọi view PostgreSQL theo snapshot_id, metric_version và bộ lọc. Mỗi hàng dưới là một biểu đồ hoặc bảng, câu hỏi ở cột đầu và quyết định ở cột cuối. View tính sẵn từ [Silver/Gold](../architecture/data-model.md). Áp dụng cho **từng** hàng điều kiện của khu vực và quy tắc chung sau.

Hiển thị N trận distinct, n quan sát đủ điều kiện, số loại theo lý do, unknown, tỷ lệ thiếu, snapshot và độ mới. Thiếu trường chỉ loại khỏi phép tính cần nó. Đếm tuyệt đối theo tập lọc, tỷ trọng chia cho tổng đủ điều kiện cùng tập, mẫu số 0 trả null và “thiếu dữ liệu”. Mọi histogram lưu biên [a,b) và phiên bản. So sánh mô tả theo nguồn, map, mode, phase, không kết luận nhân quả hay kỹ năng. Không hiện định danh gốc.

## Data Overview · overview từ manifest, participants và quality

Lọc nguồn, ngày, map, mode. Đọc lại khi đổi snapshot hoặc lọc. Rỗng ghi chưa có cặp.

| Câu hỏi | Cách tính | Sử dụng |
|---|---|---|
| Kho lớn bao nhiêu? | Đếm complete theo run, distinct M, số index gốc và tổng byte file duy nhất | Dự trù đĩa, phát hiện trùng |
| Có bao nhiêu người chơi quan sát được? | Đếm distinct (shard, player_key) có khóa sau lọc, báo số participant thiếu khóa và tách theo kind khi xác định được | Ước lượng độ phủ tài khoản, không suy ra số người thật |
| Mẫu thiên lệch ở đâu? | Trận theo map/mode trên tổng trận, event theo _T trên tổng index, participant từng kind trên tổng participant | Chọn cohort, xem riêng unknown |
| Dùng được bao nhiêu? | M đủ từng feature / M đã kiểm, trường có giá trị / số dòng cần trường | Chọn phân tích khả thi |

## Historical Analytics · history từ contributions và facts

Lọc như Overview cùng weapon, phase và kind. Refresh theo snapshot hoặc lọc, rỗng nêu điều kiện loại.

| Câu hỏi | Cách tính | Sử dụng |
|---|---|---|
| Vũ khí nào phổ biến và kết liễu nhiều? | Hit theo weapon / hit biết weapon, kill được ghi công theo weapon / kill biết weapon | So sánh sử dụng qua hit, không đo tỷ lệ bắn trúng |
| Damage thay đổi theo cự ly? | Histogram điểm damage hit hợp lệ, tổng điểm / số hit từng khoảng cách phẳng attacker–victim (m), histogram khoảng cách hit đầu episode | So tầm hiệu quả quan sát được |
| Combat dày lúc nào? | Hit đối địch / phút trận có quan sát trong phase, tách map, mode và tỷ lệ bot đã biết | Chọn đoạn xem, kiểm tra độ nhạy mẫu |
| Sống được bao lâu? | Histogram survival_s xác minh theo participant | Đối chiếu mode |
| Kill và death ở đâu? | Đếm vị trí killer và victim riêng theo ô map cùng phiên bản tại kill | Xem mật độ, chưa chuẩn hóa exposure |
| Third-party thường gặp ở đâu? | candidate_rate và coverage theo [Gold](../architecture/data-model.md), drill-down evidence | So map, ẩn đến khi có 013 |

## Tournament Analytics · tournament từ liên kết xác minh và Gold

Lọc giải, trận, đội, map, mode, thời gian. Refresh theo snapshot và lọc. Thiếu liên kết ghi unsupported, không dựng standings.

| Câu hỏi | Cách tính | Sử dụng |
|---|---|---|
| Giải có những trận nào? | Danh mục ID giải, distinct M liên kết và rank nguồn theo M | Chọn trận, thấy metadata thiếu |
| Đội, người và vũ khí khác nhau ra sao? | Kill và damage / số trận tham gia, kill share như history | So giải hoặc Ranked xác minh khi cùng map, mode, phiên bản và định nghĩa. Tách nguồn và N |

## Live Tournament Analytics · session_view

Lọc simulation_id, M, đội, phase. Poll theo khoảng cấu hình, ghi thời điểm cập nhật, lag và nhãn mô phỏng kể cả Steam. Rỗng hiển thị chờ event, mất kết nối giữ mốc cuối có cờ stale.

| Câu hỏi | Cách tính | Sử dụng |
|---|---|---|
| Đang phát tới đâu? | Session, trạng thái, speed, max event_time trừ Start (s) | Kiểm tra tiến độ |
| Còn ai? | Roster trừ người đã bị loại, cộng lại khi tái xuất xác minh, distinct team còn người. Thiếu roster hoặc luật hồi sinh trả unknown | Theo dõi lực lượng |
| Ai dẫn đầu? | Kill feed theo thời gian và index, tổng credited kills và damage đối địch mỗi đội, xếp giảm theo kills rồi damage, hòa đồng hạng | So trong trận, không tính điểm giải |
| Hoạt động có khác lịch sử? | Hit mỗi cửa sổ [luồng](../architecture/streaming.md), kill và damage tích lũy trừ trung bình cùng mốc | Tìm đoạn bất thường để xem lại |

Baseline chỉ dùng trận khác M kết thúc trước Start và đã có tại cutoff lịch sử, cùng map/mode, phase và số giây trong phase, cùng định nghĩa. Với đội cần organization_key đã xác minh. Tính trung bình trên N trận đủ quan sát, gồm cả 0 thật. Tần suất dùng hit/phút cùng thời lượng. Khi có episode từ 013, so riêng số episode mở mỗi phút với trung bình lịch sử cùng map và cùng thời lượng. Chỉ dùng hit đã xảy ra đến mốc so sánh. Không có cutoff, thiếu identity hoặc N dưới ngưỡng cấu hình đã hiệu chỉnh thì hiện N và thiếu mẫu, chỉ hiển thị số hiện tại.
