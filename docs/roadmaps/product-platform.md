# Product & Platform · P2, kế hoạch dài hạn

Mỗi epic là một yêu cầu [PRD](../product/requirements.md) cấp sản phẩm. Cột đầu vào chỉ rõ điều kiện mở và tài sản từ [lộ trình dữ liệu](data-engineering.md) tái dùng. Kết quả là phạm vi cần chứng minh trước mở rộng. Không tạo pipeline riêng.

| Epic và mục tiêu | Đầu vào và phụ thuộc | Kết quả cần đối chiếu | Rủi ro |
|---|---|---|---|
| P01 Player Analytics · hiểu tiến bộ | Discovery, participants, player_statistics và quyền đọc season | Tìm IGN, phân giải identity, profile, lịch sử, season, lifetime, Ranked, K/D, ADR, win rate, top 10 rate, xu hướng, đồng đội thường gặp, so sánh người và nhóm bot/human | Đổi tên, mùa thiếu |
| P02 Match Analytics · giải thích kết quả | matches, teams, combat và timeline đã sắp | Tổng quan, scoreboard, squad, kill feed, damage gây/nhận, death recap, timeline combat, knock và revive | Nhầm killer và finisher |
| P03 Weapon Analytics · chọn vũ khí theo ngữ cảnh | weapon_statistics, hit, knock và mapping có phiên bản | Phổ biến, hiệu suất, cự ly, phân bố vị trí trúng, headshot, time to knock, so sánh vũ khí, cá nhân và cohort | Thiếu phát trượt, khó ghép chuỗi |
| P04 Interactive 2D Replay · xem lại | positions, zones, combat, map có quyền và phép đổi tọa độ từng phiên bản | Render map, chuyển động, chọn đội, bám người, bo, combat, play/pause, seek và bookmark. Đánh dấu nội suy trong gap đã hiệu chỉnh, ngắt đường khi thiếu dài | Sai scale và tần suất lấy mẫu |
| P05 Spatial Analytics · chọn tuyến | P04, positions và thời lượng quan sát đủ | Heatmap đáp đất, kill, death, mật độ combat và di chuyển, rotation, bo cuối, bản đồ cá nhân, rủi ro theo thời gian phơi nhiễm | Ô ít người |
| P06 Tactical Intelligence · tìm tình huống | Silver, episodes, [rule](../domain/semantic-events.md), nhãn độc lập, footprint cho công trình | Third-party, rotation death, long-range opening, trade kill, team wipe, isolation death, focus fire, ambush, gatekeeping, clutch, sandwich, vehicle engagement, disengagement, building assault và building defense. Từng detector có evidence, coverage và đối chứng | Proxy không xác định ý đồ |
| P07 Player Profiling and Machine Learning · giải thích phong cách | P01, positions, đặc trưng khoảng cách đồng đội và rotation, tập holdout | Phân cụm, phân khúc, insight cá nhân có đặc trưng giải thích được và báo cáo đánh giá mô hình | Leakage, drift |
| P08 Product Serving and User Experience · tra cứu nhanh | View PostgreSQL, tải truy vấn đại diện | Backend API, web tương tác, search/filter, tối ưu query, cache theo snapshot, quan sát lỗi và latency người dùng | Cache cũ |
| P09 Distributed Systems and Platform Engineering · mở rộng theo tải | Manifest, limiter, checkpoint, benchmark một máy cho thấy giới hạn | Container, S3-compatible, cloud, job phân tán với atomic claim, idempotency, lease, heartbeat, retry và recovery. Nhiều collector worker dùng limiter phân tán. Đánh giá Kubernetes, load balancing, horizontal scaling, HA, monitoring, observability, fault injection, benchmark phân tán, Spark nhiều node và Lakehouse giao dịch | Chi phí, split brain và vượt quota |

P06 mở rộng thử nghiệm 013. P08 tái dùng logic 010–012. P09 chỉ chọn thành phần qua đo đạc với cùng snapshot 014.
