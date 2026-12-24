# Từ telemetry đến dữ kiện

Đối chiếu [Telemetry Events](https://documentation.pubg.com/en/telemetry-events.html), [Objects](https://documentation.pubg.com/en/telemetry-objects.html) và [Telemetry](https://documentation.pubg.com/en/telemetry.html). Kiểm tra field nullable và phiên bản bằng mẫu thật. Không giả định mọi event đều chứa attacker, tọa độ và team.

| Event | Dữ kiện có thể dùng | Lỗi diễn giải cần tránh |
|---|---|---|
| LogMatchStart, LogMatchEnd | Biên trận và metadata | Thiếu event kết thúc không chứng minh trận vẫn đang diễn ra |
| LogPlayerAttack | Lần tấn công, vũ khí, attackId nếu có | Nổ súng không xác nhận trúng hay mục tiêu dự định |
| LogPlayerTakeDamage | attacker, victim, damage, damageTypeCategory, damageCauserName | Môi trường, tự gây và đồng đội cần lọc riêng |
| LogPlayerMakeGroggy, LogPlayerRevive | Knock và cứu | Knock chưa phải mạng hạ gục |
| LogPlayerKillV2 | Kết cục và các vai trò gây sát thương | Phân biệt người knock, kết liễu và killer được tính điểm |
| LogPlayerPosition | Vị trí lấy mẫu, team, elapsedTime | Khoảng trống giữa hai mẫu không cho biết quỹ đạo chính xác |
| LogGameStatePeriodic, LogPhaseChange | Trạng thái vòng bo, thời gian chuyển phase | Kiểm tra ý nghĩa từng bán kính trên replay trước khi gắn nhãn đi bo |

## Quy ước kiểm chứng

Giữ `_T`, `_D` và chỉ số gốc trong mảng trước khi sort. Location đo bằng cm, chia 100 để có mét. Tính khoảng cách phẳng theo x, y trong cùng trận. Không so tọa độ thô giữa các map. Khi join phase lấy mốc gần nhất không sau event, thiếu thì `unknown`. Ghi tỷ lệ có team, location, timestamp theo event type.

Một viên đạn bắn tỉa mở đầu có thể là damage đầu tiên quan sát được. Không đủ căn cứ để nói người bắn chủ động phục kích. Với công/thủ nhà cần footprint công trình phù hợp map và phiên bản, phân biệt tầng và vị trí trước giao tranh. Chưa có nguồn hình học đáng tin trong pilot.
