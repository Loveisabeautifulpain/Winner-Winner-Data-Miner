# PUBG API · Hợp đồng tích hợp

Nguồn đối chiếu [Getting Started](https://documentation.pubg.com/en/getting-started.html), [Rate Limits](https://documentation.pubg.com/en/rate-limits.html) và [Telemetry](https://documentation.pubg.com/en/telemetry.html). Dùng API server-side tại `https://api.pubg.com/shards/{shard}`. Gửi `Accept: application/vnd.api+json` cho JSON:API.

| GET | Xác thực và quota | Đầu ra dùng trong pilot |
|---|---|---|
| `/samples` | Bearer từ `PUBG_API_KEY`, tính quota | `data.relationships.matches.data[]` → ID, giữ shard của request và kiểm tra shard trong response nếu có |
| `/matches/{matchId}` | Không cần gửi key, không tính quota key | Kiểm tra `data.id`, đọc `data.attributes`. Ghép `data.relationships.assets.data` với `included` theo type và ID để lấy `attributes.URL` |
| URL telemetry lấy từ asset | Không gửi key. Không tính quota key | JSON array, hỗ trợ gzip. Không tự ghép URL từ ID |
| `/players?filter[playerNames]=...` | Bearer, tính quota | Nhánh tra cứu sau pilot. Batch tối đa 10 người. Danh sách trận của player có giới hạn riêng |

## Thời gian và thiên lệch mẫu

Samples cập nhật theo platform mỗi 24 giờ. Bỏ filter để lấy mẫu mới nhất. Khi backfill, dùng `filter[createdAt-start]` theo UTC cách hiện tại tối thiểu 24 giờ, trong phạm vi lịch sử 14 ngày. Tài liệu mô tả khoảng 24 giờ **trước** mốc truyền vào. Ví dụ mốc 20/12 00:00 UTC ứng với khoảng từ 19/12 00:00 đến 20/12 00:00. Kiểm tra `createdAt` thật và dedup ở biên. Tần suất lấy mẫu không đồng đều. Không suy ra tổng số trận hay so sánh quy mô người chơi giữa platform. Lưu snapshot ID vì gọi lại có thể ra tập khác.

## Ngân sách request

Mặc định 10 RPM cho phát triển. 50 RPM chưa được xác minh. Với 1 lần gọi Samples trả đủ 100 ID mới, mỗi trận có 1 asset, cold run không retry cần 201 GET, chỉ 1 GET tính quota. Điều đó không bảo đảm tải xong trong một phút.

- Một limiter trong tiến trình cho mọi endpoint dùng cùng key. Đọc `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset` (Unix seconds). Không vượt mức cấu hình hoặc mức server báo. Khi remaining bằng 0 thì chờ reset. Nếu thiếu header, dùng giới hạn local 10 lần trong cửa sổ trượt 60 giây.
- Worker pool mặc định 2, timeout mỗi lần thử 60 giây, tối đa 3 lần thử tính cả lần đầu. 429 tôn trọng Retry-After và reset hợp lệ, lấy thời điểm muộn hơn. Thiếu cả hai thì chờ 60 giây. 5xx hoặc lỗi mạng tạm thời dùng backoff 1 rồi 2 giây cộng jitter 0–500 ms. Cho phép hủy khi đang chờ.
- 401/403 trên Samples dừng discovery và báo cấu hình. 404 trận ghi unavailable, tiếp tục trận khác. Asset thiếu hoặc nhiều URL không phân giải được thì báo riêng. Không retry vô hạn. Giữ giới hạn worker ngay cả với endpoint miễn quota.
- Chỉ dùng HTTPS cho live, tách client có key và client tải file. Không chuyển Authorization khi redirect. Che URL có query và token trong lỗi. Giải nén đúng một lần. Giới hạn kích thước giải nén bằng cấu hình, ghi lỗi nếu vượt. Kiểm tra schema thật trong smoke test trước khi mở rộng.

Nếu chạy nhiều replica cùng key, chuyển limiter sang cơ chế chia sẻ trước khi nhân bản collector.

## Tournament · TASK-005

[Changelog v22.0.3](https://documentation.pubg.com/en/changelog/changelog.html#v22-0-3) ghi đã bỏ endpoint giải và trận giải. Chủ dự án quan sát một phản hồi `GET /tournaments` có xác thực với 1.237 ID khác nhau giai đoạn 2018–2026, gồm `cn-lrwa26`, `as-pgc26gf`, `as-pgc26sf`, `as-pgc26s1`. Liệt kê được một lần không bảo đảm hỗ trợ công khai.

```mermaid
sequenceDiagram
    participant D as Go discovery
    participant P as PUBG
    participant C as Collector
    D->>P: GET /tournaments
    opt Có quyền và xác nhận route
        D->>P: Chi tiết và quan hệ trận
        D->>C: Snapshot ID và nguồn
        C->>P: Match rồi asset tham chiếu
    end
    D->>D: Ghi ma trận kể cả phần thiếu
```

Mỗi hàng ghi mock/live, UTC, phạm vi mẫu, HTTP status, số thử/thành công, trường thiếu, lý do và kết luận observed/unsupported/unknown. Tách listing, detail, quan hệ, ID trận, lấy match, asset, tải telemetry, retention theo tuổi, quyền từng bước, quota, khác biệt schema và độ đủ metadata. 401/429 hoặc một mẫu cũ lỗi chưa chứng minh endpoint bị bỏ. Chỉ probe khi được giao live với hạn mức rõ ràng. Giữ nguồn Steam khi thiếu dữ liệu giải, kể cả Ranked.

### Quan sát ngày 28/12/2026

Probe Python độc lập được chủ dự án cho phép, lúc 07:08–07:09 UTC. Cả bốn GET trả HTTP 200. Không suy ra thời hạn lưu trữ hoặc cam kết hỗ trợ từ một mẫu.

| Bước | Quan sát |
|---|---|
| `/tournaments` | 1.237 ID duy nhất, quota còn 9/10 |
| `/tournaments/{tournament_id}` | cn-lrwa26 có 11 trận duy nhất trong `data.relationships.matches.data`, còn 8/10 |
| `/shards/tournament/matches/{match_id}` | Trận đầu có 52 participant và một asset theo reference |
| Asset HTTPS | 34.535 event có _T và _D không rỗng, một Start và một End |

Chỉ gửi khóa ở hai bước đầu. Hai bước sau thành công không cần gửi khóa ở lần này, chưa có số đo quota tương ứng. Kiểm chứng end-to-end bằng [controller](../../README.md#task-005--kiểm-chứng-một-trận-giải) phải đối soát thêm Bronze, provenance và chạy lại. Không dùng kết quả probe độc lập thay cho nghiệm thu Go.

Pilot Go lúc 07:20:42 UTC trên bản thử riêng `97086a8` cũng nhận 200 ở cả bốn bước, mỗi bước một GET. Collector ghi một cặp Bronze gồm 22.035.643 byte và 34.535 sự kiện. Controller đối chiếu checksum, liên kết giải với trận và manifest. Chạy lại trong môi trường tách mạng bỏ qua một cặp với 0 GET. Kết quả chỉ áp dụng cho bản thử và trận đầu của giải trên. Nghiệm thu bản bàn giao cần phân biệt rõ bằng chứng này với regression offline trên SHA khác.
