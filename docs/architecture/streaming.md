# Luồng v1 và đối soát

Go simulator riêng với collector, replay test offline, consumer và UI. Provider trả chuỗi telemetry theo nguồn và M, clock và sink thay thế được để kiểm thử. Chỉ thêm provider trực tiếp khi được phép. Pause/resume, nhiều trận đồng thời, giới hạn tốc độ theo event/s, chèn trễ/đảo thứ tự và WebSocket là mở rộng.

```mermaid
flowchart LR
 B[Manifest hợp lệ] --> I[Gắn index trước sort] --> T[Sort theo event_time và index]
 I --> R[Reject có lý do]
 T --> C[Clock và session] --> K[Kafka] --> S[Validate và dedup] --> W[State và cửa sổ] --> P[Upsert] --> O[Checkpoint]
```

## Envelope JSON

| Field | Kiểu và nghĩa |
|---|---|
| schema_version, source_type | int 1, string steam hoặc tournament có chứng cứ |
| shard, match_id, tournament_id | string, tournament_id bắt buộc cho giải, null với Steam |
| event_index, event_id | long zero-based, string JSON compact của [shard,match_id,event_index] theo [E](data-model.md) |
| event_type, payload | string _T, object gốc chỉ trong vùng dữ liệu riêng |
| event_time | UTC RFC3339 từ _D, giữ độ chính xác nguồn |
| simulation_id, simulation_time, playback_speed | UUID mới mỗi phiên, UTC dự kiến phát, double dương. B bắt buộc cả ba, A null cả ba |
| ingestion_time | UTC khi producer đưa vào hàng gửi lần đầu, giữ qua retry |

Mọi field có mặt. Header snapshot_id và revision bắt buộc. snapshot_id trỏ tới manifest đầu vào đóng băng trước phát. revision là chuỗi match_sha256 và telemetry_sha256 dạng hex thường nối bằng dấu chấm. Consumer dùng manifest để lấy roster, map và mode, kiểm checksum và chỉ nạp một lần mỗi revision. Thiếu metadata ghi unknown cho chỉ số liên quan. A phát ngay khi nhận cặp mới, B phát lại lịch sử. Giữ event_id qua hai chế độ. Delivery key A = (revision,E), B = (simulation_id,revision,E). Khóa phiên vào đúng một revision mỗi M. Loại timestamp sai/thiếu khỏi luồng thời gian, ghi index và lý do, giữ Bronze. Với B tính simulation_time = UTC bắt đầu + (event_time − event_time đầu)/speed, chờ theo đồng hồ monotonic tại 1x, 5x, 10x, 30x. Không cộng dồn sai lệch. processing_time là UTC tại consumer. Đo latency wall-clock từ ingestion_time tới view đọc được, báo sai lệch clock. Không trừ thời gian lịch sử khỏi đồng hồ hiện tại.

## Giao nhận và trạng thái

Topic `wwdm.events.incremental.v1` và `wwdm.events.simulation.v1`, key JSON [simulation_id hoặc null,shard,match_id]. Một writer mỗi key, giữ số partition cố định trong phiên. Kafka chỉ giữ thứ tự append trong partition. Producer đợi ack, retry có giới hạn với cùng ID, dừng đọc khi queue đầy. Hết retry ghi failed và offset nguồn để phát lại. Sau ack gửi control record riêng cùng key theo thứ tự MatchEnd (có hay thiếu LogMatchEnd), rồi StreamComplete cho từng M với số dự kiến, gửi, reject và digest ID. Chỉ đóng run khi đủ mọi M và tổng khớp. Thiếu end báo truncated, timeout cấu hình chuyển incomplete, không suy ra trận kết thúc.

Structured Streaming giới hạn offset mỗi trigger, theo dõi lag và backlog. Checkpoint bền riêng theo query, mode, schema. Ghi idempotent theo delivery key trước xác nhận microbatch. Restart từ checkpoint, mất offset do retention thì dựng lại từ snapshot vào generation mới. Lỗi schema, ID sai hoặc xung đột payload ghi quarantine có lý do và vị trí topic/partition/offset, không đưa vào tổng. Giả định at-least-once, chưa cam kết exactly-once.

Dùng cửa sổ tumbling 60 giây gameplay (đề xuất cần hiệu chỉnh) [t,t+60s) từ Start mỗi M và phiên, thiếu Start dùng mốc hợp lệ đầu có cờ. Tính lại cửa sổ bị ảnh hưởng khi đến trễ, sắp lại theo event_time và index. Không watermark toàn cục theo ngày lịch sử. Đề xuất giữ state tới StreamComplete đã đối soát cộng grace cấu hình theo processing_time. Sau grace hoặc timeout lưu ledger bền rồi giải phóng RAM. Event muộn hơn vào hàng sửa đúng phiên, dựng lại từ ledger và phát hành phiên bản mới.

## PostgreSQL và Lambda

```mermaid
flowchart TD
 G[Gold staging] --> TX[Transaction đổi active_snapshot và coverage]
 TX --> H[historical]
 A[recent A] --> J[Anti join coverage theo M]
 TX --> J
 H --> U[unified]
 J --> U
 B[simulation B] --> L[session_view riêng]
 H -. baseline chỉ đọc .-> L
```

- A dùng coverage là tập M hoàn chỉnh và revision cụ thể trong snapshot, không dùng max timestamp. PostgreSQL lưu active_snapshot, coverage, run_status, event_ledger và contribution theo M, metric_version, dimension. Chỉ một revision recent được chọn mỗi M chưa phủ. Đọc historical UNION ALL recent anti-join trên M trong cùng snapshot giao dịch. Tính lại distinct và tỷ lệ từ thành phần. Retry cùng khóa chỉ upsert, không cộng delta lần hai.
- Sửa raw qua revision bất biến mới. Với M đã phủ, giữ bản cũ và đánh dấu pending cho đến khi tính lại toàn M và các nhóm bị ảnh hưởng. Với M mới đổi toàn bộ contribution atomically. Không gộp hai revision. Kiểm staging với manifest, khóa con trỏ, so generation gốc, đổi view và coverage cùng transaction, rollback khi lỗi hoặc writer cũ. Chỉ dọn bản cũ khi hết reader và hết thời hạn phục hồi.
- B ghi schema riêng theo simulation_id, cấm writer này ghi canonical. Đọc session_view kèm baseline [đủ điều kiện](../product/analytics.md) đã pin snapshot. Phát lại bao nhiêu lần cũng giữ nguyên checksum logic, distinct M và mọi metric canonical.

## Ca đối soát tối thiểu

Snapshot S1 chứa một trận 10 điểm damage. A nhận trận khác 20 điểm và retry toàn bộ. Unified vẫn có hai trận, 30 điểm. Sau publish S2 phủ cả hai, recent rỗng và tổng vẫn 30. Revision sửa trận thứ hai còn 15 chỉ đổi tổng thành 25 sau publish thành công. B phát lại mỗi trận hai lần tạo kết quả theo phiên, tổng chuẩn vẫn 25. Đây là oracle tổng hợp [F010](../testing/fixtures.md), chưa phải kết quả chạy.
