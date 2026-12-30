# TASK-014 · Đối soát và benchmark

**Trạng thái: chưa có số đo trong file này.** Claude Code viết mã và báo cáo, không chạy test. Controller chạy test và giữ các dòng `EVIDENCE`. Mọi số đo phải lấy từ các dòng đó, không suy từ mô tả dưới đây.

Báo cáo chỉ dùng fixture tổng hợp F014. Kết luận GO của [pilot](pilot.md) không đổi.

## Cách chạy

```
python -B -m unittest discover -s benchmarks -p "test_*.py" -v
```

Chạy trong runtime `integration`: một session Spark `local[2]`, Kafka KRaft, PostgreSQL dùng một lần, không mạng. `test_measure.py` không cần dịch vụ nào.

## Quy ước cố định trước khi đo

| Mục | Quy ước |
|---|---|
| Damage | Decimal 9 chữ số thập phân, làm tròn half up, sai số cho phép 0 |
| Thiếu dữ liệu | null, không đổi thành 0 |
| Lặp | 1 lượt khởi động giữ riêng, rồi 3 lượt đo. Giữ từng lượt, median, min và max |
| p50, p95 | nearest rank, luôn là một giá trị đã đo |
| So tốc độ | Chỉ khi digest output và phạm vi việc giống nhau. Khoảng min–max chồng nhau thì không kết luận |
| Seed | Không dùng, fixture không có yếu tố ngẫu nhiên. `simulation_id` do publisher sinh |

## AC1 · Đối soát

| Đường | Các lớp được so theo từng trận | Expected |
|---|---|---|
| Batch S1, S3 | oracle, Bronze, Silver tham chiếu, Silver Spark, Gold, PostgreSQL | Không khác biệt |
| Dashboard | Tổng của Gold và hai tab | Bằng nhau |
| A | oracle, Kafka, ledger, PostgreSQL | Không khác biệt |
| Dashboard lọc map, F011, ở S1 và S3 | oracle, hai tab sau lọc | `MapOne` N=1, damage 10. `MapTwo` N=1, damage 20. `MapMissing` rỗng. `MapPlayers` N=3, hai tài khoản distinct, một participant thiếu khóa |
| B, theo `(simulation_id, shard, match_id)` | oracle, Kafka, ledger, `session_view`, `session_view` sau khi ghi ledger đã phục hồi | 6 trận × 2 phiên, không khác biệt |
| B, từng cửa sổ của F009 | oracle, ledger liền mạch, ledger phục hồi, `session_windows` trước và sau khi ghi ledger đã phục hồi | Mỗi phiên trong 4 phiên có hit `[1,1]`, damage `[10,10]` |

| Kịch bản lỗi | Expected |
|---|---|
| Ngắt publish tại `loaded` và `switched` | Checksum canonical không đổi, chạy lại thành công |
| Broker dừng khi trận mới tới, rồi gửi hai lần | Trận đếm một lần |
| F010 | Damage tăng 20, giữ nguyên khi snapshot phủ, chờ khi có revision mới, rồi còn tăng 15 |
| B phát mỗi trận hai lần, có hai trận của oracle F010 | Mỗi phiên giữ kết quả riêng, damage 10 và 15. Checksum canonical không đổi sau khi ghi từng lượt |
| B gửi lại một phiên F009 cùng delivery key, ghi lại mọi phiên | Bản ghi lặp bị loại, checksum canonical không đổi |
| B ngắt sau ghi ledger, trước checkpoint | Trạng thái logic bằng lần chạy liền mạch, backlog chưa commit về 0 |

Expected và actual nằm ở các dòng `AC1 F009 window hits`, `AC1 F009 windows`, `AC1 F011 S1` và `AC1 F011 S3`. `write_sessions` bỏ qua phần ghi khi nội dung phiên không đổi, nên ledger phục hồi còn được so trực tiếp với oracle.

Dashboard lịch sử không có mã trận nên chỉ so được tổng, toàn snapshot và theo map. Hit thiếu tọa độ không có cự ly, nên damage theo cự ly chỉ so phần đã biết.

## AC2 · Phép đo

| Nhóm | Dòng `EVIDENCE` | Cách tách |
|---|---|---|
| Volume | `AC2 volume <cỡ>`, `AC2 growth` | Mỗi cỡ có byte JSON Bronze, byte Parquet Silver và Gold, tỷ số JSON/Parquet cùng nội dung Silver, digest từng bảng, phạm vi đo. Tăng byte không đếm file chung |
| Replay | `AC2 publish` | `ack_per_s` là event ACK chia `elapsed_s`. `scheduled_s` là lịch phát theo speed, `delivery_s` là phần vượt lịch, không dùng làm mẫu số |
| Kafka và Spark | `AC2 throughput p1`, `p3` | `events_per_s` không tính control, `records_per_s` tính cả control. Event gửi lặp vẫn được tính vì đã đọc, số event khác nhau báo riêng. Đọc Kafka đo từ lần poll đầu, Spark đo trọn `run_stream` |
| Lag, latency | `AC2 lag`, `AC2 latency`, `AC1 restart` | Lag theo partition, từ `ingestion_time` tới `session_view` |
| Variety | `AC2 variety <miền>`, `AC2 coverage` | Mỗi trường có số giá trị theo kiểu, null và unknown. Coverage theo mode và kind. Không in giá trị |
| Tài nguyên | `AC2 environment`, `AC2 resources` | CPU, RSS, I/O, shuffle, spill, skew |

## AC3 · So sánh từng yếu tố

- Engine: `normalize_snapshot` và Spark, cùng phạm vi từ Bronze tới Silver.
- Định dạng: cùng phép tổng hợp trên Silver events dạng JSONL và Parquet.
- Codec: snappy và zstd, dùng lại `compare_storage`.
- Cỡ: fixture và tải nhân bản 10 lần, namespace `x10`, data root riêng.
- Speed: 1x, 5x, 10x, 30x trên cùng một trận dài 6 giây.
- Partition: 1 và 3 trên topic mới, cùng bản ghi, có số key hoạt động.

## AC4 · Lần đo gốc và bottleneck

`AC4 runs` có từng lượt, phạm vi đo và digest output. `AC4 bottleneck` chia thời gian của lượt median thành driver, đọc, xử lý và ghi. `AC3 comparison` nêu engine chậm hơn, kể cả khi đó là Spark.

File kết quả JSON có thêm volume, variety, coverage và throughput. File nằm trong thư mục tạm của container và mất khi container dừng. Bản còn lại là log của controller, nên các dòng `EVIDENCE` in đủ volume, variety và digest để QA đối chiếu.

## NOT RUN

| Mục | Lý do |
|---|---|
| Cặp mới mỗi giờ của collector | Cần gọi live, ngoài quyền của task |
| Snapshot thật | Runtime offline không có snapshot được phép |
| SHA commit trong container | Không có metadata Git. Có digest mã nguồn, SHA do controller ghi |

## Giới hạn

- Lịch phát chặn trên event ACK/s: trận dài 6 giây ở 1x không thể vượt khoảng 7/6 event/s. Số này không phải công suất tối đa của producer.
- Fixture rất nhỏ. Thời gian chủ yếu phản ánh chi phí cố định, không ngoại suy sang trận thật.
- Tải nhân bản lặp tài khoản, thời gian và map, nên chỉ đo cỡ, không đo variety.
- RSS cộng mọi tiến trình và đếm lặp trang dùng chung, nên là cận trên. Kafka và PostgreSQL nằm trong tải nền.
- Dữ liệu ở tmpfs, nên I/O thiết bị khối không phản ánh đĩa thật.
- Lượt khởi động không xóa cache của hệ điều hành. Thời gian mở session Spark ghi riêng.
- Task ghi file của Spark gồm cả phần tính phía trước trong cùng stage, nên phần ghi có thể lớn hơn thực tế.
- Kind của participant đều là unknown, nên chưa có phân tầng bot.
- Tăng byte mỗi ngày giả định hai snapshot cách nhau một ngày.

## Bước tiếp theo

1. Điền số từ `EVIDENCE` của lần chạy được nghiệm thu, kèm SHA của controller.
2. Khi có quyền, đo một snapshot thật ở hai cỡ rồi mới xét ngưỡng hoặc SLA.
3. Nếu bottleneck là driver, thử gộp số lần ghi bảng trước khi tăng số core.
4. Nếu bottleneck là ghi, đo số file nhỏ theo layout trước khi đổi codec.
