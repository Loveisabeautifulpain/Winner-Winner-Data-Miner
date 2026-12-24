# High-level design · Batch trước, tra cứu sau

```mermaid
flowchart TD
    S[Samples hoặc ID] --> C[Go collector]
    C --> M[Match metadata]
    M --> T[Telemetry asset]
    M --> B[Bronze]
    T --> B
    B --> V[Validate and normalize]
    V --> Q[Quarantine]
    V --> N[Silver events]
    N --> E[Combat episodes]
    E --> R[Rule and evidence]
    R --> G[Gold aggregates]
    R --> H[Human validation]
    G --> A[Query API]
    A --> D[Dashboard]
```

## Ranh giới thành phần

1. **Discovery** tạo snapshot ID. Người dùng có thể truyền snapshot trực tiếp để tái chạy. Collector quản lý quota và worker. Không giữ lock khi chờ network trừ quyền xử lý ID đang chạy.
2. **Bronze** giữ JSON gốc sau giải nén. Ghi tạm cùng filesystem, validate, đóng, atomic rename rồi ghi manifest cuối. Chỉ đọc cặp đã hoàn tất. Khi crash giữa hai bước, kiểm tra lại file còn tốt và tải riêng phần thiếu.
3. **Silver** đọc theo match, tạo dữ kiện chuẩn hóa và ghi reject có lý do. Chạy lại bằng raw local. Giữ event chưa hỗ trợ trong Bronze để xử lý sau.
4. **Semantic engine** nhóm theo shard và trận, sắp xếp theo thời gian và index. Một trận không được mất state tại ranh giới partition. Rule xuất evidence và reason code.
5. **Gold** tái tạo partition theo snapshot và rule version. Chỉ công bố sau khi kiểm tra tổng. Đảm bảo người đọc không thấy batch dở dang.
6. **Serving sau pilot** dự kiến `GET /analytics/engagements` lọc map/mode/phase/version và `GET /matches/{shard}/{id}/episodes` cho timeline. Không gọi upstream khi render. Nếu bổ sung tra cứu player, dùng cache → queue → worker → limiter → API. Dedup theo khóa và dùng trạng thái pending cho cache miss.

## Big Data

Bronze ưu tiên tái hiện. Silver/Gold dùng Parquet khi lên Spark, partition theo ngày UTC và shard, tránh một partition cho mỗi ID. Repartition theo khóa trận và sort nội bộ trước bước window. Đo skew theo event count, task p95, bytes shuffled, số file nhỏ và spill. Compaction khi cần. Chạy local chỉ chứng minh logic. Báo riêng kết quả single-node và cluster.

## Vận hành

Run report gồm attempted, complete, skipped, failed, retries, duration, bytes và lỗi theo stage. Giới hạn worker, dung lượng và thời gian. Khi đĩa đầy ngừng nhận việc mới, giữ file hoàn chỉnh, báo run chưa xong. Không ghi key vào log, manifest hay ảnh chụp báo cáo.
