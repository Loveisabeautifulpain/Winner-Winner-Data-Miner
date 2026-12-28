# High-level design · Lambda · thiết kế đích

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
    G --> A[Serving views]
    A --> D[Dashboard]
```

## Ranh giới thành phần

1. **Discovery** tạo snapshot ID. Người dùng có thể truyền snapshot trực tiếp để tái chạy. Collector quản lý quota và worker. Không giữ lock khi chờ network trừ quyền xử lý ID đang chạy.
2. **Bronze** giữ JSON gốc sau giải nén. Ghi tạm cùng filesystem, validate, đóng, atomic rename rồi ghi manifest cuối. Chỉ đọc cặp đã hoàn tất. Khi crash giữa hai bước, kiểm tra lại file còn tốt và tải riêng phần thiếu.
3. **Silver** đọc theo match, tạo dữ kiện chuẩn hóa và ghi reject có lý do. Chạy lại bằng raw local. Giữ event chưa hỗ trợ trong Bronze để xử lý sau.
4. **Semantic engine** nhóm theo shard và trận, sắp xếp theo thời gian và index. Một trận không được mất state tại ranh giới partition. Rule xuất evidence và reason code.
5. **Gold** tái tạo partition theo snapshot và rule version. Chỉ công bố sau khi kiểm tra tổng. Đảm bảo người đọc không thấy batch dở dang.
6. **API sản phẩm P08 sau PostgreSQL** dự kiến `GET /analytics/engagements` lọc map/mode/phase/version và `GET /matches/{shard}/{id}/episodes` cho timeline. Không gọi upstream khi render. Nếu bổ sung tra cứu player, dùng cache → queue → worker → limiter → API. Dedup theo khóa và dùng trạng thái pending cho cache miss.

## Big Data

Bronze ưu tiên tái hiện. Silver/Gold dùng Parquet khi lên Spark, thử partition theo ngày UTC và shard, tránh một partition cho mỗi ID. Repartition theo khóa trận và sort nội bộ trước bước window. Đo skew theo event count, task p95, bytes shuffled, số file nhỏ và spill. Compaction khi cần. Chạy local chỉ chứng minh logic. Báo riêng kết quả single-node và cluster.

## Vận hành

Run report gồm attempted, complete, skipped, failed, retries, duration, bytes và lỗi theo stage. Giới hạn worker, dung lượng và thời gian. Khi đĩa đầy ngừng nhận việc mới, giữ file hoàn chỉnh, báo run chưa xong. Không ghi key vào log, manifest hay ảnh chụp báo cáo.

## Ngữ cảnh và luồng Lambda

```mermaid
flowchart LR
 PUBG[Steam Samples, ID, giải đã xác minh] --> Go[Discovery và collector Go]
 Go --> B[Bronze]
 B --> S[Spark batch qua Silver] --> G[Gold] --> DB[PostgreSQL]
 B --> P[Publisher mới hoặc simulator Go] --> K[Kafka] --> SS[Structured Streaming] --> DB
 DB --> UI[Streamlit và Plotly] --> U[Người phân tích]
 DB --> API[API sản phẩm] --> V[Người chơi]
```

Collector hiện có sở hữu HTTP, auth, limiter, retry và storage local qua manifest. Discovery giải mở rộng đầu vào, không tạo collector thứ hai. Từ TASK-006, lõi dữ liệu quản lý schema, lineage, identity, thời gian, tọa độ, weapon và chất lượng theo [data model](data-model.md). Batch và speed dùng cùng phép chuẩn hóa logic và [chỉ số](../product/analytics.md), kiểm tra parity bằng fixture. Detector chỉ đọc Silver và trả evidence. Serving sở hữu snapshot đang hiển thị, metadata job và [đối soát](streaming.md). Ứng dụng chỉ lọc và hiển thị view có phiên bản.

Chạy offline với fixture. Đặt giới hạn CPU, RAM, dung lượng đĩa và retention theo cấu hình từng run. Tách volume bền cho Kafka, PostgreSQL, checkpoint và lake khỏi container ứng dụng. Dừng publish khi thiếu dung lượng. Ghi phiên bản và thử khởi động lại trước khi nâng cấp.
