# Winner Winner Data Miner · Hai lộ trình

Một sản phẩm phân tích PUBG từ thu thập tới tra cứu, replay và suy luận có bằng chứng. [PRD](product/requirements.md) quản lý yêu cầu, [board](../tasks/README.md) quản lý giao việc, [ADR](architecture/decisions.md) chốt lựa chọn. Một repo, một codebase và một quy trình trên main.

```mermaid
flowchart TD
 C[Go collector và discovery] --> B[Bronze và manifest]
 B --> S[Identity, thời gian, tọa độ, schema và quality]
 S --> M[Metric và detector có phiên bản]
 M --> D[Data Engineering & Analytics]
 M --> P[Product & Platform]
 D --> V[Gold và serving views]
 V --> P
```

Ưu tiên [Data Engineering & Analytics](roadmaps/data-engineering.md) theo [Lambda](architecture/high-level-design.md). [Product & Platform](roadmaps/product-platform.md) mở rộng từ cùng hợp đồng khi có dữ liệu, quyền và bằng chứng phù hợp. Không yêu cầu hoàn thành epic sản phẩm để ra mắt nền dữ liệu. Dùng branch theo task, không tách hai nhánh phát triển dài hạn.

Chuyển mốc khi đầu vào bắt buộc có bằng chứng, AC và QA đối chiếu cùng SHA, Codex tổng hợp và chủ dự án chấp nhận. Giữ phần chưa xác minh hiển thị riêng. Có thể chuẩn bị nhánh công việc độc lập theo DAG, mỗi lần giao một task.

Sau khi bản dữ liệu ổn định và được duyệt, chủ dự án có thể gắn tag bất biến như `bigdata-v1.0.0`, tùy nhu cầu tạo `release/bigdata` chỉ để bảo trì và backport bản sửa chọn lọc. Tiếp tục phát triển sản phẩm trên main. Tag xác định mã, manifest và checksum xác định dữ liệu.
