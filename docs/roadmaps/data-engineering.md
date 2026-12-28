# Data Engineering & Analytics · lộ trình ưu tiên

Mỗi hàng là một mốc demo độc lập theo [DAG](../../tasks/README.md). Cột cuối chỉ ra rủi ro phải kiểm tra khi ra mốc, bên cạnh toàn bộ AC của task. Tái dùng đầu ra theo [ranh giới lõi](../architecture/high-level-design.md) cho sản phẩm.

| Mốc và mục tiêu | Cần | Đầu vào → đầu ra tái dùng | Kiểm chứng khi ra mốc |
|---|---|---|---|
| 001–004 Thu thập tin cậy | Mẫu và quyền pilot | Samples/ID → cặp Bronze và manifest | [Pilot](../../reports/pilot.md) ghi 0 GET khi rerun offline. Chủ dự án xác nhận hoàn thành |
| [005 · Khám phá và thu thập giải](../../tasks/TASK-005.md) | 003 | Listing và detail mock hoặc đã xác minh → ma trận khả năng và snapshot Go | Đếm request độc lập và kiểm tra không truyền key tới asset |
| [006 · Silver và hồ sơ chất lượng](../../tasks/TASK-006.md) | 003 | Manifest Steam → Silver tham chiếu Python JSONL và quality | Tự đếm theo mode và thử checksum sai cùng hai shard trùng ID |
| [007 · Spark batch và Gold](../../tasks/TASK-007.md) | 006 | Bronze và oracle 006 → Silver và Gold Parquet bằng PySpark và Spark SQL | Tính tay hai trận chung team_id và kiểm parity trên snapshot được phép |
| [008 · Simulator Go](../../tasks/TASK-008.md) | 003 | M và manifest → chuỗi envelope B qua sink thử, báo cáo phiên | Dựng timeline độc lập có tie và kiểm không đổi checksum Bronze |
| [009 · Kafka và Structured Streaming](../../tasks/TASK-009.md) | 006,008 | Publisher A và simulator B → Kafka và contribution tăng dần | Chèn duplicate, đảo thứ tự và restart broker, tính tay tổng theo phiên |
| [010 · Serving PostgreSQL và đối soát](../../tasks/TASK-010.md) | 007,009 | Gold, ledger và coverage → historical, recent, unified, session_view và view phân tích | So SQL với oracle từ snapshot trước và sau crash, thử writer cũ và hai shard |
| [011 · Tổng quan và lịch sử](../../tasks/TASK-011.md) | 010 | overview và history → Streamlit và Plotly | Đối chiếu từng hình với SQL độc lập, tắt quyền đọc raw và lưu ảnh fixture |
| [012 · Giải đấu và trận mô phỏng](../../tasks/TASK-012.md) | 010 | tournament và session_view → hai khu vực giải và live | Tính tay timeline hai phiên và đối chiếu ảnh từng bộ lọc khi giải mất liên kết |
| [013 · Detector chiến thuật và đánh giá](../../tasks/TASK-013.md) | 007 | Silver → CLI, episodes, Gold, timeline và đánh giá độc lập | Antigravity cùng người gán nhãn lập reports/semantic-evaluation.md riêng, thử đoạn ngoài episode. ChatGPT phân tích lỗi |
| [014 · Tích hợp, chất lượng và benchmark](../../tasks/TASK-014.md) | 011,012,013 | Snapshot và kịch bản lỗi → báo cáo parity và phép đo | Lặp độc lập một cấu hình và kiểm checksum, mẫu số, trạng thái sau phục hồi |
| [015 · Tái lập và chuẩn bị phát hành](../../tasks/TASK-015.md) | 014 | Bản tích hợp → runbook, release manifest mẫu và demo | Tái hiện độc lập không có mạng ngoài, so kết quả với manifest và kiểm dữ liệu nằm ngoài Git |

005 kiểm chứng trước khi dùng giải thật. 006 và 008 tiến từ Bronze Steam, không cần quyền giải. Mốc thống kê chiến thuật mở rộng trên batch. Tại 014 kiểm cả nhánh giải bằng mock, ghi rõ phần thiếu bằng chứng thật.

## Hồ sơ phát hành dự kiến

Ghi commit SHA và tag dự kiến, ID snapshot, checksum manifest và file, schema từng tầng và migration PostgreSQL, biến cấu hình cần thiết không kèm giá trị bí mật, version image và lock Python, ma trận Spark/Kafka theo [ADR](../architecture/decisions.md), cấu hình benchmark, giới hạn và bằng chứng QA. Git quản lý mã và fixture tổng hợp, snapshot thật lưu riêng.

Runbook 015 phải chỉ cách chuẩn bị image offline, mount volume, kiểm checksum, dựng dịch vụ, tạo batch, thêm trận A, phát lại B, mở dashboard và so tổng trước/sau. Thử ngắt sau ghi, restart bằng checkpoint đúng generation, phục hồi từ manifest khi mất state và rollback con trỏ khi kiểm tra thất bại. Không phát hành khi thiếu bằng chứng bắt buộc.
