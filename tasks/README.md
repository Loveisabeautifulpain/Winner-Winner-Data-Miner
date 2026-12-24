# Initial backlog

Trạng thái ban đầu, chưa có agent chạy. READY nghĩa là có thể giao theo baseline đề xuất. PLANNED nghĩa là còn dependency. Khi triển khai dùng IN_PROGRESS → REVIEW + QA → CHANGES hoặc ACCEPTED. BLOCKED ghi rõ phần thiếu. Lead giữ trạng thái tại đây hoặc đồng bộ với issue của repo.

| Task | Priority | Chủ trì | Phụ thuộc | Trạng thái |
|---|---|---|---|---|
| [001 · CLI và snapshot](TASK-001.md) | P0 | Claude | Giao baseline | READY |
| [002 · API và telemetry](TASK-002.md) | P0 | Claude | 001 | PLANNED |
| [003 · Phục hồi và giới hạn tải](TASK-003.md) | P0 | Claude | 002 | PLANNED |
| [004 · Pilot thật](TASK-004.md) | P0 | Claude + Gemini | 003, key và lệnh chạy live | PLANNED |
| [005 · Silver](TASK-005.md) | P0 | Claude | 004 xác minh schema | PLANNED |
| [006 · Third-party](TASK-006.md) | P0 | Claude | 005 | PLANNED |
| [007 · Đánh giá nhãn](TASK-007.md) | P0 | Gemini + người gán nhãn | 006 | PLANNED |
| [008 · Spark và Gold](TASK-008.md) | P1 | Claude | 007, môi trường Spark | PLANNED |

Gemini có thể chuẩn bị Q1–Q8 và protocol gán nhãn từ đầu. ChatGPT/Codex review từng task. TASK-001 của bản phác thảo trước được chia thành 001–004 để tách kiểm thử offline khỏi pilot 100 trận.
