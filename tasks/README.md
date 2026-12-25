# Bảng công việc

READY nghĩa là có thể giao theo baseline đã xác định. PLANNED nghĩa là còn phụ thuộc. Khi triển khai dùng IN_PROGRESS → REVIEW + QA → CHANGES hoặc ACCEPTED. BLOCKED ghi rõ phần thiếu. Chủ dự án quyết định merge.

| Task | Priority | Chủ trì | Phụ thuộc | Trạng thái |
|---|---|---|---|---|
| [001 · CLI và snapshot](TASK-001.md) | P0 | Claude | Giao baseline | ACCEPTED |
| [002 · API và telemetry](TASK-002.md) | P0 | Claude | 001 | ACCEPTED |
| [003 · Phục hồi và giới hạn tải](TASK-003.md) | P0 | Claude | 002 | ACCEPTED |
| [004 · Pilot thật](TASK-004.md) | P0 | Claude + Gemini | 003, key và lệnh chạy live | PLANNED |
| [005 · Silver](TASK-005.md) | P0 | Claude | 004 xác minh schema | PLANNED |
| [006 · Third-party](TASK-006.md) | P0 | Claude | 005 | PLANNED |
| [007 · Đánh giá nhãn](TASK-007.md) | P0 | Gemini + người gán nhãn | 006 | PLANNED |
| [008 · Spark và Gold](TASK-008.md) | P1 | Claude | 007, môi trường Spark | PLANNED |

Antigravity phụ trách QA độc lập. Codex review và tổng hợp kết quả từng task. TASK-001 của bản phác thảo trước được chia thành 001–004 để tách kiểm thử offline khỏi pilot 100 trận.

## TASK-001 · Nghiệm thu ngày 25/12/2026 UTC

**APPROVE** tại `8bfaa80849ca9557baf7051dddb52d3128b1d295` trên `feat/TASK-001-cli-snapshot`. Đã merge qua PR #1 (`ee49f67`). Codex và QA độc lập xác nhận AC1–AC4 và Q1 đạt. Đã đóng CR-001–003 và QA-GAP-01–03.

Go 1.22.0 trên Linux amd64, chạy offline. Đạt 228/228 ca gồm 77 unit, 138 nghiệm thu và 13 thăm dò, không bỏ qua ca nào. `go test -race -count=1 ./...` và `go vet ./...` đạt. Ba file QA của TASK-001 trong `tests/acceptance/` đã được commit riêng tại `52b225b`.

### Việc còn lại không chặn nghiệm thu

- **QA-ERR-01 · QA** — Dọn binary tạm trước khi gọi `os.Exit` trong `TestMain`. Kiểm tra lại cả lần chạy thường và race. Trong test CR-002, nên dùng assertion cho exit 2 của lỗi cú pháp cờ. Đường dẫn chỉ gồm khoảng trắng có thể trả 1 khi mở file thất bại.
- **Collector** — Khi có số liệu tải, đánh giá decode JSON lặp và bộ nhớ cho input, records và buffer. Bổ sung test lỗi ghi, sync, close và cleanup khi mở rộng persistence. Chỉ bỏ qua test symlink khi môi trường thực sự không hỗ trợ.
- **Giới hạn đã biết** — Dùng data root tin cậy theo [hướng dẫn collector](../services/collector.md). Chưa kiểm thử Windows native hoặc bảo vệ trước tiến trình tráo thư mục trong lúc ghi. Parser bỏ qua `data.type`, lấy giá trị cuối cho khóa JSON trùng hệt và từ chối BOM đầu file ID.

## TASK-002 · Đã nghiệm thu và merge

PR #2 (`8c7f1fc`) và #3 (`d3ebdc0`) đã đưa client PUBG, `discover --live` và `collect --snapshot` vào `main`. Collector chọn asset theo tham chiếu và lưu cặp match, telemetry vào Bronze. [Bộ kiểm thử nghiệm thu](../tests/acceptance/task002_test.go).

## TASK-003 · Đã nghiệm thu và merge

PR #4 (`71ace20`) đã đưa bản triển khai `f87351f` vào `main`. Collector hỗ trợ worker, giới hạn tải, retry, ghi file nguyên tử và phục hồi từ manifest. Khi chạy lại snapshot, collector bỏ qua các cặp còn hợp lệ. [Bộ kiểm thử nghiệm thu](../tests/acceptance/task003_test.go).
