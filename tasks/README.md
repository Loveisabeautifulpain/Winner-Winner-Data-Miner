# Bảng công việc

READY nghĩa là có thể giao theo baseline đã xác định. PLANNED nghĩa là còn phụ thuộc. Khi triển khai dùng IN_PROGRESS → REVIEW + QA → CHANGES hoặc ACCEPTED. BLOCKED ghi rõ phần thiếu. Chủ dự án quyết định merge.

**Tiến độ trên main** — Mốc `da31332` hoàn thành TASK-001–008. Bốn dòng 001–004 giữ nguyên lịch sử, kể cả trạng thái PLANNED ghi trước pilot 004. Xem ưu tiên ở bảng dưới và kiểm tra môi trường trước khi giao.

**Có thể giao** — Chưa có task READY.

| Task | Priority | Chủ trì | Phụ thuộc | Trạng thái |
|---|---|---|---|---|
| [001 · CLI và snapshot](TASK-001.md) | P0 | Claude | Giao baseline | ACCEPTED |
| [002 · API và telemetry](TASK-002.md) | P0 | Claude | 001 | ACCEPTED |
| [003 · Phục hồi và giới hạn tải](TASK-003.md) | P0 | Claude | 002 | ACCEPTED |
| [004 · Pilot thật](TASK-004.md) | P0 | Claude + Gemini | 003, key và lệnh chạy live | PLANNED |
| [005 · Khám phá và thu thập giải](TASK-005.md) | P0 | Claude Code | 003 | ACCEPTED |
| [006 · Silver và hồ sơ chất lượng](TASK-006.md) | P0 | Claude Code | 003 | ACCEPTED |
| [007 · Spark batch và Gold](TASK-007.md) | P0 | Claude Code | 006 | ACCEPTED |
| [008 · Simulator Go](TASK-008.md) | P0 | Claude Code | 003 | ACCEPTED |
| [009 · Kafka và Structured Streaming](TASK-009.md) | P0 | Claude Code | 006,008 | ACCEPTED |
| [010 · Serving PostgreSQL và đối soát](TASK-010.md) | P0 | Claude Code | 007,009 | ACCEPTED |
| [011 · Tổng quan và lịch sử](TASK-011.md) | P0 | Claude Code | 010 | ACCEPTED |
| [012 · Giải đấu và trận mô phỏng](TASK-012.md) | P0 | Claude Code | 010 | ACCEPTED |
| [013 · Detector chiến thuật và đánh giá](TASK-013.md) | P1 | Claude Code | 007 | ACCEPTED |
| [014 · Tích hợp, chất lượng và benchmark](TASK-014.md) | P1 | Claude Code | 011,012,013 | ACCEPTED |
| [015 · Tái lập và chuẩn bị phát hành](TASK-015.md) | P1 | Claude Code | 014 | ACCEPTED |
| [016 · Đối soát pipeline trên snapshot thật](TASK-016.md) | P1 | Claude Code | 015 | ACCEPTED |

## Chuyển đổi đặc tả Phase 0

| Task cũ | Nơi tiếp nhận |
|---|---|
| 005 Silver Q6 | 006 |
| 006 detector Q7 | 013 AC1–2 |
| 007 đánh giá độc lập | 013 AC3–4 và QA riêng |
| 008 Spark Q8 | 007 batch, 013 parity episode, 014 benchmark |

## Dữ liệu từ TASK-016 trở đi

Theo quyết định của chủ dự án, mọi task từ TASK-016 phải dùng dữ liệu thật để nghiệm thu. Ưu tiên chạy lại snapshot thật được phép lưu ngoài Git. Fixture tổng hợp vẫn dùng cho unit test, hồi quy và ca biên. Nếu thiếu dữ liệu thật, ghi NOT RUN kèm lý do và để mở phần nghiệm thu tương ứng.

Khi giao task, nêu nguồn dữ liệu, phạm vi và cách kiểm chứng. Chỉ gọi API khi task được giao có phạm vi live và thông tin xác thực được cấp ngoài Git. Chỉ đưa bằng chứng tổng hợp đã lọc vào báo cáo và prompt.

## Điều kiện vận hành

`tools/wwdm.py` hỗ trợ 002–016. [TASK-016](TASK-016.md) dùng Workflow integration và snapshot Steam thật theo [hướng dẫn](../README.md#task-016). [TASK-005](TASK-005.md) dùng 003 và fixture F005. APPROVE của vòng offline chỉ áp dụng cho patch offline. AC4 dùng [lệnh live riêng](../README.md#task-005--kiểm-chứng-một-trận-giải) với quyền của chủ dự án, một giải, một trận và tối đa 4 GET. TASK-006 dùng Python và fixture F006. TASK-007 dùng PySpark, TASK-008 dùng Go. TASK-009–016 dùng cấu hình Workflow. Xem [các môi trường kiểm thử](../README.md#workflow-009016). Xem [hướng dẫn mở rộng](../README.md#thêm-task-offline) trước khi giao tự động. Xem [báo cáo 004](../reports/pilot.md) để biết phạm vi số đo tại thời điểm pilot.

```mermaid
flowchart LR
    T001 --> T002 --> T003 --> T004
    T003 --> T005
    T003 --> T006
    T006 --> T007
    T003 --> T008
    T006 --> T009
    T008 --> T009
    T007 --> T010
    T009 --> T010
    T010 --> T011
    T010 --> T012
    T007 --> T013
    T011 --> T014
    T012 --> T014
    T013 --> T014
    T014 --> T015
    T015 --> T016
    T005 -. dữ liệu giải nếu có .-> T012
```

Mũi tên liền là phụ thuộc bắt buộc. 006 và 008 dùng Steam. 013 có thể kiểm tra drill-down bằng CLI độc lập với UI, tích hợp tại 014.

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


## TASK-007 · Spark batch và Gold

Có trên main tại `d04e352`. Controller APPROVE offline vòng 5. Đạt 54 ca hồi quy Normalize, 35 unit Spark và 12 ca [nghiệm thu](../tests/acceptance/test_task007.py). Phạm vi gồm Bronze → Silver → Gold, đối soát chỉ số và kiểm tra ghi Parquet. Dữ liệu thật chưa chạy.

## TASK-008 · Simulator Go

Có trên main tại `da31332`. Controller APPROVE offline vòng 2. [Kiểm thử nghiệm thu](../tests/acceptance/task008_test.go) bao gồm timeline, tốc độ phát, tính tái lập và lỗi sink. Broker thuộc TASK-009.
