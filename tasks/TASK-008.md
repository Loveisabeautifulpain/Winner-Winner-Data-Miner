# TASK-008 · Simulator Go

P0 · Data Engineering & Analytics · ACCEPTED · [PRD](../docs/product/requirements.md) DATA01

Phụ thuộc kỹ thuật gồm 003. Trước khi giao, kiểm tra [điều kiện vận hành](README.md) và [ADR](../docs/architecture/decisions.md).

## Mục tiêu, đầu vào và đầu ra

M và manifest → chuỗi envelope B qua sink thử, báo cáo phiên. Claude Code chịu trách nhiệm triển khai và unit test trong `cmd/simulator, internal/simulator`. Không dùng replay test của collector hay cần broker.

Đọc [hợp đồng chính](../docs/architecture/streaming.md), [schema](../docs/architecture/data-model.md), [chỉ số](../docs/product/analytics.md) và [ca offline](../docs/testing/fixtures.md).

## Acceptance criteria

- [ ] AC1 · Chọn Steam hoặc giải có nguồn, giữ E và timestamp, tie theo index, ghi reject cho timestamp hỏng.
- [ ] AC2 · Clock giả kiểm 1x, 5x, 10x, 30x theo lịch tuyệt đối, gap 30 giây ở 10x bằng 3 giây.
- [ ] AC3 · Hai lần chạy ID phiên khác, chuỗi E như nhau, fixture có seed và clock cố định tái lập được.
- [ ] AC4 · Đối soát sent, reject, elapsed, throughput, control cuối và trạng thái failed khi sink lỗi.

## Kiểm thử và bàn giao

- Unit test offline từng phép biến đổi hoặc kiểm tra cấu hình ở trên với ca hợp lệ và ca lỗi. Dùng fixture F008, ghi expected và actual theo AC.
- Antigravity kiểm độc lập mọi AC theo [protocol](../docs/testing/test-strategy.md). Dựng timeline độc lập có tie và kiểm không đổi checksum Bronze. Giữ patch QA riêng.
- Với dữ liệu thật chỉ dùng snapshot được phép để đối soát cùng chỉ số, ghi N và sai lệch. Thiếu quyền hoặc nguồn ghi NOT RUN và lý do. Không tự gọi live.
- Hoàn tất khi đủ bằng chứng AC bắt buộc, regression và QA trên cùng head, Codex tổng hợp theo [review](../docs/workflow/review.md), chủ dự án nghiệm thu. [Handoff](../docs/workflow/handoff.md) ghi SHA, lệnh, phiên bản, fixture, exit code, kết quả đã lọc và finding còn mở.

## Điều kiện thực thi

| Thuộc tính | Giá trị |
|---|---|
| Runtime | Go |
| Phạm vi | cmd/simulator, internal/simulator |
| Đầu vào | tests/acceptance/task003_test.go |
| Chế độ | offline |
