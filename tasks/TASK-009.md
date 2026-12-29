# TASK-009 · Kafka và Structured Streaming

P0 · Data Engineering & Analytics · ACCEPTED · [PRD](../docs/product/requirements.md) DATA02

Phụ thuộc kỹ thuật gồm 006,008. Trước khi giao, kiểm tra [điều kiện vận hành](README.md) và [ADR](../docs/architecture/decisions.md).

## Mục tiêu, đầu vào và đầu ra

Publisher A và simulator B → Kafka và contribution tăng dần. Claude Code chịu trách nhiệm triển khai và unit test trong `internal/simulator, pipelines/stream, infra/compose`. Không ghi Gold chuẩn từ B.

Đọc [hợp đồng chính](../docs/architecture/streaming.md), [schema](../docs/architecture/data-model.md), [chỉ số](../docs/product/analytics.md) và [ca offline](../docs/testing/fixtures.md).

## Acceptance criteria

- [ ] AC1 · Kiểm key, topic, ack, revision, tra cứu roster và control bằng broker một node. Thiếu roster vẫn đếm event, alive trả unknown. Backpressure giới hạn queue theo cấu hình.
- [ ] AC2 · Hai ngày lịch sử xen kẽ vẫn đủ event, sai schema vào quarantine. Kiểm biên cửa sổ 60 giây và sự kiện trễ.
- [ ] AC3 · Dừng sau ghi trước checkpoint, restart cho cùng tổng như chạy liền. Retry không cộng đôi.
- [ ] AC4 · Đối chiếu state, late correction, cleanup sau grace và incomplete khi mất control. Ghi lag và backlog.

## Kiểm thử và bàn giao

- Unit test offline từng phép biến đổi hoặc kiểm tra cấu hình ở trên với ca hợp lệ và ca lỗi. Dùng fixture F009, ghi expected và actual theo AC.
- Antigravity kiểm độc lập mọi AC theo [protocol](../docs/testing/test-strategy.md). Chèn duplicate, đảo thứ tự và restart broker, tính tay tổng theo phiên. Giữ patch QA riêng.
- Với dữ liệu thật chỉ dùng snapshot được phép để đối soát cùng chỉ số, ghi N và sai lệch. Thiếu quyền hoặc nguồn ghi NOT RUN và lý do. Không tự gọi live.
- Hoàn tất khi đủ bằng chứng AC bắt buộc, regression và QA trên cùng head, Codex tổng hợp theo [review](../docs/workflow/review.md), chủ dự án nghiệm thu. [Handoff](../docs/workflow/handoff.md) ghi SHA, lệnh, phiên bản, fixture, exit code, kết quả đã lọc và finding còn mở.

## Điều kiện thực thi

| Thuộc tính | Giá trị |
|---|---|
| Runtime | Workflow |
| Phạm vi | pipelines/stream, internal/simulator, infra/compose |
| Đầu vào | tests/acceptance/task008_test.go, tests/acceptance/test_task006.py |
| Chế độ | offline |
