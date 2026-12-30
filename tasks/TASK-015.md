# TASK-015 · Tái lập và chuẩn bị phát hành

P1 · Data Engineering & Analytics · ACCEPTED · [PRD](../docs/product/requirements.md) PLATFORM02

Phụ thuộc kỹ thuật gồm 014. Trước khi giao, kiểm tra [điều kiện vận hành](README.md) và [ADR](../docs/architecture/decisions.md).

## Mục tiêu, đầu vào và đầu ra

Bản tích hợp → runbook, release manifest mẫu và demo. Claude Code chịu trách nhiệm triển khai và unit test trong `docs, infra/compose, dependency locks`. Không tạo tag, branch release hoặc deploy thật.

Đọc [hợp đồng chính](../docs/roadmaps/data-engineering.md), [schema](../docs/architecture/data-model.md), [chỉ số](../docs/product/analytics.md) và [ca offline](../docs/testing/fixtures.md).

## Acceptance criteria

- [ ] AC1 · Đủ trường hồ sơ phát hành, khóa phiên bản qua smoke test và đối chiếu checksum trước chạy.
- [ ] AC2 · Từ môi trường sạch chạy offline lịch sử, A, B và fallback Steam theo runbook, lưu tổng kỳ vọng từng bước.
- [ ] AC3 · Restart từ checkpoint và dựng lại từ snapshot khớp logic. Checksum sai dừng trước publish.
- [ ] AC4 · Liệt kê giới hạn, phần NOT RUN và phương án rollback về snapshot trước.

## Kiểm thử và bàn giao

- Unit test offline từng phép biến đổi hoặc kiểm tra cấu hình ở trên với ca hợp lệ và ca lỗi. Dùng fixture F015, ghi expected và actual theo AC.
- Antigravity kiểm độc lập mọi AC theo [protocol](../docs/testing/test-strategy.md). Tái hiện độc lập không có mạng ngoài, so kết quả với manifest và kiểm dữ liệu nằm ngoài Git. Giữ patch QA riêng.
- Với dữ liệu thật chỉ dùng snapshot được phép để đối soát cùng chỉ số, ghi N và sai lệch. Thiếu quyền hoặc nguồn ghi NOT RUN và lý do. Không tự gọi live.
- Hoàn tất khi đủ bằng chứng AC bắt buộc, regression và QA trên cùng head, Codex tổng hợp theo [review](../docs/workflow/review.md), chủ dự án nghiệm thu. [Handoff](../docs/workflow/handoff.md) ghi SHA, lệnh, phiên bản, fixture, exit code, kết quả đã lọc và finding còn mở.

## Điều kiện thực thi

| Thuộc tính | Giá trị |
|---|---|
| Runtime | Workflow |
| Phạm vi | infra/compose, docs, locks |
| Đầu vào | tests/acceptance/test_task014.py |
| Chế độ | offline |
