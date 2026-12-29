# TASK-010 · Serving PostgreSQL và đối soát

P0 · Data Engineering & Analytics · ACCEPTED · [PRD](../docs/product/requirements.md) DATA03

Phụ thuộc kỹ thuật gồm 007,009. Trước khi giao, kiểm tra [điều kiện vận hành](README.md) và [ADR](../docs/architecture/decisions.md).

## Mục tiêu, đầu vào và đầu ra

Gold, ledger và coverage → historical, recent, unified, session_view và view phân tích. Claude Code chịu trách nhiệm triển khai và unit test trong `services/serving, db, infra/compose`. Không scan raw theo request.

Đọc [hợp đồng chính](../docs/architecture/streaming.md), [schema](../docs/architecture/data-model.md), [chỉ số](../docs/product/analytics.md) và [ca offline](../docs/testing/fixtures.md).

## Acceptance criteria

- [ ] AC1 · A với M cũ và M mới đếm hai trước và sau chuyển coverage, retry không tăng tổng.
- [ ] AC2 · Lỗi giữa publish rollback toàn bộ. Hai reader chỉ thấy generation đầy đủ. Sửa revision thay đúng đóng góp cũ.
- [ ] AC3 · B phát cùng M hai phiên, checksum logic và distinct canonical bất biến. Từ chối writer B ghi bảng chuẩn.
- [ ] AC4 · Kiểm view theo hợp đồng chỉ số, baseline loại chính M và tương lai, N thiếu trả null.

## Kiểm thử và bàn giao

- Unit test offline từng phép biến đổi hoặc kiểm tra cấu hình ở trên với ca hợp lệ và ca lỗi. Dùng fixture F010, ghi expected và actual theo AC.
- Antigravity kiểm độc lập mọi AC theo [protocol](../docs/testing/test-strategy.md). So SQL với oracle từ snapshot trước và sau crash, thử writer cũ và hai shard. Giữ patch QA riêng.
- Với dữ liệu thật chỉ dùng snapshot được phép để đối soát cùng chỉ số, ghi N và sai lệch. Thiếu quyền hoặc nguồn ghi NOT RUN và lý do. Không tự gọi live.
- Hoàn tất khi đủ bằng chứng AC bắt buộc, regression và QA trên cùng head, Codex tổng hợp theo [review](../docs/workflow/review.md), chủ dự án nghiệm thu. [Handoff](../docs/workflow/handoff.md) ghi SHA, lệnh, phiên bản, fixture, exit code, kết quả đã lọc và finding còn mở.

## Điều kiện thực thi

| Thuộc tính | Giá trị |
|---|---|
| Runtime | Workflow |
| Phạm vi | services/serving, db, infra/compose |
| Đầu vào | tests/acceptance/test_task009.py, tests/acceptance/test_task007.py |
| Chế độ | offline |
