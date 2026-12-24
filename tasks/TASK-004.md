# TASK-004 · Pilot dữ liệu thật

FR01–02 · Q9 · Sau 003 và khi được giao chạy live

## Phạm vi

Claude chạy collector, Gemini đối soát độc lập. Ghi báo cáo đã khử định danh tại reports/pilot.md. Khởi đầu một trận rồi tăng dần. Không commit data root. Nếu chưa có key, chuẩn bị runbook và để live NOT RUN.

## Đọc trước

[Thí nghiệm](../docs/research/feasibility.md), [API](../docs/research/pubg-api.md), [Telemetry](../docs/research/telemetry.md)

## Acceptance criteria

- [ ] AC1 · Ghi shard, UTC, seed, commit, cấu hình, số ID khả dụng. Kiểm tra schema một trận trước batch 10 và mục tiêu 100 cặp, tối đa 150 ID.
- [ ] AC2 · Báo số thành công, thất bại từng loại, RPM, retries, byte lưu p50/p95, event count, wall time và dự báo dung lượng. Thiếu chỉ số ghi rõ lý do.
- [ ] AC3 · Chạy lại snapshot, đối soát số GET, skipped và checksum. Soát field bắt buộc cho rule và tỷ lệ trận squad đủ dữ liệu.
- [ ] AC4 · Ghi GO, REDUCE_SCOPE hoặc BLOCKED kèm lý do. Không ghi đạt mục tiêu nếu thiếu cặp thật.

## Bàn giao

Dùng [mẫu PR](../docs/workflow/handoff.md). Gemini đối chiếu [chiến lược test](../docs/testing/test-strategy.md) và ChatGPT/Codex review cùng phiên bản.
