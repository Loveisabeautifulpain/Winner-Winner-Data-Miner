# TASK-002 · Client PUBG và asset

FR01–02 · Q2 · Sau 001

## Phạm vi

Claude thêm internal/pubg và mở rộng cmd/collector. Cho discover nhận --live thay file, yêu cầu key từ env. Thêm `collect --snapshot PATH --data-dir DIR --run-id ID`. Dùng mock transport trong task này. Thu tuần tự trước. Chưa bật chạy live tự động.

## Đọc trước

[API](../docs/research/pubg-api.md), [Bronze](../docs/architecture/data-model.md), [fixture](../docs/testing/fixtures.md)

## Acceptance criteria

- [ ] AC1 · Mock xác nhận URL, Accept, auth riêng Samples và optional UTC filter. Chế độ snapshot không yêu cầu key.
- [ ] AC2 · Fixture chứa asset đánh lạc hướng vẫn chọn a1. Sai ID, thiếu asset và response lỗi có reason riêng.
- [ ] AC3 · Đọc được gzip và JSON thường, từ chối body cụt, mảng rỗng, vượt giới hạn cấu hình. Hai file hợp lệ đúng path và byte sau giải nén.
- [ ] AC4 · Không lộ token trong redirect, log hoặc kết quả. Không gọi host thật trong test.

## Bàn giao

Dùng [mẫu PR](../docs/workflow/handoff.md). Gemini đối chiếu [chiến lược test](../docs/testing/test-strategy.md) và ChatGPT/Codex review cùng phiên bản.
