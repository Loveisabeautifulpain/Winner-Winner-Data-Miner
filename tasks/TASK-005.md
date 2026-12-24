# TASK-005 · Chuẩn hóa Silver

FR03 · Q6 · Sau 004

## Phạm vi

Claude tạo pipelines/normalize và unit test Python. Đọc manifest hoàn chỉnh, xuất JSONL Silver và báo cáo chất lượng. Không thay đổi Bronze.

## Đọc trước

[Schema](../docs/architecture/data-model.md), [Telemetry](../docs/research/telemetry.md)

## Acceptance criteria

- [ ] AC1 · Một trận fixture có event sai thứ tự, null, loại lạ. Giữ event_index gốc, sort ổn định và không làm mất dòng không giải thích được.
- [ ] AC2 · Kiểm tra 3000 cm thành 30 m, UTC, team scope theo trận, phase unknown khi thiếu mốc. Không dùng dữ liệu phase tương lai.
- [ ] AC3 · Đếm accepted và rejected theo lý do, kiểm tra tổng bằng input. Báo tỷ lệ đủ team, location và timestamp.
- [ ] AC4 · Chạy lại cùng snapshot cho cùng dữ liệu logic. Đối soát thủ công ít nhất một trận thật với index raw khi có quyền.

## Bàn giao

Dùng [mẫu PR](../docs/workflow/handoff.md). Gemini đối chiếu [chiến lược test](../docs/testing/test-strategy.md) và ChatGPT/Codex review cùng phiên bản.
