# TASK-006 · Third-party detector

FR04 · Q7 · Sau 005

## Phạm vi

Claude tạo pipelines/episodes và unit test. Triển khai baseline và third_party_v0.1 trên Silver. Không tự chỉnh ngưỡng để tăng điểm.

## Đọc trước

[Rule](../docs/domain/semantic-events.md), [Ca chuẩn](../docs/testing/fixtures.md), [Schema](../docs/architecture/data-model.md)

## Acceptance criteria

- [ ] AC1 · S01–S15 đúng cho cặp A–B. Test thêm hai trận trùng teamId và hai đội ngoài cùng timestamp.
- [ ] AC2 · Xuất một dòng mỗi episode và version, có reason, evidence, distance và phase. Không đếm hai lần khi nhiều C.
- [ ] AC3 · Baseline và rule không gian dùng cùng tập episode. Chứng minh khác biệt S05.
- [ ] AC4 · Kết quả ổn định qua rerun, có CLI và ví dụ timeline truy vết từ nhãn về index.

## Bàn giao

Dùng [mẫu PR](../docs/workflow/handoff.md). Gemini đối chiếu [chiến lược test](../docs/testing/test-strategy.md) và ChatGPT/Codex review cùng phiên bản.
