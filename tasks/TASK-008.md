# TASK-008 · Spark batch và Gold

FR06 · Q8 · Sau 007 và xác nhận môi trường

## Phạm vi

Claude tạo pipelines/spark và benchmark. Gemini đối soát output. Dùng cùng snapshot, phiên bản rule và đơn vị với bản tham chiếu. Chưa xây API hay dashboard.

## Đọc trước

[HLD](../docs/architecture/high-level-design.md), [Schema](../docs/architecture/data-model.md), [ADR](../docs/architecture/decisions.md)

## Acceptance criteria

- [ ] AC1 · Silver Parquet, group theo khóa trận, sort ổn định. Đối chiếu episode ID, nhãn, evidence và số đếm với bản tham chiếu.
- [ ] AC2 · Gold đúng mẫu số, null khi 0. Rerun cùng snapshot không tăng số dòng. Thay partition không làm đổi kết quả logic.
- [ ] AC3 · Benchmark tối thiểu hai kích thước nếu đủ mẫu. Ghi phần cứng, số node, phiên bản, thời gian đọc, xử lý, ghi, shuffle, spill và throughput.
- [ ] AC4 · Phân biệt dữ liệu thật với nhân bản tải thử. Báo cả khi Spark chậm hơn, nêu bottleneck và đề xuất bước tiếp theo.

## Bàn giao

Dùng [mẫu PR](../docs/workflow/handoff.md). Gemini đối chiếu [chiến lược test](../docs/testing/test-strategy.md) và ChatGPT/Codex review cùng phiên bản.
