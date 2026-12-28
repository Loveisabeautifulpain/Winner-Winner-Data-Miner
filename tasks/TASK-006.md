# TASK-006 · Silver và hồ sơ chất lượng

P0 · Data Engineering & Analytics · PLANNED · [PRD](../docs/product/requirements.md) FR03

Phụ thuộc kỹ thuật gồm 003. Trước khi giao, kiểm tra [điều kiện vận hành](README.md) và [ADR](../docs/architecture/decisions.md).

## Mục tiêu, đầu vào và đầu ra

Manifest Steam → Silver tham chiếu Python JSONL và quality. Claude Code chịu trách nhiệm triển khai và unit test trong `pipelines/normalize`. Không sửa Bronze hay đợi giải.

Đọc [hợp đồng chính](../docs/research/telemetry.md), [schema](../docs/architecture/data-model.md), [chỉ số](../docs/product/analytics.md) và [ca offline](../docs/testing/fixtures.md).

## Acceptance criteria

- [ ] AC1 · Q6 với null, loại lạ và đảo thứ tự giữ index gốc, sort ổn định. Số accepted cộng rejected bằng input theo từng loại.
- [ ] AC2 · 3000 cm thành 30 m, UTC, tách team trùng qua trận, thiếu mốc ghi unknown, không dùng phase tương lai.
- [ ] AC3 · Báo coverage team, location, timestamp, duration, bot, lý do và eligibility từng feature. Training rỗng không vào mẫu roster.
- [ ] AC4 · Rerun cho cùng dòng logic. Khi có quyền đối chiếu ít nhất một trận thật với index raw.

## Kiểm thử và bàn giao

- Unit test offline từng phép biến đổi hoặc kiểm tra cấu hình ở trên với ca hợp lệ và ca lỗi. Dùng fixture F006, ghi expected và actual theo AC.
- Antigravity kiểm độc lập mọi AC theo [protocol](../docs/testing/test-strategy.md). Tự đếm theo mode và thử checksum sai cùng hai shard trùng ID. Giữ patch QA riêng.
- Với dữ liệu thật chỉ dùng snapshot được phép để đối soát cùng chỉ số, ghi N và sai lệch. Thiếu quyền hoặc nguồn ghi NOT RUN và lý do. Không tự gọi live.
- Hoàn tất khi đủ bằng chứng AC bắt buộc, regression và QA trên cùng head, Codex tổng hợp theo [review](../docs/workflow/review.md), chủ dự án nghiệm thu. [Handoff](../docs/workflow/handoff.md) ghi SHA, lệnh, phiên bản, fixture, exit code, kết quả đã lọc và finding còn mở.
