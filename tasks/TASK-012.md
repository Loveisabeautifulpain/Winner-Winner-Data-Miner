# TASK-012 · Giải đấu và trận mô phỏng

P0 · Data Engineering & Analytics · ACCEPTED · [PRD](../docs/product/requirements.md) DATA05

Phụ thuộc kỹ thuật gồm 010. Trước khi giao, kiểm tra [điều kiện vận hành](README.md) và [ADR](../docs/architecture/decisions.md).

## Mục tiêu, đầu vào và đầu ra

tournament và session_view → hai khu vực giải và live. Claude Code chịu trách nhiệm triển khai và unit test trong `apps/dashboard`. Không dựng điểm giải hoặc mạo nhận live chính thức.

Đọc [hợp đồng chính](../docs/product/analytics.md), [schema](../docs/architecture/data-model.md), [chỉ số](../docs/product/analytics.md) và [ca offline](../docs/testing/fixtures.md).

## Acceptance criteria

- [ ] AC1 · Mock giải cho đúng listing, kết quả, đội, người, weapon và so sánh đủ điều kiện. Dữ liệu giải thật cần xác minh 005.
- [ ] AC2 · Thiếu nguồn báo unsupported. Steam vẫn phát có nhãn, Ranked tách riêng.
- [ ] AC3 · Từng mốc clock, alive, feed, damage, leaderboard và cửa sổ khớp fixture. Poll không trộn phiên, mất kết nối hiện stale.
- [ ] AC4 · Baseline cùng phase loại trận hiện tại và tương lai, thiếu N hoặc identity ẩn chênh lệch.

## Kiểm thử và bàn giao

- Unit test offline từng phép biến đổi hoặc kiểm tra cấu hình ở trên với ca hợp lệ và ca lỗi. Dùng fixture F012, ghi expected và actual theo AC.
- Antigravity kiểm độc lập mọi AC theo [protocol](../docs/testing/test-strategy.md). Tính tay timeline hai phiên và đối chiếu ảnh từng bộ lọc khi giải mất liên kết. Giữ patch QA riêng.
- Với dữ liệu thật chỉ dùng snapshot được phép để đối soát cùng chỉ số, ghi N và sai lệch. Thiếu quyền hoặc nguồn ghi NOT RUN và lý do. Không tự gọi live.
- Hoàn tất khi đủ bằng chứng AC bắt buộc, regression và QA trên cùng head, Codex tổng hợp theo [review](../docs/workflow/review.md), chủ dự án nghiệm thu. [Handoff](../docs/workflow/handoff.md) ghi SHA, lệnh, phiên bản, fixture, exit code, kết quả đã lọc và finding còn mở.

## Điều kiện thực thi

| Thuộc tính | Giá trị |
|---|---|
| Runtime | Workflow |
| Phạm vi | apps/dashboard |
| Đầu vào | tests/acceptance/test_task010.py |
| Chế độ | offline |
