# TASK-011 · Tổng quan và lịch sử

P0 · Data Engineering & Analytics · PLANNED · [PRD](../docs/product/requirements.md) DATA04

Phụ thuộc kỹ thuật gồm 010. Trước khi giao, kiểm tra [điều kiện vận hành](README.md) và [ADR](../docs/architecture/decisions.md).

## Mục tiêu, đầu vào và đầu ra

overview và history → Streamlit và Plotly. Claude Code chịu trách nhiệm triển khai và unit test trong `apps/dashboard`. Không phụ thuộc nhãn hoặc giải.

Đọc [hợp đồng chính](../docs/product/analytics.md), [schema](../docs/architecture/data-model.md), [chỉ số](../docs/product/analytics.md) và [ca offline](../docs/testing/fixtures.md).

## Acceptance criteria

- [ ] AC1 · Từng biểu đồ hai khu vực đúng tử, mẫu và N fixture sau lọc map, mode và ngày. Đếm distinct theo shard và player_key, tách participant thiếu khóa theo F011.
- [ ] AC2 · Không có dữ liệu, mẫu số 0, thiếu tọa độ và rule có trạng thái riêng, không vẽ số 0 giả.
- [ ] AC3 · Đổi snapshot cập nhật toàn trang cùng phiên bản. Không gọi API nguồn hay đọc Bronze.
- [ ] AC4 · Hiện quality, unknown và provenance, không lộ ID gốc.

## Kiểm thử và bàn giao

- Unit test offline từng phép biến đổi hoặc kiểm tra cấu hình ở trên với ca hợp lệ và ca lỗi. Dùng fixture F011, ghi expected và actual theo AC.
- Antigravity kiểm độc lập mọi AC theo [protocol](../docs/testing/test-strategy.md). Đối chiếu từng hình với SQL độc lập, tắt quyền đọc raw và lưu ảnh fixture. Giữ patch QA riêng.
- Với dữ liệu thật chỉ dùng snapshot được phép để đối soát cùng chỉ số, ghi N và sai lệch. Thiếu quyền hoặc nguồn ghi NOT RUN và lý do. Không tự gọi live.
- Hoàn tất khi đủ bằng chứng AC bắt buộc, regression và QA trên cùng head, Codex tổng hợp theo [review](../docs/workflow/review.md), chủ dự án nghiệm thu. [Handoff](../docs/workflow/handoff.md) ghi SHA, lệnh, phiên bản, fixture, exit code, kết quả đã lọc và finding còn mở.

## Điều kiện thực thi

| Thuộc tính | Giá trị |
|---|---|
| Runtime | Workflow |
| Phạm vi | apps/dashboard |
| Đầu vào | tests/acceptance/test_task010.py |
| Chế độ | offline |
