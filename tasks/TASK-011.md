# TASK-011 · Tổng quan và lịch sử

P0 · Data Engineering & Analytics · ACCEPTED · [PRD](../docs/product/requirements.md) DATA04

Phụ thuộc kỹ thuật gồm 010. Trước khi giao, kiểm tra [điều kiện vận hành](README.md) và [ADR](../docs/architecture/decisions.md).

## Mục tiêu, đầu vào và đầu ra

overview và history → Streamlit và Plotly. Claude Code chịu trách nhiệm triển khai và unit test trong `apps/dashboard` và `services/serving`. Chỉ mở thêm `db/serving.sql` cho dữ liệu theo run. Không phụ thuộc nhãn hoặc giải.

### Quyết định mở rộng phạm vi

- CR-011-02 · Tầng serving nhận kết quả cuối của từng cặp từ `runs/{run_id}/results.jsonl` do bên nạp cung cấp và liên kết với snapshot tương ứng. Cung cấp view chỉ đọc `serving.overview_runs` theo snapshot, phiên bản chỉ số, run và các chiều lọc Overview. Đếm một lần mỗi (run_id, shard, match_id) có outcome complete, kể cả khi nạp lại. Không cộng skipped, failed hoặc pending. Không nhân bản các tổng Overview khi một trận xuất hiện trong nhiều run.
- Dashboard chỉ đọc PostgreSQL. Phân biệt run có dữ liệu hợp lệ nhưng không có complete (0) với thiếu thông tin run (null kèm lý do). Giữ tương thích với snapshot cũ. Kiểm thử hai run có trận trùng, cặp mới hoặc sửa, lọc và đổi snapshot.
- CR-011-04 · Tính unknown và tỷ lệ thiếu trên cùng tập trận sau lọc History. Kiểm tra trường hợp lọc M24 còn một trận với một hit đã biết, trận khác có hit thiếu vũ khí. Kỳ vọng unknown bằng 0 và tỷ lệ thiếu bằng 0%. Giữ kiểm tra N sau lọc phase và trạng thái thiếu byte khi không xác định được số trận thiếu.

Đọc [hợp đồng chính](../docs/product/analytics.md), [schema](../docs/architecture/data-model.md), [chỉ số](../docs/product/analytics.md) và [ca offline](../docs/testing/fixtures.md).

## Acceptance criteria

- [ ] AC1 · Từng biểu đồ hai khu vực đúng tử, mẫu và N fixture sau lọc map, mode và ngày. Đếm distinct theo shard và player_key, tách participant thiếu khóa theo F011.
- [ ] AC2 · Không có dữ liệu, mẫu số 0, thiếu tọa độ và rule có trạng thái riêng, không vẽ số 0 giả.
- [ ] AC3 · Đổi snapshot cập nhật toàn trang cùng phiên bản. Không gọi API nguồn hay đọc Bronze.
- [ ] AC4 · Hiện quality, unknown và provenance, không lộ ID gốc.

## Kiểm thử và bàn giao

- Unit test offline từng phép biến đổi hoặc kiểm tra cấu hình ở trên với ca hợp lệ và ca lỗi. Dùng fixture F011, ghi expected và actual theo AC.
- Antigravity kiểm độc lập mọi AC theo [protocol](../docs/testing/test-strategy.md). Đối chiếu từng hình với SQL độc lập, tắt quyền đọc raw và lưu ảnh fixture. Giữ patch QA riêng. QA-GAP-011-01 · Lưu ảnh SVG từng biểu đồ vào `$WWDM_QA_ARTIFACT_DIR/task011_fixture_figures` và ghi `manifest.json` cùng thư mục. Mỗi khóa là tên ảnh bỏ đuôi .svg, giá trị chứa `svg_sha256` là 16 ký tự hex đầu của SHA-256. Kiểm tra đủ ảnh theo danh sách biểu đồ fixture. Khi chạy hồi quy ngoài controller 011 và biến môi trường này chưa đặt, dùng thư mục tạm.
- Với dữ liệu thật chỉ dùng snapshot được phép để đối soát cùng chỉ số, ghi N và sai lệch. Thiếu quyền hoặc nguồn ghi NOT RUN và lý do. Không tự gọi live.
- Hoàn tất khi đủ bằng chứng AC bắt buộc, regression và QA trên cùng head, Codex tổng hợp theo [review](../docs/workflow/review.md), chủ dự án nghiệm thu. [Handoff](../docs/workflow/handoff.md) ghi SHA, lệnh, phiên bản, fixture, exit code, kết quả đã lọc và finding còn mở.

## Điều kiện thực thi

| Thuộc tính | Giá trị |
|---|---|
| Runtime | Workflow |
| Phạm vi | apps/dashboard, services/serving, db/serving.sql |
| Đầu vào | tests/acceptance/test_task010.py |
| Chế độ | offline |
