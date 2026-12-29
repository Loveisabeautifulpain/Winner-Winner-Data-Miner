# TASK-007 · Spark batch và Gold

P0 · Data Engineering & Analytics · ACCEPTED · [PRD](../docs/product/requirements.md) FR06

Phụ thuộc kỹ thuật gồm 006. Trước khi giao, kiểm tra [điều kiện vận hành](README.md) và [ADR](../docs/architecture/decisions.md).

## Mục tiêu, đầu vào và đầu ra

Bronze và oracle 006 → Silver và Gold Parquet bằng PySpark và Spark SQL. Claude Code chịu trách nhiệm triển khai và unit test trong `pipelines/spark`. Không chờ detector hoặc UI. Phiên bản Spark phải qua kiểm tra tương thích ADR 010.

Đọc [hợp đồng chính](../docs/architecture/high-level-design.md), [schema](../docs/architecture/data-model.md), [chỉ số](../docs/product/analytics.md) và [ca offline](../docs/testing/fixtures.md).

## Acceptance criteria

- [ ] AC1 · Đọc manifest, group theo M, sort ổn định và so từng E với tham chiếu kể cả partition cắt trận.
- [ ] AC2 · Q8 đúng distinct, tổng damage, mẫu số và null khi 0. Rerun và đổi partition không đổi kết quả logic.
- [ ] AC3 · Xuất contribution cho mọi chỉ số lịch sử cơ bản, kiểm tổng theo map, mode và phase. Thiếu rule giữ trạng thái unavailable.
- [ ] AC4 · So byte, scan và số file theo codec và partition trên cùng snapshot. Lỗi ghi không công bố staging.

## Kiểm thử và bàn giao

- Unit test offline từng phép biến đổi hoặc kiểm tra cấu hình ở trên với ca hợp lệ và ca lỗi. Dùng fixture F007, ghi expected và actual theo AC.
- Antigravity kiểm độc lập mọi AC theo [protocol](../docs/testing/test-strategy.md). Tính tay hai trận chung team_id và kiểm parity trên snapshot được phép. Giữ patch QA riêng.
- Với dữ liệu thật chỉ dùng snapshot được phép để đối soát cùng chỉ số, ghi N và sai lệch. Thiếu quyền hoặc nguồn ghi NOT RUN và lý do. Không tự gọi live.
- Hoàn tất khi đủ bằng chứng AC bắt buộc, regression và QA trên cùng head, Codex tổng hợp theo [review](../docs/workflow/review.md), chủ dự án nghiệm thu. [Handoff](../docs/workflow/handoff.md) ghi SHA, lệnh, phiên bản, fixture, exit code, kết quả đã lọc và finding còn mở.

## Điều kiện thực thi

| Thuộc tính | Giá trị |
|---|---|
| Runtime | PySpark |
| Phạm vi | pipelines/spark |
| Đầu vào | pipelines/normalize/__init__.py, docs/architecture/decisions.md, docs/architecture/data-model.md, docs/testing/fixtures.md |
| Chế độ | offline |

Dùng API của TASK-006 làm tham chiếu. Chạy Spark thật với local[2] trên fixture F007, dùng thư mục tạm cho test. Ghi số đo codec và partition, phiên bản Python, Java, Spark và Scala.
