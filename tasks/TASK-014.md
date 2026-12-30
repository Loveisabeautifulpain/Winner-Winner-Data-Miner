# TASK-014 · Tích hợp, chất lượng và benchmark

P1 · Data Engineering & Analytics · ACCEPTED · [PRD](../docs/product/requirements.md) PLATFORM01

Phụ thuộc kỹ thuật gồm 011,012,013. Trước khi giao, kiểm tra [điều kiện vận hành](README.md) và [ADR](../docs/architecture/decisions.md).

## Mục tiêu, đầu vào và đầu ra

Snapshot và kịch bản lỗi → báo cáo parity và phép đo. Claude Code chịu trách nhiệm triển khai và unit test trong `benchmarks, reports`. Đọc thêm [đối soát](../docs/architecture/streaming.md). Không đặt trước SLA hoặc kết luận Spark nhanh hơn.

Đọc [hợp đồng chính](../docs/testing/test-strategy.md), [schema](../docs/architecture/data-model.md), [chỉ số](../docs/product/analytics.md) và [ca offline](../docs/testing/fixtures.md).

## Acceptance criteria

- [ ] AC1 · Đối chiếu Bronze tới dashboard cho A/B, kể cả lỗi giữa publish và phát lặp.
- [ ] AC2 · Báo volume, velocity, variety và tài nguyên theo protocol, tách thời gian mạng, xử lý và replay.
- [ ] AC3 · So JSON/Parquet, reference/Spark, tốc độ và partition Kafka, ít nhất hai cỡ nếu đủ mẫu, tách tải nhân bản.
- [ ] AC4 · Lưu lần đo gốc, độ phân tán, bottleneck kể cả Spark chậm và đề xuất bước tiếp theo.

## Kiểm thử và bàn giao

- Unit test offline từng phép biến đổi hoặc kiểm tra cấu hình ở trên với ca hợp lệ và ca lỗi. Dùng fixture F014, ghi expected và actual theo AC.
- Antigravity kiểm độc lập mọi AC theo [protocol](../docs/testing/test-strategy.md). Lặp độc lập một cấu hình và kiểm checksum, mẫu số, trạng thái sau phục hồi. Giữ patch QA riêng.
- Với dữ liệu thật chỉ dùng snapshot được phép để đối soát cùng chỉ số, ghi N và sai lệch. Thiếu quyền hoặc nguồn ghi NOT RUN và lý do. Không tự gọi live.
- Hoàn tất khi đủ bằng chứng AC bắt buộc, regression và QA trên cùng head, Codex tổng hợp theo [review](../docs/workflow/review.md), chủ dự án nghiệm thu. [Handoff](../docs/workflow/handoff.md) ghi SHA, lệnh, phiên bản, fixture, exit code, kết quả đã lọc và finding còn mở.

## Điều kiện thực thi

| Thuộc tính | Giá trị |
|---|---|
| Runtime | Workflow |
| Phạm vi | benchmarks, reports |
| Đầu vào | tests/acceptance/test_task011.py, tests/acceptance/test_task012.py, tests/acceptance/test_task013.py |
| Chế độ | offline |
