# TASK-013 · Detector chiến thuật và đánh giá

P1 · Data Engineering & Analytics · ACCEPTED · [PRD](../docs/product/requirements.md) FR04,FR05,FR07

Phụ thuộc kỹ thuật gồm 007. Trước khi giao, kiểm tra [điều kiện vận hành](README.md) và [ADR](../docs/architecture/decisions.md).

## Mục tiêu, đầu vào và đầu ra

Silver → CLI, episodes, Gold, timeline và đánh giá độc lập. Claude Code chịu trách nhiệm triển khai và unit test trong `pipelines/episodes, pipelines/spark, services/serving và apps/dashboard nếu đã có`. Không đổi ngưỡng trên holdout hay suy ý định.

Đọc [hợp đồng chính](../docs/domain/semantic-events.md), [schema](../docs/architecture/data-model.md), [chỉ số](../docs/product/analytics.md) và [ca offline](../docs/testing/fixtures.md).

## Acceptance criteria

- [ ] AC1 · Q7 S01–S15, team trùng qua trận và hai đội ngoài cùng timestamp. Một dòng mỗi episode/version có reason, phase, distance, evidence. Nhiều C không cộng đôi.
- [ ] AC2 · Baseline thời gian và third_party_v0.1 chung episode, chứng minh S05. Rerun và Spark khớp ID, nhãn, evidence, counts. Chọn nhóm mở timeline tới index.
- [ ] AC3 · Ghi seed, split theo trận, mẫu đo riêng chẩn đoán, số người gán nhãn mù, đồng thuận và uncertain. Thiếu nhãn người ghi NOT RUN.
- [ ] AC4 · Hai rule có confusion matrix, precision, recall, F1, coverage, recall toàn phần và N/A khi chia 0. Báo lỗi cụ thể nếu có và quyết định giữ/sửa/thu hẹp. So tỷ lệ theo map, hit/phút theo phase, damage theo cự ly và cohort bot. So giải với public khi nguồn tương thích, ghi N và giới hạn.

## Kiểm thử và bàn giao

- Unit test offline từng phép biến đổi hoặc kiểm tra cấu hình ở trên với ca hợp lệ và ca lỗi. Dùng fixture F013, ghi expected và actual theo AC.
- Antigravity kiểm độc lập mọi AC theo [protocol](../docs/testing/test-strategy.md). Antigravity cùng người gán nhãn lập reports/semantic-evaluation.md riêng, thử đoạn ngoài episode. ChatGPT phân tích lỗi. Giữ patch QA riêng.
- Với dữ liệu thật chỉ dùng snapshot được phép để đối soát cùng chỉ số, ghi N và sai lệch. Thiếu quyền hoặc nguồn ghi NOT RUN và lý do. Không tự gọi live.
- Hoàn tất khi đủ bằng chứng AC bắt buộc, regression và QA trên cùng head, Codex tổng hợp theo [review](../docs/workflow/review.md), chủ dự án nghiệm thu. [Handoff](../docs/workflow/handoff.md) ghi SHA, lệnh, phiên bản, fixture, exit code, kết quả đã lọc và finding còn mở.

## Điều kiện thực thi

| Thuộc tính | Giá trị |
|---|---|
| Runtime | Workflow |
| Phạm vi | pipelines/episodes, pipelines/spark, services/serving, apps/dashboard |
| Đầu vào | tests/acceptance/test_task007.py |
| Chế độ | offline |
