# TASK-005 · Khám phá và thu thập giải

P0 · Data Engineering & Analytics · PLANNED · [PRD](../docs/product/requirements.md) CORE01

Phụ thuộc kỹ thuật gồm 003. Trước khi giao, kiểm tra [điều kiện vận hành](README.md) và [ADR](../docs/architecture/decisions.md).

## Mục tiêu, đầu vào và đầu ra

Listing và detail mock hoặc đã xác minh → ma trận khả năng và snapshot Go. Claude Code chịu trách nhiệm triển khai và unit test trong `cmd/collector, internal/discovery, internal/pubg, internal/storage`. Dùng lại limiter, xác thực, chọn asset và ghi manifest của collector. Lưu listing, detail và liên kết theo schema ngoài Git. Không suy đoán route hay quota.

Đọc [hợp đồng chính](../docs/research/pubg-api.md), [schema](../docs/architecture/data-model.md), [chỉ số](../docs/product/analytics.md) và [ca offline](../docs/testing/fixtures.md).

## Acceptance criteria

- [ ] AC1 · Mock ID lặp và quan hệ rỗng cho danh sách distinct và không sinh trận giả.
- [ ] AC2 · Mỗi bước có hàng ma trận kể cả unsupported, 401, 429 và asset thiếu. Che bí mật, giới hạn retry.
- [ ] AC3 · Nhánh mock đầy đủ đi qua collector, kiểm manifest và rerun không tải lại. Nhánh thiếu giữ nguyên Steam.
- [ ] AC4 · Khi được cấp phép đối chiếu từng bước live và chỉ bật đường dẫn có bằng chứng.

## Kiểm thử và bàn giao

- Unit test offline từng phép biến đổi hoặc kiểm tra cấu hình ở trên với ca hợp lệ và ca lỗi. Dùng fixture F005, ghi expected và actual theo AC.
- Antigravity kiểm độc lập mọi AC theo [protocol](../docs/testing/test-strategy.md). Đếm request độc lập và kiểm tra không truyền key tới asset. Giữ patch QA riêng.
- Với dữ liệu thật chỉ dùng snapshot được phép để đối soát cùng chỉ số, ghi N và sai lệch. Thiếu quyền hoặc nguồn ghi NOT RUN và lý do. Chỉ chạy live khi có giao việc riêng, hạn mức và quyền ngoài Git.
- Hoàn tất khi đủ bằng chứng AC bắt buộc, regression và QA trên cùng head, Codex tổng hợp theo [review](../docs/workflow/review.md), chủ dự án nghiệm thu. [Handoff](../docs/workflow/handoff.md) ghi SHA, lệnh, phiên bản, fixture, exit code, kết quả đã lọc và finding còn mở.
