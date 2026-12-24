# TASK-003 · Collector phục hồi được

FR02 · Q3–Q5 · Sau 002

## Phạm vi

Claude bổ sung internal/collector, storage, limiter, unit test, Dockerfile và runbook. Mở rộng collect với --workers và --timeout. Một tiến trình cho mỗi data root. Không thêm Redis hay queue.

## Đọc trước

[API](../docs/research/pubg-api.md), [Data model](../docs/architecture/data-model.md), [HLD](../docs/architecture/high-level-design.md)

## Acceptance criteria

- [ ] AC1 · Worker mặc định 2, không vượt cấu hình. Test clock giả chứng minh quota, Retry-After, 429, 5xx, lỗi vĩnh viễn và hủy lúc backoff.
- [ ] AC2 · Ghi file atomically và manifest cuối. Mô phỏng crash, checksum hỏng, duplicate đồng thời. Không tải lại phần tốt khi có đủ thông tin kiểm chứng.
- [ ] AC3 · Rerun snapshot với run ID mới không GET cặp tốt. Một lỗi không dừng các ID độc lập. Summary cân bằng, có failed hoặc pending thì exit nonzero.
- [ ] AC4 · Chạy Go test và race test nếu hỗ trợ. Docker build có hướng dẫn mount data và truyền env lúc chạy, không nhúng key.

## Bàn giao

Dùng [mẫu PR](../docs/workflow/handoff.md). Gemini đối chiếu [chiến lược test](../docs/testing/test-strategy.md) và ChatGPT/Codex review cùng phiên bản.
