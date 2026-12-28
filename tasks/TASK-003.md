# TASK-003 · Collector phục hồi được

FR02 · Q3–Q5 · Sau 002

## Phạm vi

Claude bổ sung internal/collector, storage, limiter, unit test, Dockerfile và runbook. Mở rộng collect với --workers và --timeout. Một tiến trình cho mỗi data root. Không thêm Redis hay queue.

## Đọc trước

[API](../docs/research/pubg-api.md), [Data model](../docs/architecture/data-model.md), [HLD](../docs/architecture/high-level-design.md)

## Acceptance criteria

- [x] AC1 · Worker mặc định 2, không vượt cấu hình. Test clock giả chứng minh quota, Retry-After, 429, 5xx, lỗi vĩnh viễn và hủy lúc backoff.
- [x] AC2 · Ghi file atomically và manifest cuối. Mô phỏng crash, checksum hỏng, duplicate đồng thời. Không tải lại phần tốt khi có đủ thông tin kiểm chứng.
- [x] AC3 · Rerun snapshot với run ID mới không GET cặp tốt. Một lỗi không dừng các ID độc lập. Summary cân bằng, có failed hoặc pending thì exit nonzero.
- [x] AC4 · Chạy Go test và race test nếu hỗ trợ. Docker build có hướng dẫn mount data và truyền env lúc chạy, không nhúng key.

## Bàn giao

Dùng [mẫu PR](../docs/workflow/handoff.md). Antigravity đối chiếu [chiến lược test](../docs/testing/test-strategy.md) và Codex review cùng phiên bản.

## Điều kiện thực thi

| Thuộc tính | Giá trị |
|---|---|
| Runtime | Go |
| Phạm vi | cmd/collector, internal/pubg, internal/discovery, internal/collector, internal/storage, internal/limiter |
| File bổ sung | services/collector.md, Dockerfile, .dockerignore, services/collector/Dockerfile |
| Đầu vào | tests/acceptance/task002_test.go |
| Chế độ | offline |

### Ghi chú triển khai

Implement bounded workers, timeout, quota, retry with injectable clock, cancellation, atomic recovery and idempotence per contract. Keep TASK-002 compatible. No Redis/queue. Include cmd/collector/replay_test.go with TestLocalReplay003, skipped unless WWDM_REPLAY points to an input folder containing matches and telemetry subfolders with matching filenames <id>.json (possibly recursively under shard). Use read-only paired raw response bytes, never send a real request. Inject mock transport into actual production collection pipeline for each pair, then rerun with fresh run ID and same temp storage, assert skipped and zero GETs. Assert first run complete, stored bytes and manifest checksums. Use t.TempDir per pair. Require exactly WWDM_LIMIT pairs, walk recursively, including flat layout (default shard steam). Batch size is set by the controller. Use fake clock and avoid sleeping. Avoid logging any raw errors. On success print exactly one standalone line via fmt.Printf("REPLAY_OK pairs=%d\n", verified). On failure use t.Fatalf("REPLAY_FAIL reason=CHECKSUM") or another exact reason from: MATCH_JSON MATCH_ID ASSET TELEMETRY_JSON EMPTY SIZE REDIRECT AUTH TIMEOUT WRITE CHECKSUM MANIFEST SUMMARY RERUN EXTRA_GET OTHER. Never output IDs, paths, URLs, payloads or raw errors. Never read real data yourself. Controller performs offline replay after synthetic checks. Document usage. Preserve the runbook or create services/collector.md if absent.

**QA** — worker bounds, shared quota, retries, crash recovery, checksum, duplicates, skipped and cancellation
