# TASK-005 · Khám phá và thu thập giải

P0 · Data Engineering & Analytics · ACCEPTED · [PRD](../docs/product/requirements.md) CORE01

Phụ thuộc kỹ thuật gồm 003. Trước khi giao, kiểm tra [điều kiện vận hành](README.md) và [ADR](../docs/architecture/decisions.md).

## Mục tiêu, đầu vào và đầu ra

Listing và detail mock hoặc đã xác minh → ma trận khả năng và snapshot Go. Claude Code chịu trách nhiệm triển khai và unit test trong `cmd/collector, internal/discovery, internal/pubg, internal/storage`. Dùng lại limiter, xác thực, chọn asset và ghi manifest của collector. Lưu listing, detail và liên kết theo schema ngoài Git. Không suy đoán route hay quota.

Đọc [hợp đồng chính](../docs/research/pubg-api.md), [schema](../docs/architecture/data-model.md), [chỉ số](../docs/product/analytics.md) và [ca offline](../docs/testing/fixtures.md).

## Acceptance criteria

Đã merge qua PR #7 (`af4357e`). QA offline đạt AC1–AC4. Báo cáo vòng 4 ghi AC4 live là NOT RUN. Checkbox AC4 để mở cho phần dữ liệu thật.

- [x] AC1 · Mock ID lặp và quan hệ rỗng cho danh sách distinct và không sinh trận giả.
- [x] AC2 · Mỗi bước có hàng ma trận kể cả unsupported, 401, 429 và asset thiếu. Che bí mật, giới hạn retry.
- [x] AC3 · Nhánh mock đầy đủ đi qua collector, kiểm manifest và rerun không tải lại. Nhánh thiếu giữ nguyên Steam.
- [ ] AC4 · Khi được cấp phép đối chiếu từng bước live và chỉ bật đường dẫn có bằng chứng.

## Kiểm thử và bàn giao

- Unit test offline từng phép biến đổi hoặc kiểm tra cấu hình ở trên với ca hợp lệ và ca lỗi. Dùng fixture F005, ghi expected và actual theo AC.
- Antigravity kiểm độc lập mọi AC theo [protocol](../docs/testing/test-strategy.md). Đếm request độc lập và kiểm tra không truyền key tới asset. Giữ patch QA riêng.
- Với dữ liệu thật chỉ dùng snapshot được phép để đối soát cùng chỉ số, ghi N và sai lệch. Thiếu quyền hoặc nguồn ghi NOT RUN và lý do. Chỉ chạy live khi có giao việc riêng, hạn mức và quyền ngoài Git.
- Hoàn tất khi đủ bằng chứng AC bắt buộc, regression và QA trên cùng head, Codex tổng hợp theo [review](../docs/workflow/review.md), chủ dự án nghiệm thu. [Handoff](../docs/workflow/handoff.md) ghi SHA, lệnh, phiên bản, fixture, exit code, kết quả đã lọc và finding còn mở.

## Điều kiện thực thi

| Thuộc tính | Giá trị |
|---|---|
| Runtime | Go |
| Phạm vi | cmd/collector, internal/pubg, internal/discovery, internal/storage |
| Đầu vào | tests/acceptance/task003_test.go, docs/research/pubg-api.md, docs/architecture/data-model.md, docs/testing/fixtures.md |
| Chế độ | offline |

### Ghi chú triển khai

Extend the existing Go tournament discovery and collector in place. Preserve mock APIs/default disabled behavior and Steam. Keep the change small. No agent may run live or see secrets/data. Explicit CLI: collector tournaments --live --tournament-id ID --run-id ID --data-dir DIR. Only one selected tournament, only its FIRST distinct match. Fixed GET https://api.pubg.com/tournaments then /tournaments/{id} (key from PUBG_API_KEY only to these), /shards/tournament/matches/{matchID} (no key), referenced HTTPS telemetry asset (no key, allow telemetry-cdn.pubg.com or telemetry-cdn.playbattlegrounds.com only). Reject redirects; hard cap 4 network GETs incl retries. Keep mock retry tests. Do not allow arbitrary live routes. No logging identifiers, URL, body or key. Save full raw listing/detail plus sidecars, scoped snapshot source tournament_live, one verified pair with sources.jsonl and capability.json (live evidence, per-stage counts, never claim unsampled coverage). Preserve scope across rerun; do not count out-of-scope matches as missing. Fail nonzero when selected linkage or collection incomplete. Controller will independently run existing Go collector on that snapshot offline for zero-GET verification. Fix CR-005-11: label outgoing fetch by actual operation not URL (e.g. request context in pubg.fetcher.get), preserve redirect accounting, include same-prefix asset unit regression. Fix CR-005-12: incomplete on conflicting owners in Run/Rerun, retain null owner and dedup. Add focused unit tests for both, and mock live selection, bounds and key isolation. Keep existing tests.

**QA** — Existing F005, AC1–AC4. Add focused independent tests for same-prefix asset accounting, conflicting owners, opt-in CLI, rate and credential boundaries. Keep previous QA, avoid duplicating unchanged tests. One Go block for the requested file only.
