# TASK-001 · CLI và snapshot offline

FR01 · Q1 · Không phụ thuộc API key

## Phạm vi

Claude tạo go.mod, cmd/collector, internal/discovery, unit test, .gitignore và hướng dẫn chạy trong services/collector.md. Từ root, hỗ trợ `go run ./cmd/collector discover --shard steam --input samples.json --data-dir data --run-id demo`. Đọc JSON Samples từ file hoặc thay --input bằng --ids với file một ID mỗi dòng. Hai cờ loại trừ nhau. Chưa triển khai HTTP, worker hoặc Spark.

## Đọc trước

[Data contract](../docs/architecture/data-model.md), [fixture HTTP](../docs/testing/fixtures.md), [ADR 002](../docs/architecture/decisions.md)

## Acceptance criteria

- [ ] AC1 · Fixture Samples cho đúng hai dòng m1 và m2 theo thứ tự xuất hiện đầu tiên trong `data/runs/demo/ids.jsonl`. Source là samples_file hoặc ids_file, discovered_at UTC.
- [ ] AC2 · ID cùng shard lặp chỉ xuất một lần. Bỏ dòng trắng, trim khoảng trắng. ID hoặc run ID không an toàn, JSON sai, thiếu matches hay hai cờ input cùng lúc trả nonzero và không xuất snapshot dở. Mảng rỗng hợp lệ tạo file rỗng.
- [ ] AC3 · Không ghi đè run ID đã tồn tại. Không network, không cần key. Bỏ qua data/, .env và file tạm trong Git.
- [ ] AC4 · `go test ./...` chạy offline, có test thứ tự, duplicate, traversal, file rỗng và lỗi input. Ghi lệnh smoke test kèm output mong đợi.

## Bàn giao

Dùng [mẫu PR](../docs/workflow/handoff.md). Gemini đối chiếu [chiến lược test](../docs/testing/test-strategy.md) và ChatGPT/Codex review cùng phiên bản.
