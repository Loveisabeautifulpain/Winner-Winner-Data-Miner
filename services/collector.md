# Collector · Hướng dẫn chạy

CLI Go chạy offline, không cần API key. Cần Go từ 1.22. Chạy mọi lệnh từ root của repo.

## discover

Tạo snapshot ID trận tại `{data-dir}/runs/{run-id}/ids.jsonl` theo [data contract](../docs/architecture/data-model.md).

| Cờ | Ý nghĩa |
|---|---|
| `--shard` | Bắt buộc, ví dụ `steam` |
| `--input` | File JSON Samples. Loại trừ với `--ids` |
| `--ids` | File text một ID mỗi dòng. Loại trừ với `--input` |
| `--run-id` | Bắt buộc, phải là run chưa tồn tại |
| `--data-dir` | Data root, mặc định `data` |

- Shard, run ID và match ID chỉ gồm chữ, số ASCII, `-` và `_`.
- ID lặp giữ lần xuất hiện đầu. Một ID không hợp lệ làm cả lần chạy thất bại, không ghi snapshot.
- Danh sách rỗng hợp lệ và tạo file rỗng.
- Mọi dòng trong một snapshot có cùng `discovered_at`.
- Snapshot được ghi trong `runs/.tmp-*` rồi rename. Nếu tiến trình bị kill giữa chừng, có thể xóa thư mục `.tmp-*` còn sót khi không có collector nào đang chạy.

Exit code: `0` thành công, `1` lỗi đọc input, dữ liệu hoặc ghi file (gồm run ID đã tồn tại), `2` sai tham số. `go run` luôn trả `1` khi chương trình lỗi, muốn thấy mã `2` thì dùng binary từ `go build`.

## Kiểm tra

```sh
go test ./...
go test -race ./...
```

## Smoke test

```sh
tmp=$(mktemp -d)
echo '{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"},{"type":"match","id":"m1"},{"type":"match","id":"m2"}]}}}}' > "$tmp/samples.json"
go run ./cmd/collector discover --shard steam --input "$tmp/samples.json" --data-dir "$tmp/data" --run-id demo
cat "$tmp/data/runs/demo/ids.jsonl"
```

Output mong đợi, trong đó `$tmp` và `discovered_at` thay đổi theo lần chạy:

```text
wrote 2 unique match IDs to $tmp/data/runs/demo/ids.jsonl
{"shard":"steam","match_id":"m1","source":"samples_file","discovered_at":"2026-12-24T00:00:00Z"}
{"shard":"steam","match_id":"m2","source":"samples_file","discovered_at":"2026-12-24T00:00:00Z"}
```

Chạy lại cùng lệnh phải trả exit code khác 0 với `run ID already exists` và giữ nguyên file cũ.
