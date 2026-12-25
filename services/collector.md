# Collector · Hướng dẫn chạy

CLI Go, cần Go từ 1.22. Chạy mọi lệnh từ root của repo.

| Lệnh | Mạng | API key |
|---|---|---|
| `discover --input` hoặc `--ids` | Không | Không |
| `discover --live` | 1 GET tới Samples | `PUBG_API_KEY` |
| `collect` | 2 GET mỗi trận | Không |

Chưa có limiter, retry, manifest, summary hay bỏ qua cặp đã có (TASK-003). Chưa chạy live ngoài một task live được giao.

## discover

Tạo snapshot ID trận tại `{data-dir}/runs/{run-id}/ids.jsonl` theo [data contract](../docs/architecture/data-model.md).

| Cờ | Ý nghĩa |
|---|---|
| `--shard` | Bắt buộc, ví dụ `steam` |
| `--input` | File JSON Samples |
| `--ids` | File text một ID mỗi dòng |
| `--live` | Gọi Samples API, key đọc từ biến môi trường `PUBG_API_KEY` |
| `--created-at-start` | Chỉ dùng với `--live`. Mốc RFC 3339, đổi sang UTC, cách hiện tại từ 24 giờ đến 14 ngày. Bỏ qua để lấy mẫu mới nhất |
| `--run-id` | Bắt buộc, phải là run chưa tồn tại |
| `--data-dir` | Data root, mặc định `data` |

- Shard, run ID và match ID chỉ gồm chữ, số ASCII, `-` và `_`.
- ID lặp giữ lần xuất hiện đầu. Một ID không hợp lệ làm cả lần chạy thất bại, không ghi snapshot.
- Phải truyền đúng một trong ba cờ `--input`, `--ids` và `--live`. Cờ có giá trị rỗng, ví dụ `--input=`, vẫn tính là đã truyền và bị từ chối.
- Tên trường trong JSON Samples phân biệt hoa thường. Trường lạ được bỏ qua.
- Danh sách rỗng hợp lệ và tạo file rỗng.
- Mọi dòng trong một snapshot có cùng `discovered_at`.
- Snapshot được ghi trong `runs/.tmp-*` rồi rename. Nếu tiến trình bị kill giữa chừng, có thể xóa thư mục `.tmp-*` còn sót khi không có collector nào đang chạy.
- `{data-dir}/runs` phải là thư mục thật. Nếu là symlink, lệnh báo lỗi và không ghi gì. Bản thân `--data-dir` được tin cậy và có thể là symlink. Việc kiểm tra dựa trên đường dẫn, không chống được tiến trình khác tráo thư mục trong lúc collector đang ghi, nên chỉ dùng data root mà người khác không có quyền ghi.

Exit code: `0` thành công, `1` lỗi đọc input, dữ liệu hoặc ghi file (gồm run ID đã tồn tại), `2` sai tham số. `go run` luôn trả `1` khi chương trình lỗi, muốn thấy mã `2` thì dùng binary từ `go build`.

## collect

Tải tuần tự match và telemetry cho từng ID trong snapshot.

| Cờ | Ý nghĩa |
|---|---|
| `--snapshot` | Bắt buộc, file `ids.jsonl` do `discover` tạo |
| `--run-id` | Bắt buộc. Có thể trùng run của `discover`, nhưng run đó chưa được có `results.jsonl` |
| `--data-dir` | Data root, mặc định `data` |
| `--max-body-bytes` | Giới hạn một body sau giải nén, mặc định 268435456 (256 MiB) |

- Trận hợp lệ được ghi tại `bronze/matches/{shard}/{match_id}.json` và `bronze/telemetry/{shard}/{match_id}.json`, đúng byte sau giải nén. Chỉ ghi khi cả hai file đã qua kiểm tra.
- Cặp cũ cùng khóa được thay cùng nhau: ghi tạm hai file mới, dời hai file cũ sang thư mục tạm, rồi đưa hai file mới vào. Bước nào lỗi thì cặp cũ được khôi phục. Nếu không xóa hay ghi đè được match mới, telemetry cũ được giữ trong thư mục tạm thay vì đưa về, và thông báo lỗi nêu vị trí bản cũ. Trong lúc thay, một hoặc cả hai file có thể vắng mặt trong chốc lát, nhưng file mới không bao giờ đi cùng file cũ.
- Thư mục tạm là `bronze/{matches,telemetry}/{shard}/.tmp-*`. Nếu tiến trình bị kill giữa chừng hoặc khôi phục thất bại, file `old` trong đó là bản cũ duy nhất. Kiểm tra và chép lại trước khi xóa.
- Mỗi khóa `(shard, match_id)` có một dòng trong `runs/{run_id}/results.jsonl` với `stage` và `reason`. Lỗi tải một trận không dừng các trận sau. Lỗi ghi đĩa dừng cả lần chạy.
- Một dòng snapshot sai làm cả lệnh thất bại trước khi gọi mạng. Lỗi nêu số dòng, tên trường và nguyên nhân, không in giá trị.
- Thư mục con trong data root không được là symlink.
- File Bronze có quyền `0600`.

| Reason | Ý nghĩa |
|---|---|
| `unavailable`, `rate_limited`, `http_<mã>` | Match trả 404, bị 429, hoặc mã HTTP khác 200 |
| `network_error`, `timeout`, `canceled`, `redirect_refused` | Lỗi kết nối, quá 60 giây, bị hủy, hoặc redirect không an toàn |
| `body_truncated`, `body_corrupt`, `body_too_large`, `unsupported_encoding` | Body cụt, gzip hỏng, vượt giới hạn, encoding lạ |
| `invalid_json`, `invalid_schema` | Không phải JSON (match và telemetry còn phải là UTF-8 hợp lệ) hoặc sai cấu trúc, gồm tham chiếu asset có ID null, rỗng hoặc toàn khoảng trắng |
| `match_id_mismatch`, `shard_mismatch` | Response không thuộc trận hoặc shard yêu cầu |
| `asset_missing`, `asset_ambiguous`, `asset_url_invalid` | Không có asset được tham chiếu, có nhiều URL, hoặc URL không phải HTTPS |
| `telemetry_empty`, `telemetry_no_known_event` | Mảng rỗng, hoặc không có event nào với `_T` khớp chính xác một loại trong [bảng event](../docs/research/telemetry.md). Event lạ được giữ nếu mảng có ít nhất một event khớp |
| `write_failed` | Không ghi được file |

Samples dùng thêm `unauthorized` cho 401 và 403.

Exit code của `collect`: `0` khi mọi trận complete, `1` khi có trận failed hoặc lỗi chạy, `2` sai tham số.

## Bảo vệ key

Key chỉ nằm trong client gọi Samples. Client này từ chối mọi redirect. Client tải match và telemetry không có key và chỉ theo redirect HTTPS, tối đa 5 lần. Thông báo lỗi không chứa URL, header hay nội dung lỗi của tầng mạng vì URL telemetry có thể mang chữ ký. Lỗi cấu trúc Samples chỉ nêu vị trí trường, không nêu giá trị. Samples trả ID có chứa key thì `discover --live` báo `invalid_schema` và không ghi snapshot.

## Kiểm tra

Test dùng `http.RoundTripper` giả qua `pubg.Options.Transport`, không gọi host thật.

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
