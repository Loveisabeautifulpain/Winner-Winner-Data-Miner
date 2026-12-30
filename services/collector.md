# Collector · Hướng dẫn chạy

CLI Go, cần Go từ 1.22. Chạy mọi lệnh từ root của repo.

| Lệnh | Mạng | API key |
|---|---|---|
| `discover --input` hoặc `--ids` | Không | Không |
| `discover --live` | 1 GET tới Samples, tối đa 3 khi phải thử lại | `PUBG_API_KEY` |
| `collect` | 2 GET PUBG mỗi trận mới, 0 GET PUBG với cặp đã tốt, chưa tính thử lại | Không |

Chỉ chạy **một tiến trình cho mỗi data root**. Lệnh không tự khóa data root. Chưa chạy live ngoài một task live được giao.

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

Tải match và telemetry của các ID trong snapshot bằng một nhóm worker. Muốn chạy lại hoặc chạy tiếp thì dùng cùng snapshot với `--run-id` mới.

| Cờ | Ý nghĩa |
|---|---|
| `--snapshot` | Bắt buộc, file `ids.jsonl` do `discover` tạo |
| `--run-id` | Bắt buộc. Có thể trùng run của `discover`, nhưng run đó chưa được có `results.jsonl` |
| `--data-dir` | Data root, mặc định `data` |
| `--workers` | Số trận xử lý cùng lúc, mặc định 2. Mỗi worker giữ trọn một match và một telemetry trong RAM |
| `--timeout` | Giới hạn mỗi lần thử của một request, mặc định `60s` |
| `--max-body-bytes` | Giới hạn một body sau giải nén, mặc định 268435456 (256 MiB) |

### Lưu trữ và phục hồi

- Trận hợp lệ gồm `bronze/matches/{shard}/{match_id}.json`, `bronze/telemetry/{shard}/{match_id}.json` (đúng byte sau giải nén) và `bronze/manifests/{shard}/{match_id}.json`. Chỉ thay file khi mọi phần cần tải đã qua kiểm tra.
- Mỗi file được ghi tạm, sync rồi rename, theo thứ tự telemetry, match, manifest.
- Có manifest hợp lệ: phần nào khớp size và SHA-256 thì giữ, phần hỏng hoặc thiếu mới tải lại. Nếu match tải lại khác checksum cũ, telemetry cũng được tải lại để không ghép hai phiên bản.
- Manifest chỉ hợp lệ khi đủ trường, gồm `fetched_at` và `telemetry_verification` bằng `asset_link`. Checksum đúng nhưng thiếu một trong hai vẫn coi như không có manifest.
- Không có manifest hợp lệ (crash trước bước cuối, manifest thiếu trường, hoặc dữ liệu từ TASK-002): match được kiểm tra nội dung như khi tải, còn tốt thì giữ. Telemetry luôn được tải lại qua asset của match, kể cả khi file có sẵn hợp lệ, vì nội dung và tên file không chứng minh nó thuộc trận nào. Dữ liệu từ TASK-002 vì vậy tốn 1 GET mỗi trận ở lần chạy đầu.
- `fetched_at` là lúc hoàn tất cặp. `telemetry_verification` là `asset_link`: telemetry gắn với trận qua tham chiếu asset trong match, chưa đối chiếu ID bên trong telemetry.
- File `bronze/*/{shard}/.tmp-*` còn sót sau khi bị kill có thể xóa khi không có collector nào chạy. Riêng **thư mục** `.tmp-*` do bản TASK-002 để lại có thể chứa file `old` là bản cũ duy nhất, cần kiểm tra trước khi xóa.

### Thử lại và quota

- Mỗi request có tối đa 3 lần thử. 5xx, lỗi mạng, timeout và body bị cắt giữa chừng chờ 1 rồi 2 giây, cộng 0–500 ms ngẫu nhiên.
- 429 chờ tới mốc muộn hơn giữa `Retry-After` và `X-RateLimit-Reset`, thiếu cả hai thì 60 giây. Nếu phải chờ hơn 1 giờ, request thất bại với `rate_limited` thay vì gửi sớm.
- Lỗi khác không thử lại.
- Samples dùng limiter 10 request trong cửa sổ trượt 60 giây, giảm theo `X-RateLimit-*` nếu server báo thấp hơn. Mỗi mức remaining có hiệu lực tới đúng mốc reset của nó, nên phản hồi đến sai thứ tự không mở quota sớm. Mức limit thấp cũng được giữ tới mốc reset trong cùng phản hồi, hoặc 60 giây nếu thiếu reset, dù phản hồi đến sau báo cao hơn. Hết hạn thì dùng mức server báo gần nhất.
- Lượt Samples đã gửi nhưng chưa có phản hồi được trừ khỏi remaining, vì server có thể chưa tính nó. Lượt kết thúc không có remaining dùng được (lỗi mạng, thiếu header) cũng bị trừ cho tới khi không còn lượt nào chờ. Cách tính này có thể chờ tới reset dù server còn quota, nhưng không vượt quota.
- 429 trên Samples chặn mọi request dùng chung `collector.Samples` tới mốc chờ nêu trên, kể cả khi request nhận 429 bị hủy, hết lượt thử hoặc bị từ chối vì phải chờ hơn 1 giờ. Request khác chờ hết thời hạn đó hoặc tới khi context bị hủy.
- Limiter nằm trong một tiến trình: gọi `discover --live` nhiều lần liên tiếp không chia sẻ quota. Match và telemetry không tính quota nên chỉ bị giới hạn bởi số worker.

### Kết quả

- `runs/{run_id}/results.jsonl` có một dòng cho mỗi khóa `(shard, match_id)` đã kết thúc, theo thứ tự hoàn thành. `attempts` bằng 1 cộng số lần thử lại của cả trận, bằng 0 nếu không cần GET. Mỗi dòng được sync trước khi tính vào summary.
- Không ghi hoặc sync được một dòng thì run ngừng nhận trận mới, cắt bỏ dòng lỗi và exit `1`. Trận chưa lưu được kết quả tính là `pending`, dù cặp file có thể đã nằm trong Bronze. Lần chạy sau sẽ skip cặp đó.
- `runs/{run_id}/summary.json` có `attempted = complete + failed` và `unique_ids = attempted + skipped + pending`. `complete` gồm cặp mới và cặp vừa sửa, `skipped` là cặp đã tốt từ trước. Kèm `retries`, `duration_ms`, `downloaded_bytes`, `failed_by_stage`.
- Lỗi tải một trận không dừng các trận khác. Lỗi ghi đĩa ngừng nhận trận mới, trận đang tải vẫn chạy xong, phần còn lại là `pending`.
- Ctrl-C hoặc SIGTERM hủy cả request lẫn thời gian chờ, trận dở dang là `pending`, summary vẫn được ghi. Nhấn lần hai để dừng ngay. Nếu bị kill hẳn thì run đó không có summary.
- Một dòng snapshot sai làm cả lệnh thất bại trước khi gọi mạng. Lỗi nêu số dòng, tên trường và nguyên nhân, không in giá trị.
- Thư mục con trong data root không được là symlink.
- File Bronze có quyền `0600`.

| Reason | Ý nghĩa |
|---|---|
| `unavailable`, `rate_limited`, `http_<mã>` | Match trả 404, bị 429, hoặc mã HTTP khác 200 |
| `network_error`, `timeout`, `canceled`, `redirect_refused` | Lỗi kết nối, quá `--timeout`, bị hủy, hoặc redirect không an toàn |
| `body_truncated`, `body_corrupt`, `body_too_large`, `unsupported_encoding` | Body cụt, gzip hỏng, vượt giới hạn, encoding lạ |
| `invalid_json`, `invalid_schema` | Không phải JSON (match và telemetry còn phải là UTF-8 hợp lệ) hoặc sai cấu trúc, gồm tham chiếu asset có ID null, rỗng hoặc toàn khoảng trắng |
| `match_id_mismatch`, `shard_mismatch` | Response không thuộc trận hoặc shard yêu cầu |
| `asset_missing`, `asset_ambiguous`, `asset_url_invalid` | Không có asset được tham chiếu, có nhiều URL, hoặc URL không phải HTTPS |
| `telemetry_empty`, `telemetry_no_known_event` | Mảng rỗng, hoặc không có event nào với `_T` khớp chính xác một loại trong [bảng event](../docs/research/telemetry.md). Event lạ được giữ nếu mảng có ít nhất một event khớp |
| `write_failed` | Không ghi được file |

Samples dùng thêm `unauthorized` cho 401 và 403.

Exit code của `collect`: `0` khi mọi trận complete hoặc skipped, `1` khi có trận failed, pending hoặc lỗi chạy, `2` sai tham số.

## Docker

Image không chứa key hay dữ liệu, `.dockerignore` chỉ cho mã nguồn vào build context. Mount data root vào `/data`. `--user` giúp file thuộc về người dùng hiện tại vì Bronze có quyền `0600`.

```sh
docker build -t wwdm-collector --build-arg VERSION="$(git rev-parse HEAD)" .
mkdir -p data
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD/data:/data" wwdm-collector \
  collect --snapshot /data/runs/demo/ids.jsonl --run-id demo-collect
```

Chỉ `discover --live` cần key. Export `PUBG_API_KEY` trong shell rồi truyền **tên biến**, không ghi giá trị vào lệnh, Dockerfile hay `--build-arg`:

```sh
docker run --rm --user "$(id -u):$(id -g)" -e PUBG_API_KEY -v "$PWD/data:/data" wwdm-collector \
  discover --live --shard steam --run-id live1
```

`docker stop` gửi SIGTERM nên summary vẫn được ghi.

## S3

Chạy từ root bằng Bash. Hai Compose riêng, một collector ghi mỗi bucket. Chỉ `collect` dùng S3. `discover` lưu danh sách trên host. Lệnh `tournaments` cần `WWDM_STORAGE_BACKEND=filesystem`.

### Chuẩn bị một lần

Thêm nhóm Standalone từ [.env.example](../.env.example) vào `.env` riêng, không ghi đè key hiện có. Đặt access key và secret riêng cho S3, có thể sinh bằng `openssl rand -hex 24` cho mỗi giá trị. Giữ `.env` ở quyền 600. Không chia sẻ kết quả `docker compose config` chứa bí mật.

```bash
umask 077
mkdir -p "$HOME/wwdm-collection"/{collector,storage/seaweedfs}
docker network inspect wwdm-raw >/dev/null 2>&1 || docker network create wwdm-raw
```

Nếu đổi đường dẫn hoặc tên mạng trong ENV, tạo đúng thư mục và mạng đó. `WWDM_STORAGE_PATH` chứa dữ liệu nội bộ SeaweedFS, chỉ storage được mount. `WWDM_COLLECTOR_PATH` được mount vào `/data` để giữ `runs/`. Khi chuyển ổ đĩa cần dừng dịch vụ và chuyển cả thư mục storage trước khi bật lại.

### Vận hành

```bash
export WWDM_UID="$(id -u)" WWDM_GID="$(id -g)"
storage=(docker compose --env-file .env -f infra/compose/seaweedfs.yaml)
crawler=(docker compose --env-file .env -f infra/compose/collector.yaml)
"${storage[@]}" up -d --wait
"${crawler[@]}" build
"${storage[@]}" ps
```

Từ đây chỉ chạy live khi chủ dự án chủ động yêu cầu. Chỉ truyền key PUBG cho discovery. Mỗi lệnh lấy một mẫu, không bảo đảm đủ 1.000 trận.

```bash
batch="steam-$(date -u +%Y%m%dT%H%M%S%NZ)"
"${crawler[@]}" run --rm -e PUBG_API_KEY collector discover \
  --live --shard steam --run-id "$batch"
snapshot="/data/runs/$batch/ids.jsonl"
"${crawler[@]}" run --rm collector collect --snapshot "$snapshot" \
  --run-id "$batch" --workers 2
```

Kiểm tra exit code và `runs/<run-id>/summary.json` trên host. Mỗi trận ghi lần lượt `bronze/telemetry`, `bronze/matches` rồi `bronze/manifests` theo cùng đuôi `<shard>/<match_id>.json`. Kiểm tra SHA-256 theo manifest trước khi dùng. Sau khi tất cả cặp hoàn thành, collector ghi danh sách ID vào `bronze/snapshots/<run-id>/ids.jsonl`. Nếu bước cuối lỗi, CLI trả 1 dù tổng cặp đã đủ. Mỗi run ID phải duy nhất trong bucket.

Khi S3 lỗi, collector ngừng nhận trận mới sau retry. Khởi động lại storage rồi dùng đúng snapshot với run ID mới. Cặp đạt được đọc lại từ S3 để xác minh, không gọi PUBG cho cặp đó. Với B2 cần tính lưu lượng đọc. Giữ timeout mặc định 60 giây khi mới bật storage.

```bash
"${crawler[@]}" run --rm collector collect --snapshot "$snapshot" \
  --run-id "retry-$(date -u +%Y%m%dT%H%M%S%NZ)"
# Khi không cần storage
"${storage[@]}" down
```

### LAN và B2

- Mặc định chỉ công bố S3 tại `127.0.0.1:8333`. Để mở LAN, cấu hình WSL mirrored, giới hạn Windows/Hyper-V firewall cho IP của PC, đổi `WWDM_S3_BIND` thành IP LAN của laptop và chạy lại `up -d --wait`. Kiểm tra bằng `Test-NetConnection <IP-laptop> -Port 8333` trên PC. Dùng mạng tin cậy hoặc tunnel. Không mở cổng quản trị. Credential khởi tạo SeaweedFS có quyền quản trị, không cấp cho máy chỉ đọc.
- Với B2, dùng ENV riêng cho collector, endpoint HTTPS không chứa tên bucket, region, bucket đã tạo và application key có quyền kiểm tra bucket, đọc và ghi. Bật mạng Docker riêng như trên, không cần chạy SeaweedFS. Client dùng SigV4 và path-style. Đổi endpoint không di chuyển dữ liệu cũ. Chưa kiểm thử trên B2 thật.

## Bảo vệ key

Key chỉ nằm trong client gọi Samples. Client này từ chối mọi redirect. Client tải match và telemetry không có key và chỉ theo redirect HTTPS, tối đa 5 lần. Thông báo lỗi không chứa URL, header hay nội dung lỗi của tầng mạng vì URL telemetry có thể mang chữ ký. Lỗi cấu trúc Samples chỉ nêu vị trí trường, không nêu giá trị. Samples trả ID có chứa key thì `discover --live` báo `invalid_schema` và không ghi snapshot.

## Kiểm tra

Test dùng `http.RoundTripper` giả qua `collector.Options.Transport` hoặc `pubg.Options.Transport`, không gọi host thật. `collector.Options` còn nhận `Clock` (interface `limiter.Clock`) và `Jitter` để test không phải chờ thật, `CreateResults` để giả lập lỗi ghi `results.jsonl`.

```sh
go test ./...
go test -race ./...
```

### Replay offline

`TestLocalReplay003` đưa body đã lưu qua lệnh `collect` với transport giả, kiểm tra byte, manifest và summary, rồi chạy lại với run ID mới và yêu cầu skipped, 0 GET. Test bị skip nếu không đặt `WWDM_REPLAY`.

```sh
WWDM_REPLAY=/path/to/bronze WWDM_LIMIT=10 go test -count=1 -v -run '^TestLocalReplay003$' ./cmd/collector
```

- `WWDM_REPLAY` chứa `matches/` và `telemetry/` với cùng đường dẫn con `[shard/]<id>.json`. Không có thư mục shard thì dùng `steam`. File chỉ được đọc.
- `WWDM_LIMIT` phải bằng đúng số cặp trong thư mục. File không có cặp được bỏ qua.
- Mỗi file bị giới hạn 256 MiB, cả trước và sau giải nén. Vượt ngưỡng trả mã `SIZE`.
- Thành công in `REPLAY_OK pairs=N`, thất bại in `REPLAY_FAIL reason=MÃ`. Output không chứa ID, đường dẫn, URL hay payload.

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
