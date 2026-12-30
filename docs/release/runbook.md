# Runbook tái lập và phát hành · TASK-015

Chỉ dùng fixture tổng hợp F015. Tài liệu này không tạo tag, branch release hay deploy. Số đo và kết quả chạy lấy từ dòng `EVIDENCE`, không lấy từ mô tả dưới đây.

| File | Vai trò |
|---|---|
| [expected.json](expected.json) | Tổng kỳ vọng từng bước, tính tay từ oracle F014 |
| [manifest.sample.json](manifest.sample.json) | Đủ trường hồ sơ phát hành, cố ý bị chặn |
| [locks/python.lock](../../locks/python.lock), [locks/runtime.json](../../locks/runtime.json) | Phiên bản package, image, jar và ma trận Spark/Kafka |
| [demo.py](../../infra/compose/demo.py) | Chạy trọn các bước và ghi manifest thật |

## 1. Chuẩn bị image, cần mạng một lần

Chạy từ root của repo.

```bash
export WWDM_UID=$(id -u) WWDM_GID=$(id -g)
python3 -m infra.compose.runtime_lock
docker compose --env-file /dev/null build integration
```

Lệnh thứ hai so lock với Dockerfile. Exit khác 0 thì dừng. Để chuyển sang máy không mạng, dùng `docker save` và `docker load`, rồi đối chiếu image ID ở hai máy.

## 2. Chạy demo offline từ môi trường sạch

Container không có mạng, root chỉ đọc, chạy bằng user thường. Thư mục output phải rỗng và nằm ngoài Git.

```bash
export WWDM_DEMO="$HOME/wwdm-demo/$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$WWDM_DEMO"
mounts=()
for path in infra/compose services/serving apps/dashboard db go.mod cmd internal \
            benchmarks reports docs locks; do
  mounts+=(--volume "$PWD/$path:/work/$path:ro")
done
docker compose --env-file /dev/null run --rm --no-deps -T "${mounts[@]}" \
  --volume "$WWDM_DEMO:/demo:rw" integration \
  python -B /opt/offline.py -m infra.compose.demo --output /demo
```

`/opt/offline.py` dựng Kafka KRaft và PostgreSQL dùng một lần. Exit 0 là mọi bước khớp. Exit 1 là lệch phiên bản hoặc lệch tổng, xem dòng `EVIDENCE`. Lỗi khác dừng bằng traceback.

| Bước | Việc làm | Active | Tổng hợp nhất: trận, hit, kill, damage |
|---|---|---|---|
| `history` | Kiểm checksum Bronze, tạo batch S1, publish | S1 | 29, 69, 3, 735 |
| `path_a` | Thêm F010 qua Kafka | S1 | 30, 70, 3, 755 |
| `bad_checksum` | Bản Bronze sai, batch sai và hồ sơ sai riêng checksum manifest đều bị từ chối | S1 | 30, 70, 3, 755 |
| `failed_check` | File đúng nhưng tổng sau publish sai, con trỏ tự quay lại | S1 | 30, 70, 3, 755 |
| `cover` | Publish S2 phủ F010, `recent` về rỗng | S2 | 30, 70, 3, 755 |
| `path_b` | Phát lại F007, F009. Ngắt sau ledger, trước checkpoint, rồi chạy tiếp cùng generation `g1` | S2 | Không đổi |
| `steam_fallback` | Replay giải thiếu bằng chứng bị từ chối. Chỉ Steam có số, mở cả ba trang | S2 | Không đổi |
| `rebuild` | Coi như mất state: ledger dựng lại ở `g2`, batch dựng lại từ Bronze | S2 | Không đổi |
| `rollback` | Đưa con trỏ về S1 | S1 | 30, 70, 3, 755 |

Sau `rollback`, phần lịch sử về 29 trận, damage 735. F010 trở lại `recent` nên tổng hợp nhất giữ 755. Đây là kết quả đúng.

## 3. Kiểm lại hồ sơ

```bash
python3 -m infra.compose.release preflight "$WWDM_DEMO/release-manifest.json" \
  --data-root "$WWDM_DEMO/data" --batch "$WWDM_DEMO/batches/<batch_id>"
python3 -m infra.compose.release check "$WWDM_DEMO/release-manifest.json"
```

`<batch_id>` lấy từ `data.batch_id`. `preflight` exit 2 thì không chạy gì tiếp. `check` exit 1 và liệt kê từng mục chặn cho tới khi đủ bằng chứng. Người phát hành điền SHA commit, link bằng chứng AC, regression và QA. Không đổi `NOT RUN` thành `PASS` khi thiếu nguồn.

`preflight --batch` so digest cả thư mục, SHA-256 của `manifest.json`, snapshot ID, batch ID và checksum tham chiếu với mục `data` của hồ sơ. Khi publish để phát hành, truyền mục đó qua `publish_checked(..., data=hồ_sơ["data"])` để kiểm lại manifest trước khi ghi. Bỏ `data` thì batch chỉ được so với manifest của chính nó.

`runtime.versions` phải có Python, Java, Scala, Spark, Kafka broker, Kafka client, PostgreSQL, driver `psycopg` và ba jar connector. Thiếu một thành phần thì `check` exit 2. Thành phần chưa đo ghi `NOT RUN` kèm lý do, hồ sơ vẫn bị chặn với exit 1.

## 4. Dịch vụ lâu dài và dashboard

Phần này NOT RUN: runtime kiểm thử không có Docker.

```bash
read -rs WWDM_PG_PASSWORD && export WWDM_PG_PASSWORD
docker compose -f infra/compose/kafka.yaml up -d --wait kafka
docker compose -f infra/compose/kafka.yaml run --rm topics
docker compose -f infra/compose/postgres.yaml up -d --wait
```

Dữ liệu nằm ở volume `kafka-data` và `postgres-data`. Trên volume cũ, gọi `services.serving.install`. Ghim digest của `postgres:15-bookworm` sau lần pull đầu. Trong môi trường Python có đủ package của lock, đặt `WWDM_PG_DSN` trong shell với login có role `wwdm_reader`:

```bash
streamlit run apps/dashboard/app.py --server.address 127.0.0.1
python -m streamlit run apps/dashboard/match_app.py --server.address 127.0.0.1
```

## 5. Xử lý sự cố

| Tình huống | Cách làm |
|---|---|
| Ngắt giữa chừng, còn state | Chạy lại `run_stream` với đúng `generation` cũ. Không sửa hoặc xóa riêng checkpoint hay ledger |
| Mất ledger hoặc checkpoint | Dùng `generation` mới, đọc lại từ offset sớm nhất. Kafka đã hết retention thì dựng lại batch từ Bronze |
| Mất batch | `preflight` Bronze, chạy lại `normalize_snapshot` và `run_batch`, so `snapshot_id` và digest bảng |
| Checksum sai | Dừng. Khôi phục bản sao đúng, không sửa manifest cho khớp |
| Tổng sai sau publish | `publish_checked` tự quay về batch `previous` rồi báo lỗi |
| Cần quay lại chủ động | Lệnh dưới đây, rồi so `historical_totals` với bước tương ứng |

```python
from infra.compose.publishing import historical_totals, rollback
from services.serving import connect

conn = connect()
rollback(conn, "<đường dẫn batch trước>")
print(historical_totals(conn))
```

Giữ batch trước cho tới khi bản mới được nghiệm thu. Rollback chỉ đổi con trỏ serving, không lùi mã nguồn, schema PostgreSQL hay ledger.

## 6. Giới hạn

- Lần publish đầu tiên không có snapshot để quay về. Tổng sau publish sai thì vẫn báo lỗi, nhưng con trỏ ở lại bản mới.
- Giữa lúc đổi con trỏ và lúc quay lại, người đọc có thể thấy bản mới trong thời gian ngắn.
- Serving từ chối rollback nếu bản trước có trận lỗi mà bản hiện tại đã phủ. Khi đó sửa Bronze và publish snapshot mới.
- `db/serving.sql` chỉ có một layout, chưa có migration lùi.
- Một máy, một broker, không HA. Demo dùng `local[2]`.
- Trận shard `kakao` có nguồn `unknown`, nên 30 trận chỉ có 28 trận Steam.

## 7. NOT RUN

| Mục | Lý do |
|---|---|
| Snapshot thật | Không có snapshot được phép trong runtime offline |
| Liên kết giải thật | Chưa có bằng chứng giải đã xác minh |
| SHA commit trong container | Không có metadata Git, người phát hành điền |
| Lock package bắc cầu và gói apt | Chỉ ghim package trực tiếp. Dòng `AC1 smoke` liệt kê package Python đã cài để ghim ở bước sau |
| Kafka và PostgreSQL qua Compose, digest PostgreSQL | Cần Docker ngoài runtime kiểm thử |
| Kết quả benchmark | [Báo cáo](../../reports/benchmark.md) chưa có số đo được nghiệm thu |
