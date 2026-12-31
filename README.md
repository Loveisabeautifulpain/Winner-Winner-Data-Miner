# Winner Winner Data Miner

**WWDM · Nền tảng phân tích PUBG**

[Hai lộ trình](docs/roadmap.md) dùng chung dữ liệu và quy tắc. Ưu tiên lịch sử và luồng mô phỏng trước hồ sơ, khám phá trận, replay 2D và nền tảng phân tán.

Ví dụ chiến thuật — khi hai đội đang đấu súng, đội thứ ba gây sát thương vào một bên sau bao lâu? Tình huống này xuất hiện ở những giai đoạn nào của trận? Dự án dùng telemetry sau trận để trả lời bằng thống kê nhiều trận và cho phép người xem lần về từng sự kiện gốc.

Repo gồm bộ đặc tả, collector viết bằng Go và controller điều phối agent. Dữ liệu thật không nằm trong Git.

## Trạng thái dự án

Đã đối chiếu đến `da31332` trên `main`. Xem trạng thái và phụ thuộc từng task trên [board](tasks/README.md).

| Phần | Hiện trạng |
|---|---|
| TASK-001 · CLI và snapshot | Đã merge. `discover` từ file Samples hoặc danh sách ID |
| TASK-002 · API và telemetry | Đã merge. `discover --live` và `collect` |
| TASK-003 · Phục hồi và giới hạn tải | Đã merge. Worker, quota, retry, ghi atomic, chạy lại không tải trùng, Dockerfile và replay offline |
| TASK-004 · Pilot thật | [Pilot](reports/pilot.md) ghi 100/100 cặp. Chủ dự án xác nhận đã hoàn thành |
| TASK-005 · Tournament | Đã merge qua PR #7. QA offline đạt, kiểm chứng live riêng theo AC4 |
| TASK-006 · Silver | Đã merge qua PR #8. Chuẩn hóa bằng Python, xuất JSONL và báo cáo chất lượng |
| TASK-007 · Spark | `d04e352` · Bronze → Silver và Gold Parquet, kiểm thử offline đạt |
| TASK-008 · Simulator | `da31332` · Phát lại telemetry qua JSONL, báo cáo phiên |
| TASK-009–016 | Xem [bảng công việc](tasks/README.md) |

Bảng này mô tả mã nguồn, không thay cho kết luận nghiệm thu. Lead cập nhật nghiệm thu tại [backlog](tasks/README.md).

## Collector và SeaweedFS

Chuẩn bị `.env`, thư mục và mạng theo [hướng dẫn S3](services/collector.md#s3). Chạy từ root:

```bash
docker compose --env-file .env -f infra/compose/seaweedfs.yaml up -d --wait
docker compose --env-file .env -f infra/compose/collector.yaml build
```

## Từ S3 đến dashboard

Đặt `WWDM_PG_PASSWORD` trong `.env`. Cần image `wwdm-integration` từ [Docker Compose](#docker-compose-cho-python-và-spark). Chạy từ root sau khi collector đã ghi Bronze:

```bash
export WWDM_UID="$(id -u)" WWDM_GID="$(id -g)"
mkdir -p "$HOME/wwdm-collection/work"
pipeline=(docker compose --env-file .env -f infra/compose/pipeline.yaml run --rm)
docker compose --env-file .env -f infra/compose/postgres.yaml up -d --wait

"${pipeline[@]}" pipeline build --limit 20      # bỏ --limit để chạy toàn bộ
"${pipeline[@]}" pipeline publish --batch b1-... # ID do build in ra, dùng ID cũ để rollback
"${pipeline[@]}" --service-ports pipeline dashboard # http://127.0.0.1:8501
```

`build` ghi Silver và Gold vào `lake/{batch_id}/` của bucket. `publish` kiểm SHA-256 rồi nạp PostgreSQL.

## Khởi động

1. Đọc [quyết định kiến trúc](docs/architecture/decisions.md) và [hướng dẫn collector](services/collector.md).
2. Xác nhận task được giao trước khi tạo branch. Kiểm tra danh sách task đã cấu hình bằng `python3 tools/wwdm.py --help`.
3. Dùng controller theo mục [Tự động hóa](#tự-động-hóa). Các prompt bên dưới chỉ dùng khi cần giao việc thủ công, thay `TASK-NNN` bằng task được giao. Đưa cùng một commit cho Antigravity chạy test và Codex review.
4. Theo dõi [backlog](tasks/README.md). Dùng [mẫu bàn giao](docs/workflow/handoff.md) trong PR. Chỉ chạy live khi có key trong môi trường riêng và người phụ trách yêu cầu chạy.

### Claude Code

> Đọc AGENTS.md, CLAUDE.md và tasks/TASK-NNN.md cùng các tài liệu task dẫn chiếu. Triển khai TASK-NNN bằng fixture offline. Không research lại, không gọi API thật, không làm task tiếp theo. Trả diff, lệnh kiểm tra, kết quả và phần chưa xác minh.

### Antigravity

> Đọc AGENTS.md, GEMINI.md, tasks/TASK-NNN.md và chiến lược test. Soạn fixture đối chứng từ đặc tả trước khi xem implementation. Khi có commit, chạy test trên đúng SHA đó. Ghi rõ PASS, FAIL hoặc NOT RUN cho mỗi tiêu chí và cách tái hiện. Không sửa production code.

### Codex

> Đọc AGENTS.md và docs/workflow/review.md. Review TASK-NNN theo diff từ base đến head SHA và báo cáo QA cùng SHA. Đối chiếu từng AC, chỉ ra lỗi kèm vị trí, tác động và test tái hiện. Tổng hợp một danh sách sửa cho Claude. Tách phần chưa có bằng chứng.

## Tự động hóa

`tools/wwdm.py` là **điểm vào tự động hóa chính thức duy nhất**. Ví dụ cho TASK-009 với Docker Compose sau khi commit đặc tả và chuyển sang branch của task. Chạy từ root của repo. Dùng `resume` khi cần tiếp tục và chỉ `apply` khi đã APPROVE.

```sh
python3 tools/wwdm.py 009 check
python3 tools/wwdm.py 009 run
python3 tools/wwdm.py 009 status
python3 tools/wwdm.py 009 resume
python3 tools/wwdm.py 009 apply
```

Cú pháp chung là `python3 tools/wwdm.py {002,003,004,005,006,007,008,009,010,011,012,013,014,015,016} {check,run,status,resume,apply}`.

| Lệnh | Tác dụng |
|---|---|
| `check` | Kiểm tra công cụ, repo và baseline trên bản clone tạm. Không gọi PUBG, không gọi agent làm việc |
| `run` | Ghi lại HEAD và branch ban đầu, chạy baseline rồi vòng agent. Với 004, bước pilot **gọi PUBG API thật**. Nếu đã có checkpoint thì chạy tiếp |
| `status` | In tiến độ, lỗi gần nhất, kết luận của lead và thống kê patch. Dùng được khi controller đang chạy |
| `resume` | Chạy tiếp từ checkpoint, cần đã có `run`. Với 004, vẫn gọi PUBG nếu pilot chưa xong |
| `apply` | Áp patch đã APPROVE vào working tree. Không stage, commit, đổi branch, push hay merge |

### Quy trình nhiều agent

| Vai trò | Phụ trách |
|---|---|
| Claude Code | Triển khai. Với 004 chỉ viết `reports/pilot.md` từ số liệu của controller |
| Codex | Review kỹ thuật và tổng hợp kết luận cuối, chỉ đọc |
| Antigravity (`agy`) | QA độc lập |
| Python controller | Điều phối, chạy test, pilot, commit tạm trong bản clone và lưu checkpoint |
| Product Owner | Tạo branch, commit, push, PR và merge |

Mỗi vòng gồm triển khai, review, QA và tổng hợp. Với Spark, controller chờ review trước khi chạy QA và chuyển ngay sang vòng sửa nếu nhận CODE_FIX. Các runtime khác chạy review và QA song song. Kết luận `APPROVE` tạo patch, `FIX` trả về Claude Code, `RETEST` chỉ làm lại QA, `BLOCKED` dừng để chủ dự án xử lý. Mặc định tối đa 4 vòng (`WWDM_MAX_ROUNDS`). Controller không chấp nhận `APPROVE` khi test, review hoặc QA chưa đạt.

### Điều kiện cần

- Linux hoặc WSL2 cho phép `unshare -Urn`. Test Go chạy trong network namespace chỉ có loopback.
- Python 3.9 trở lên, chỉ dùng thư viện chuẩn. Go từ 1.22 cài sẵn, vì controller đặt `GOTOOLCHAIN=local`. Race test cần trình biên dịch C, ví dụ `gcc`.
- Có trong PATH: `git`, `go`, `gofmt`, `unshare`, `claude`, `codex`, `agy`. Đăng nhập trước các CLI agent, `check` chỉ gọi `--version` nên không phát hiện thiếu đăng nhập. TASK-004 cần Docker Engine. Python, PySpark và Workflow cần Docker Engine và Compose v2.
- Working tree sạch, kể cả file chưa track. Chỉ `tools/wwdm.py` được phép có thay đổi chưa commit. Controller làm việc trên bản clone của HEAD nên commit mọi thứ cần dùng trước khi `run`.
- Giữ nguyên HEAD và branch từ `run` tới `apply`. Nếu commit giữa chừng, `resume` và `apply` sẽ từ chối.

### Docker Compose cho Python và Spark

Python trên WSL điều phối Git, agent và Docker. Không cần cài PySpark, Java hoặc tạo virtualenv trên WSL. Giữ repo trên filesystem Linux, cấp quyền Docker cho người dùng WSL và chạy từ root dự án. Không cần đặt JAVA_HOME hay sửa .env.

```sh
python3 tools/wwdm.py doctor 006
python3 tools/wwdm.py doctor 007
```

`doctor` và preflight build service tương ứng bằng cache Docker. Build lần đầu cần mạng cho base image, apt và pip. Giai đoạn chạy test chỉ có loopback. Compose nhận mã từ clone của vòng kiểm thử qua hai mount mặc định chỉ đọc là `pipelines/` và `tests/acceptance/`. Không mount root repo, dữ liệu thật, khóa hay Docker socket. Container chạy dưới UID/GID của người dùng WSL và dùng /tmp tạm thời. Giới hạn Spark mặc định là 2 CPU, 4 GiB RAM, tmpfs 1.5 GiB. Dùng fixture nhỏ khi kiểm thử.

| Service | Phiên bản đã kiểm tra | Mục đích |
|---|---|---|
| normalize | Python 3.10.19 | Unit và acceptance Silver |
| spark | Python 3.10.19, PySpark 3.5.8, Java 17.0.9, Scala 2.12.18 | Spark local[2], Spark SQL và Parquet |

Để chạy regression Silver sau khi task đã merge, dùng các lệnh sau. Không cần `compose up`.

```sh
export WWDM_UID="$(id -u)" WWDM_GID="$(id -g)"
docker compose --env-file /dev/null build normalize
docker compose --env-file /dev/null run --rm --no-deps -T normalize
docker compose --env-file /dev/null run --rm --no-deps -T normalize python -B -m unittest discover -s tests/acceptance -p test_task006.py
```

Trước khi chạy Go offline trên máy mới, chạy `go mod download` một lần để lưu các module AWS SDK vào cache. Profile Compose `collector` dùng Dockerfile Go có sẵn để build và kiểm tra CLI offline. Quy trình pilot 004 và lệnh live 005 giữ nguyên cổng cấp quyền. Spark dùng container tạm cho kiểm thử.

### Cấu hình môi trường

`tools/wwdm.py` tự đọc `.env` ở root repo. Nếu chưa có file, sao chép [`.env.example`](.env.example) thành `.env` rồi điền các giá trị cần dùng. Không commit `.env`.

| Biến | Mặc định | Cách dùng |
|---|---|---|
| `PUBG_API_KEY` | Trống | Chỉ cần cho Discover live. |
| `WWDM_MAX_ROUNDS` | 4 | Tổng số vòng, bao gồm vòng đầu. |
| `WWDM_AGENT_TIMEOUT_SEC` | 2400 | Số giây tối đa mỗi lượt agent. |
| `WWDM_TEST_TIMEOUT_SEC` | 900 | Thời hạn mỗi lệnh kiểm thử offline, trừ unittest trong runtime Spark. |
| `WWDM_BRONZE` | `~/wwdm-collection/data/bronze` | Thư mục Bronze cho replay. |
| `WWDM_LIMIT` | 0 | Giới hạn tổng số cặp replay, 0 dùng tất cả. |
| `WWDM_REPLAY_BATCH` | 20 | Số cặp tối đa mỗi batch replay. |
| `WWDM_PILOT_DIR` | `~/wwdm-collection/pilot-004` | Thư mục gốc ngoài repo, mỗi pilot có thư mục UTC riêng. |
| `WWDM_SHARD` | `steam` | Shard pilot, chỉ dùng chữ và số ASCII, `-`, `_`. |
| `WWDM_SEED` | 4 | Seed nguyên dùng để xáo trộn ID pilot. |
| `WWDM_WORKERS` | 2 | Số worker cho mỗi lượt collect của pilot. |
| `WWDM_DOCKER_TIMEOUT_SEC` | 3600 | Thời hạn build, kiểm tra Docker và unittest trong runtime Spark. |

Ưu tiên biến đã export trong shell, sau đó đến `.env`, cuối cùng là mặc định. Mỗi dòng có dạng `TÊN=giá trị`, có thể dùng nháy đơn hoặc kép. Controller bỏ qua giá trị rỗng trong file, không thực thi lệnh hay nội suy biến. Đường dẫn hỗ trợ `~`. Số vòng, timeout, kích thước batch và số worker phải là số nguyên dương. Khi chạy trực tiếp Go collector, bạn vẫn cần export biến cần dùng trong shell.

`check` dùng cấu hình hiện tại. Lần `run` đầu lưu các tham số vận hành vào checkpoint, ngoại trừ API key. Khi tiếp tục cùng lượt chạy, controller dùng lại các tham số đã lưu và đọc lại key nếu cần. Checkpoint cũ chưa lưu cấu hình dùng mặc định cùng đầu vào replay đã lưu.

`check` chạy được khi chưa có key. Discover xong thì `resume` không cần key nữa, dù bước collect vẫn gọi mạng. Controller loại các biến `PUBG*` khỏi môi trường của agent và chỉ truyền key cho container Discover.

### Checkpoint và log

State nằm ngoài repo, tại `~/.local/state/wwdm/<repo-id>/<task>/`. `<repo-id>` là 12 ký tự đầu SHA-256 của đường dẫn root, nên chuyển thư mục repo sẽ tạo state mới. Mỗi lệnh in đường dẫn này ở dòng `State`.

| Vị trí | Nội dung |
|---|---|
| `state.db` | Checkpoint SQLite, gồm số liệu pilot ở khóa `evidence` |
| `baseline.txt` | Kết quả kiểm tra baseline |
| `rN-dev.txt`, `rN-review.txt`, `rN-design.txt`, `rN-qa.txt`, `rN-lead.txt` | Output của agent ở vòng N, kèm file `.stderr` cùng tên |
| `rN-tests.txt`, `rN-previous.txt` | Test của vòng N và test QA vòng trước, với các task Go offline |
| `rN-*-<số>/` | Bản clone làm việc |
| `TASK-NNN.patch` | Patch đã duyệt, được kiểm tra SHA-256 khi `apply` |
| `../lock` | Khóa chung các task, mỗi repo chỉ chạy một controller |

Dữ liệu pilot thật nằm tại `<WWDM_PILOT_DIR>/<UTC>/`. Không đưa thư mục này vào Git.

### Phục hồi

1. Chạy `status`, đọc `error` và file log tương ứng.
2. Xử lý nguyên nhân rồi chạy `resume`. Bước đã lưu được dùng lại, bước dở dang chạy lại từ đầu. Pilot dùng lại data root và snapshot nên không tải lại cặp đã tốt.
3. Báo lỗi HEAD hoặc branch thay đổi: quay về đúng commit và branch in trong `status`.
4. Báo lỗi checkpoint, snapshot hoặc patch thay đổi: không sửa tay file trong state hoặc data root. Giữ nguyên hiện trường để kiểm tra.
5. Khi hết số vòng đã cấu hình, đọc `rN-lead.txt` với N là số vòng cuối. Với Spark, đọc cả `rN-review.txt` khi dừng sớm. Sau FIX, CODE_FIX hoặc RETEST ở vòng cuối, `resume --extend-one` cho phép thêm đúng một vòng Spark. CLI không có lệnh reset. Chủ dự án quyết định có chuyển thư mục state của task sang nơi khác để chạy lại từ đầu hay không. Với 004, việc đó khiến pilot gọi API lại.

Controller ẩn output của container collector. Khi Discover hoặc collect lỗi, thông báo chỉ có exit code hoặc giai đoạn lỗi. Đối chiếu với [hướng dẫn collector](services/collector.md).

### Khác biệt theo task

| Task | Hành vi |
|---|---|
| 002 | Phát triển offline. Claude Code sửa collector, QA viết `tests/acceptance/task002_test.go` |
| 003 | Như 002 với `task003_test.go`, thêm replay offline mọi cặp trong `WWDM_BRONZE` (mặc định `~/wwdm-collection/data/bronze`). `WWDM_LIMIT` giới hạn số cặp, `0` là tất cả. Hai giá trị được lưu ở lần `run` đầu, đổi biến sau đó không có tác dụng |
| 004 | Kiểm tra Go và Docker, sau đó Discover theo `WWDM_SHARD` và collect theo batch 1, 10 rồi phần còn thiếu, tới khi đủ 100 cặp hoặc hết 150 ID. Chạy lại không mạng để kiểm tra skipped và checksum. Patch chỉ chứa `reports/pilot.md` |
| 005 | [Khám phá giải](tasks/TASK-005.md) dùng F005 offline, cần QA của 003. Antigravity trả test `TestTask005...` trong `tests/acceptance/task005_test.go`. Không cần Docker, key, Bronze thật hoặc pilot mới. Kiểm tra AC4 qua lệnh live riêng khi có quyền và hạn mức |
| 006 | [Silver và hồ sơ chất lượng](tasks/TASK-006.md) dùng Python, unit test trong `pipelines/normalize` và QA tại `tests/acceptance/test_task006.py` |

`check` và lần `run` đầu dừng nếu file đầu ra của task đã có trong repo. Vì vậy 002–008 hiện không chạy lại được trên `main`, đây là hành vi có chủ đích của controller. Với 004, controller chưa đo trực tiếp số GET và RPM live, báo cáo phải ghi rõ giới hạn này.

### TASK-005 · Kiểm chứng một trận giải

Sau khi có bản collector hỗ trợ tournament trên HEAD, chỉ chạy lệnh sau khi chủ dự án cho phép gọi API thật. Cần khóa trong môi trường riêng hoặc `.env`. Dùng mã giải có trong listing.

```sh
python3 tools/wwdm.py 005 live --tournament-id cn-lrwa26
```

- Lệnh này build và chạy regression offline từ HEAD trong clone tạm rồi gọi collector Go cho một giải, trận đầu tiên. Tối đa 4 GET gồm listing, detail, match, asset. Chỉ hai bước đầu dùng khóa. Lưu bản thử riêng dưới `~/wwdm-collection/pilot-005/`, mỗi lần gọi tạo thư mục mới.
- Xem `runs/live/capability.json` trong thư mục vừa tạo để kiểm tra từng bước. Khi đối soát thành công, `audit.json` ghi SHA, số trận liên kết, byte cặp, số event và kết quả chạy lại cùng snapshot bằng collector tách mạng có bộ đếm HTTP. Chỉ tính đạt khi một cặp được bỏ qua, 0 request, checksum không đổi.
- Nếu thiếu quyền, quota, asset hoặc liên kết hợp lệ, xem bước lỗi trước khi quyết định chạy lại. Không đưa dữ liệu gốc vào Git. Với 005, `check`, `run`, `resume` và `apply` không tự gọi PUBG. Lệnh live không sửa kết luận QA hay checkpoint triển khai.

### Theo dõi dự án

- `python3 tools/wwdm.py board` hiển thị board, checkpoint tại repo này và commit trên `main` cục bộ. Nhận diện merge có tên branch `feat/TASK-NNN-...` hoặc tiêu đề `feat(TASK-NNN): ...`, kể cả fast-forward và squash. Dấu `-` nghĩa là chưa tìm thấy bằng chứng tương ứng.
- `python3 tools/wwdm.py sync` xem trước. Thêm `--write` để đồng bộ trạng thái từ board sang task và tính READY/PLANNED theo phụ thuộc. Không chạy khi task đang thực thi.
- Từ TASK-005, chủ dự án dùng `sync --accept NNN --write` để nghiệm thu trực tiếp. Lệnh không yêu cầu bằng chứng merge, checkpoint hay trạng thái nghiệm thu của các task phụ thuộc. Controller vẫn dùng phụ thuộc để tính READY/PLANNED cho các task còn lại. Giữ nguyên bốn dòng lịch sử 001–004.
- `python3 tools/wwdm.py doctor 007` kiểm tra CLI, Go loopback và Spark SQL đọc ghi Parquet trong thư mục tạm. Controller tự build image Compose và kiểm tra bằng Python trong container. Kiểm tra phiên bản CLI không xác minh đăng nhập. Dùng `check` trên branch sạch để kiểm tra cả đầu vào và baseline.

### Workflow 009–016

Mỗi task khai báo phạm vi trong bảng thực thi. Controller đối chiếu với danh sách cho phép, kiểm tra phụ thuộc và chạy unittest từ thư mục triển khai rồi đến `tests/acceptance/test_taskNNN.py`. Bằng chứng chỉ số dùng dòng `EVIDENCE ` kèm số đo tổng hợp đã lọc. Không bỏ qua test thiếu hoặc bị skip.

| Task | Service | Unit và tích hợp |
|---|---|---|
| 009 | streaming | Go race, vet, Normalize, `pipelines/stream`, Kafka KRaft và Spark |
| 010 | serving | `services/serving` và PostgreSQL |
| 011 | serving | `apps/dashboard` và `services/serving`, chỉ mở thêm `db/serving.sql` cho thống kê theo run. QA lưu ảnh và manifest trong thư mục `qa-figures-*` riêng ở state mỗi lần chạy acceptance |
| 012 | serving | `apps/dashboard`, PostgreSQL, Streamlit và Plotly |
| 013 | spark | Normalize, `pipelines/episodes`, `pipelines/spark`. Chỉ mở phạm vi serving hoặc dashboard đã tồn tại, khi đó dùng integration |
| 014 | integration | `benchmarks`, hồi quy và đối soát end-to-end |
| 015 | integration | Smoke test trong `infra/compose`, runbook trong `docs`, dependency locks trong `locks` |
| 016 | integration | `benchmarks`, đối soát snapshot Steam thật qua Silver, Gold, PostgreSQL và Dashboard |

Build lần đầu cần Docker Hub, Maven Central, apt và pip. Controller chỉ dùng Compose từ repo gốc. Các mount bổ sung chỉ đọc theo runtime. Mỗi lệnh test tạo container riêng với tmpfs và loopback. Không dùng broker hay database trên máy chủ. Dữ liệu dịch vụ mất khi container thoát, nên kiểm tra restart và recovery trong cùng một ca. Dùng `WWDM_KAFKA`, `WWDM_KAFKA_PID`, `WWDM_KAFKA_CONFIG`, `KAFKA_HOME` và `WWDM_PG_DSN` trong container tương ứng. Go unit chạy trên host trong namespace riêng. Để kiểm tra Go với Kafka, QA Python gọi Go trong container streaming.

Chạy `python3 tools/wwdm.py doctor 009` để thử gửi một bản ghi Kafka và đọc lại bằng Spark. Dùng `doctor 013` để kiểm Spark và Parquet. Sau khi commit cấu hình, chạy `check` trên branch sạch của từng task trước `run`. Không chạy đồng thời hai controller trong cùng thư mục.

Chạy `python3 tools/wwdm.py sync --accept 010` để xem trước. Thêm `--write` để ghi trạng thái ACCEPTED lên board và cập nhật các file task. Board không tự ghi khi push.

### TASK-016

Chạy trên branch sạch sau khi commit đặc tả, board và controller. Chọn thư mục Bronze thật ngoài Git có manifests, matches và telemetry cho Steam. Ví dụ với pilot 004 có một lần thu thập, thử trước một trận. Đặt WWDM_LIMIT=0 trước check và run nếu muốn dùng toàn bộ. Chọn theo tên manifest tăng dần.

```bash
snapshots=("$HOME"/wwdm-collection/pilot-004/*/bronze)
export WWDM_BRONZE="${snapshots[0]}"
export WWDM_LIMIT=1
python3 tools/wwdm.py 016 check && python3 tools/wwdm.py 016 run
```

Controller kiểm tra checksum, lưu dấu vân tay tập đã chọn khi run và đối chiếu khi resume. Chỉ QA 016 nhận bản sao tạm chỉ đọc của các bộ đã chọn trong container không có mạng ngoài. Không cần key. Không có bằng chứng REAL016 hợp lệ thì không duyệt. Xem tiến độ bằng `python3 tools/wwdm.py 016 status`.

### Thêm task offline

Tạo `tasks/TASK-NNN.md` và dòng tương ứng trong [board](tasks/README.md). Ghi phụ thuộc bằng các mã ba chữ số cách nhau bởi dấu phẩy. Dùng cùng định dạng dòng trạng thái như [TASK-007](tasks/TASK-007.md). Viết yêu cầu triển khai, ca QA, AC và liên kết hợp đồng trong thân bài. Controller dùng đúng một bảng sau tiêu đề dưới đây.

```md
## Điều kiện thực thi

| Thuộc tính | Giá trị |
|---|---|
| Runtime | PySpark |
| Phạm vi | pipelines/spark |
| Đầu vào | pipelines/normalize/__init__.py |
| Chế độ | offline |
```

Go nhận danh sách thư mục dưới `cmd/` hoặc `internal/` và dòng tùy chọn `File bổ sung` theo danh sách cho phép trong controller. Python và PySpark nhận một package dưới `pipelines/`. Dòng `Đầu vào` tùy chọn chứa đường dẫn file từ root, phân cách bằng dấu phẩy. Workflow dùng danh sách thư mục và file cố định trong `BACKLOG` của controller. Bảng chỉ nhận offline. Replay 003, pilot 004 và lệnh live 005 vẫn có cổng riêng trong controller.

Commit đặc tả trước khi chạy. Checkpoint mới lưu nội dung Markdown chuẩn hóa xuống dòng và SHA-256. Nếu đặc tả thay đổi, controller dừng trước khi tiếp tục hoặc apply. Có thể đọc lịch sử cũ qua `status`. Không tự động ghi Git vào repo chính.

Kiểm thử controller bằng `python3 -m unittest discover -s tools -p test_wwdm.py -v`. Kiểm tra này dùng mock, không gọi agent hoặc API.

### Script cũ

`tools/wwdm002.py`, `tools/wwdm003.py` và `tools/wwdm004.py` là **legacy**, giữ lại để tra cứu. Không dùng cho công việc mới. Lưu ý `wwdm002.py run` tự push và tạo PR sau khi duyệt, còn `wwdm004.py run --live` gọi API thật. State cũ ở `~/.local/state/wwdm002/` và `~/.local/state/wwdm003_local/` không được chuyển sang controller mới.

Task sau này phải mở rộng `tools/wwdm.py`, không tạo controller riêng cho từng task.

## Bản đồ tài liệu

| Cần biết | Mở |
|---|---|
| Mục tiêu, phạm vi, tiêu chí sản phẩm | [Vision](docs/product/vision.md) · [PRD](docs/product/requirements.md) |
| Nghiên cứu và thị trường | [Kết luận khả thi](docs/research/feasibility.md) · [Đối thủ](docs/product/competitors.md) |
| Nguồn dữ liệu | [API và hạn mức](docs/research/pubg-api.md) · [Telemetry](docs/research/telemetry.md) |
| Thiết kế hệ thống | [HLD](docs/architecture/high-level-design.md) · [Stack và ADR](docs/architecture/decisions.md) · [Data contract](docs/architecture/data-model.md) |
| Cách hiểu tình huống | [Từ điển](docs/domain/glossary.md) · [Quy tắc](docs/domain/semantic-events.md) |
| Kế hoạch và chất lượng | [Roadmap](docs/roadmap.md) · [Test](docs/testing/test-strategy.md) · [Ca mẫu](docs/testing/fixtures.md) |
| Vận hành | [Tự động hóa](#tự-động-hóa) · [Collector](services/collector.md) |
| Điều phối | [Quy ước chung](AGENTS.md) · [Claude Code](CLAUDE.md) · [Antigravity](GEMINI.md) · [Review](docs/workflow/review.md) |

## Trạng thái thông tin

**Đã chốt** là định hướng của chủ dự án. **Đối chiếu** có nguồn công khai. **Đề xuất** là mặc định thiết kế có thể thay đổi. **Cần đo** là câu hỏi thực nghiệm. Tất cả ngưỡng, stack và mốc nghiệm thu định lượng trong bản này là đề xuất trừ khi có ghi khác. Ghi thay đổi và bằng chứng vào repo để phiên agent mới không phụ thuộc lịch sử chat.

### Tiếp tục TASK-005 sau khi chuyển checkpoint

Từ root repo chính, dùng `python3 tools/wwdm.py 005 status` để xem cả SHA nguồn và HEAD đích.
Với checkpoint vòng 4 đã chuyển, `python3 tools/wwdm.py 005 resume` dùng lại clone và cấu hình nguồn đã lưu trong state của repo chính.
Giữ nguyên branch, HEAD, nội dung và trạng thái chưa stage của các file nền đến khi hoàn tất.
Controller kiểm tra cả file mới, chạy lại test còn thiếu và tách QA bổ sung vào `tests/acceptance/task005_live_test.go`.
Chỉ dùng `apply` sau APPROVE. Patch là phần thay đổi so với nền nguồn đã có trong working tree.
Lệnh `resume` không gọi PUBG. Kiểm chứng live vẫn cần giao việc riêng.
