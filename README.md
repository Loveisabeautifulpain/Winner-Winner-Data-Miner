# Winner Winner Data Miner

**WWDM · Nền tảng phân tích PUBG**

[Hai lộ trình](docs/roadmap.md) dùng chung dữ liệu và quy tắc. Ưu tiên lịch sử và luồng mô phỏng trước hồ sơ, khám phá trận, replay 2D và nền tảng phân tán.

Ví dụ chiến thuật — khi hai đội đang đấu súng, đội thứ ba gây sát thương vào một bên sau bao lâu? Tình huống này xuất hiện ở những giai đoạn nào của trận? Dự án dùng telemetry sau trận để trả lời bằng thống kê nhiều trận và cho phép người xem lần về từng sự kiện gốc.

Repo gồm bộ đặc tả, collector viết bằng Go và controller điều phối agent. Dữ liệu thật không nằm trong Git.

## Trạng thái dự án

Đối chiếu với mã nguồn trên `main` tại baseline `e0910f2`.

| Phần | Hiện trạng |
|---|---|
| TASK-001 · CLI và snapshot | Đã merge. `discover` từ file Samples hoặc danh sách ID |
| TASK-002 · API và telemetry | Đã merge. `discover --live` và `collect` |
| TASK-003 · Phục hồi và giới hạn tải | Đã merge. Worker, quota, retry, ghi atomic, chạy lại không tải trùng, Dockerfile và replay offline |
| TASK-004 · Pilot thật | [Pilot](reports/pilot.md) ghi 100/100 cặp. Chủ dự án xác nhận đã hoàn thành |
| TASK-005 · Tournament | Phát triển và QA offline, kiểm chứng live riêng theo AC4 |
| TASK-006–015 | Xem [bảng công việc](tasks/README.md) |

Bảng này mô tả mã nguồn, không thay cho kết luận nghiệm thu. Lead cập nhật nghiệm thu tại [backlog](tasks/README.md).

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

`tools/wwdm.py` là **điểm vào tự động hóa chính thức duy nhất**. Ví dụ cho TASK-005 sau khi commit cấu hình và chuyển sang branch của task. Chạy từ root của repo. Dùng `resume` khi cần tiếp tục và chỉ `apply` khi đã APPROVE.

```sh
python3 tools/wwdm.py 005 check
python3 tools/wwdm.py 005 run
python3 tools/wwdm.py 005 status
python3 tools/wwdm.py 005 resume
python3 tools/wwdm.py 005 apply
```

Cú pháp chung là `python3 tools/wwdm.py {002,003,004,005} {check,run,status,resume,apply}`.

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

Mỗi vòng: Claude Code triển khai → Codex review và Antigravity QA chạy song song → Codex tổng hợp. Kết luận `APPROVE` tạo patch, `FIX` trả về Claude Code, `RETEST` chỉ làm lại QA, `BLOCKED` dừng để chủ dự án xử lý. Mặc định tối đa 4 vòng (`WWDM_MAX_ROUNDS`). Controller không chấp nhận `APPROVE` khi test, review hoặc QA chưa đạt.

### Điều kiện cần

- Linux hoặc WSL2 cho phép `unshare -Urn`. Test Go chạy trong network namespace chỉ có loopback.
- Python 3.9 trở lên, chỉ dùng thư viện chuẩn. Go từ 1.22 cài sẵn, vì controller đặt `GOTOOLCHAIN=local`. Race test cần trình biên dịch C, ví dụ `gcc`.
- Có trong PATH: `git`, `go`, `gofmt`, `unshare`, `claude`, `codex`, `agy`. Đăng nhập trước các CLI agent, `check` chỉ gọi `--version` nên không phát hiện thiếu đăng nhập. Riêng 004 cần thêm `docker` với daemon đang chạy. Docker có thể tải base image từ mạng ở lần build đầu.
- Working tree sạch, kể cả file chưa track. Chỉ `tools/wwdm.py` được phép có thay đổi chưa commit. Controller làm việc trên bản clone của HEAD nên commit mọi thứ cần dùng trước khi `run`.
- Giữ nguyên HEAD và branch từ `run` tới `apply`. Nếu commit giữa chừng, `resume` và `apply` sẽ từ chối.

### Cấu hình môi trường

`tools/wwdm.py` tự đọc `.env` ở root repo. Nếu chưa có file, sao chép [`.env.example`](.env.example) thành `.env` rồi điền các giá trị cần dùng. Không commit `.env`.

| Biến | Mặc định | Cách dùng |
|---|---|---|
| `PUBG_API_KEY` | Trống | Chỉ cần cho Discover live. |
| `WWDM_MAX_ROUNDS` | 4 | Tổng số vòng, bao gồm vòng đầu. |
| `WWDM_AGENT_TIMEOUT_SEC` | 2400 | Số giây tối đa mỗi lượt agent. |
| `WWDM_TEST_TIMEOUT_SEC` | 900 | Số giây tối đa mỗi lệnh kiểm thử offline. |
| `WWDM_BRONZE` | `~/wwdm-collection/data/bronze` | Thư mục Bronze cho replay. |
| `WWDM_LIMIT` | 0 | Giới hạn tổng số cặp replay, 0 dùng tất cả. |
| `WWDM_REPLAY_BATCH` | 20 | Số cặp tối đa mỗi batch replay. |
| `WWDM_PILOT_DIR` | `~/wwdm-collection/pilot-004` | Thư mục gốc ngoài repo, mỗi pilot có thư mục UTC riêng. |
| `WWDM_SHARD` | `steam` | Shard pilot, chỉ dùng chữ và số ASCII, `-`, `_`. |
| `WWDM_SEED` | 4 | Seed nguyên dùng để xáo trộn ID pilot. |
| `WWDM_WORKERS` | 2 | Số worker cho mỗi lượt collect của pilot. |
| `WWDM_DOCKER_TIMEOUT_SEC` | 3600 | Số giây tối đa mỗi lệnh Docker build, kiểm tra hoặc chạy container. |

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
5. Khi hết số vòng đã cấu hình, đọc `rN-lead.txt` với N là số vòng cuối. `resume` không mở thêm vòng và CLI không có lệnh reset. Chủ dự án quyết định có chuyển thư mục state của task sang nơi khác để chạy lại từ đầu hay không. Với 004, việc đó khiến pilot gọi API lại.

Controller ẩn output của container collector. Khi Discover hoặc collect lỗi, thông báo chỉ có exit code hoặc giai đoạn lỗi. Đối chiếu với [hướng dẫn collector](services/collector.md).

### Khác biệt theo task

| Task | Hành vi |
|---|---|
| 002 | Phát triển offline. Claude Code sửa collector, QA viết `tests/acceptance/task002_test.go` |
| 003 | Như 002 với `task003_test.go`, thêm replay offline mọi cặp trong `WWDM_BRONZE` (mặc định `~/wwdm-collection/data/bronze`). `WWDM_LIMIT` giới hạn số cặp, `0` là tất cả. Hai giá trị được lưu ở lần `run` đầu, đổi biến sau đó không có tác dụng |
| 004 | Kiểm tra Go và Docker, sau đó Discover theo `WWDM_SHARD` và collect theo batch 1, 10 rồi phần còn thiếu, tới khi đủ 100 cặp hoặc hết 150 ID. Chạy lại không mạng để kiểm tra skipped và checksum. Patch chỉ chứa `reports/pilot.md` |
| 005 | [Khám phá giải](tasks/TASK-005.md) dùng F005 offline, cần QA của 003. Antigravity trả test `TestTask005...` trong `tests/acceptance/task005_test.go`. Không cần Docker, key, Bronze thật hoặc pilot mới. Kiểm tra AC4 qua lệnh live riêng khi có quyền và hạn mức |

`check` và lần `run` đầu dừng nếu file đầu ra của task đã có trong repo. Vì vậy 002, 003 và 004 hiện không chạy lại được trên `main`, đây là hành vi có chủ đích của controller. Với 004, controller chưa đo trực tiếp số GET và RPM live, báo cáo phải ghi rõ giới hạn này.

### TASK-005 · Kiểm chứng một trận giải

Sau khi có bản collector hỗ trợ tournament trên HEAD, chỉ chạy lệnh sau khi chủ dự án cho phép gọi API thật. Cần khóa trong môi trường riêng hoặc `.env`. Dùng mã giải có trong listing.

```sh
python3 tools/wwdm.py 005 live --tournament-id cn-lrwa26
```

- Lệnh này build và chạy regression offline từ HEAD trong clone tạm rồi gọi collector Go cho một giải, trận đầu tiên. Tối đa 4 GET gồm listing, detail, match, asset. Chỉ hai bước đầu dùng khóa. Lưu bản thử riêng dưới `~/wwdm-collection/pilot-005/`, mỗi lần gọi tạo thư mục mới.
- Xem `runs/live/capability.json` trong thư mục vừa tạo để kiểm tra từng bước. Khi đối soát thành công, `audit.json` ghi SHA, số trận liên kết, byte cặp, số event và kết quả chạy lại cùng snapshot bằng collector tách mạng có bộ đếm HTTP. Chỉ tính đạt khi một cặp được bỏ qua, 0 request, checksum không đổi.
- Nếu thiếu quyền, quota, asset hoặc liên kết hợp lệ, xem bước lỗi trước khi quyết định chạy lại. Không đưa dữ liệu gốc vào Git. Với 005, `check`, `run`, `resume` và `apply` không tự gọi PUBG. Lệnh live không sửa kết luận QA hay checkpoint triển khai.

### Thêm task Go offline

Controller đọc `tools/tasks/NNN.json` theo mã ba chữ số. Xem [cấu hình 005](tools/tasks/005.json). Với task dùng cùng cách build, test và bàn giao, tạo đặc tả `tasks/TASK-NNN.md` và thêm JSON tương ứng. Dùng danh sách đường dẫn tương đối từ root, không đưa lệnh shell, khóa hoặc dữ liệu thật vào cấu hình.

| Trường | Ý nghĩa |
|---|---|
| `requires` | File đầu vào bắt buộc trước khi chạy, không suy từ số task |
| `go_dirs`, `extra_files` | Thư mục Go dưới cmd/ hoặc internal/ và file bổ sung được cho phép. Patch QA luôn giới hạn ở `tests/acceptance/taskNNN_test.go` |
| `implementation` | Các dòng hướng dẫn Claude Code, bên cạnh task và hợp đồng |
| `qa_focus` | Các ca cần kiểm tra độc lập bên cạnh toàn bộ AC |
| `scope` | Giới hạn áp dụng cho mọi vai trò, có thể để chuỗi rỗng |

Commit cấu hình trước `check` và `run`. Controller ghi cấu hình vào checkpoint khi bắt đầu, từ chối tiếp tục hoặc apply khi cấu hình khác. Checkpoint cũ của 002/003 vẫn đọc được. Các cổng Go test, race, vet, QA và review dùng chung. Replay Bronze 003 và pilot Docker 004 là luồng đặc thù. JSON không cấp quyền live. Task Python, Spark hoặc kiểu kiểm thử mới cần bổ sung hỗ trợ tương ứng vào controller chung.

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
