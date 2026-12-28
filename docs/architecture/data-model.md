# Hợp đồng dữ liệu · nền v0.1 và mở rộng v1

Mọi đường dẫn tương đối với data root ngoài Git, mặc định `data/`. Kiểm tra shard và ID là thành phần đường dẫn an toàn. Chỉ chấp nhận chữ, số ASCII, gạch ngang và gạch dưới. Khóa trận là `(shard, match_id)`. Thời gian UTC RFC3339, giữ độ chính xác nguồn. Null khác 0.

## Bronze

| Path | Nội dung |
|---|---|
| `runs/{run_id}/ids.jsonl` | Một object mỗi ID duy nhất gồm shard, match_id, source, discovered_at |
| `bronze/matches/{shard}/{match_id}.json` | JSON:API gốc, ID trùng yêu cầu |
| `bronze/telemetry/{shard}/{match_id}.json` | JSON array gốc sau giải nén, không rỗng, có event nhận dạng được |
| `bronze/manifests/{shard}/{match_id}.json` | schema_version, shard, match_id, fetched_at, match_bytes, telemetry_bytes, match_sha256, telemetry_sha256, telemetry_verification, status |
| `runs/{run_id}/results.jsonl` | shard, match_id, outcome, stage, reason, attempts, duration_ms, downloaded_bytes |
| `runs/{run_id}/summary.json` | run_id, started_at, ended_at, version, config_redacted, unique_ids, attempted, complete, skipped, failed, pending |

`status=complete` chỉ sau khi cả hai file hợp lệ, đúng checksum trên byte đã lưu. Với telemetry kiểm tra ID nội bộ nếu xác định được ánh xạ, nếu không dùng liên kết asset từ match và ghi mức xác minh. Không tự suy đoán từ tên file. Không append hai kết quả cuối cho cùng ID trong một run. `attempted=complete+failed`, `unique_ids=attempted+skipped+pending`. Complete là cặp mới hoặc vừa sửa, skipped là cặp tốt từ trước. Pending gồm việc chưa thể kết thúc khi hủy.

## Silver

- `matches` gồm khóa trận, created_at, map, mode, duration_s, schema_version.
- `events` có khóa trận cộng `event_index` zero-based, event_at, event_type, phase, attacker_team, victim_team, damage, damage_type, attacker_x_m, attacker_y_m, victim_x_m, victim_y_m và valid_for_combat. Team chỉ có nghĩa trong một trận. Giữ raw index khi sắp xếp.
- `rejects` gồm khóa trận, event_index, reason và stage. Thiếu tọa độ vẫn giữ dòng damage hợp lệ, cho rule kết luận bất định. Không đưa payload chứa thông tin người chơi vào report.

## Episode và Gold

`episodes` có khóa trận, team_low, team_high, start_index, rule_version, start_at, last_pair_at, phase_at_start, label, reason, entrant_team nullable, evidence_indices và distance_m nullable. ID ổn định từ khóa trận, cặp đội đã sắp thứ tự và index mở đầu. Mỗi phiên bản xuất một dòng cho mỗi episode.

`gold` nhóm theo snapshot_id, shard, map, mode, phase_at_start, rule_version. Lưu match_count, episode_count, candidate_count, negative_count, ambiguous_count, candidate_rate, coverage. `candidate_rate = candidate_count / (candidate_count + negative_count)`. `coverage = (candidate_count + negative_count) / episode_count`. Mẫu số 0 trả null. Mỗi match_count dùng distinct khóa trận trong nhóm. Tổng hợp lại từ số đếm và distinct, không lấy trung bình tỷ lệ nhóm.

## Hợp đồng mở rộng v1 · kế hoạch

Gốc vận hành `~/wwdm-collection/` chứa `data/` (data root), `checkpoints/`, `logs/`, `reports/`, `snapshots/`. Giữ nguyên root tùy chọn và pilot. Dưới data root giữ Bronze theo shard (steam hoặc tournament khi xác nhận shard đó). Không di chuyển file. Manifest hiện có schema_version int 1, telemetry_verification string, hai số byte long, fetched_at UTC, còn lại string bắt buộc. Giữ nguyên schema JSON nguồn ở mỗi file, một cặp và manifest mỗi M. Không sửa cặp hoàn chỉnh. Trước phục hồi hay thay bản, bảo toàn byte của snapshot đã chốt ngoài Git.

Quy ước cho bảng mới dưới `silver/` và `gold/` dạng Parquet. M = shard + match_id. E = M + event_index long ≥ 0. Mọi field là string bắt buộc trừ khi ghi kiểu khác, ? cho nullable, time là instant UTC giữ chuỗi gốc khi mất độ chính xác. Mọi dòng dẫn xuất có schema_version int, snapshot_id, source_type (steam/tournament), tournament_id? và lineage qua manifest snapshot chứa đường dẫn tương đối, checksum cặp, run_id, phiên bản biến đổi, cấu hình, danh sách M. Tách tổng hợp theo nguồn và giải, không nhân bản M khi được phát hiện nhiều lần. Quan hệ giải xung đột phải cách ly. PK dưới đây trong một snapshot. FK M tới matches, E tới events, team và player trong M tới teams và participants. Thiếu FK tùy chọn ghi null và reason.

| Dataset và nguồn | Một dòng và khóa | Field và kiểm tra |
|---|---|---|
| bronze/tournaments/details/{tournament_id}/{run_id}.json từ detail | Một phản hồi gốc mỗi giải/run | JSON bất biến, kiểm ID, sidecar v1 có fetched_at time, sha256, match_keys array M có thể rỗng. Lưu listing theo run riêng |
| matches từ match attributes và Start/End | M | created_at time?, start_at time?, end_at time?, map?, mode?, duration_s double? dương, duration_source?, roster_valid bool |
| participants từ participant | M + participant_id | player_key?, team_id?, kind human/bot/unknown, survival_s double? ≥0. Dùng định danh account giả danh theo shard, không join IGN |
| teams từ roster | M + team_id | rank int? dương, organization_key? chỉ khi xác minh liên trận |
| events từ phần tử telemetry | E | event_type từ _T, raw_time? từ _D, event_at time?, phase hoặc unknown, valid_for_combat bool, các field chiến đấu bên dưới nullable |
| damage_events từ TakeDamage | E | attacker_team?, victim_team?, attacker_key?, victim_key?, damage double? ≥0, damage_type?, weapon_id?, attacker_x_m, attacker_y_m, victim_x_m, victim_y_m đều double? |
| kill_events từ KillV2 | E | killer_key?, victim_key?, weapon_id?, finisher_key?, killer_x_m, killer_y_m, victim_x_m, victim_y_m đều double? tại kill, không thay bằng vị trí knock |
| knock_events từ MakeGroggy | E | attacker_key?, victim_key?, weapon_id? |
| revive_events từ Revive | E | reviver_key?, victim_key? |
| positions từ PlayerPosition | E | player_key?, x_m, y_m, z_m đều double?, kiểm phạm vi map |
| zones từ GameStatePeriodic hoặc PhaseChange | E | phase, center_x_m, center_y_m, radius_m đều double?, bán kính không âm |
| rejects từ validation | M + event_index long? + stage + reason | raw_path, null index cho lỗi trận, cho phép M thiếu bản Silver khi lỗi cấu trúc |
| quality từ kiểm tra | M + feature + event_type | eligible bool, reason?, input_count, accepted_count, rejected_count long, đối soát theo index duy nhất |

Trong một M, player_key có giá trị phải ánh xạ duy nhất tới một participant để nối sự kiện. Nếu mơ hồ, cách ly liên kết và ghi lý do. Không đưa null vào khóa nhóm player_statistics. Lấy start_at và end_at từ LogMatchStart và LogMatchEnd đã kiểm tra. Thiếu mốc thì loại khỏi baseline cần mốc đó.

events chiếu cùng field với damage_events cho rule cũ. Chuẩn hóa cm sang m theo [telemetry](../research/telemetry.md). Chỉ ánh xạ weapon_id bằng bảng mã có phiên bản từ damageCauserName hoặc trường nguồn đã kiểm, giữ unknown. Episode theo khóa đã nêu, index và counts long, evidence_indices array long, thời điểm time, distance_m double?, tỷ lệ double?. Kiểm mọi index thuộc M.

| Gold từ Silver | Grain bổ sung sau snapshot, nguồn, shard, map, mode, phase | Số đo tối thiểu |
|---|---|---|
| player_statistics từ participants và combat | player_key | kills, deaths, damage |
| team_statistics từ teams và combat | M + team_id | kills, damage, rank int? |
| weapon_statistics từ damage và kill | weapon_id + distance_bin | hits, kills, damage |
| combat_statistics từ events và episodes khi có | rule_version + phase_at_start cho episode, tách hit theo phase | hits và các cột Gold ở trên khi chạy rule |
| tournament_statistics từ teams và quan hệ | tournament_id + M + team_id | kills, damage, rank int? |

Mỗi nhóm lưu match_count distinct, eligible_count và missing_count long. Kills, deaths, hits long không âm, damage double? điểm. Không có rule thì thiếu chỉ số episode, không điền 0. Dùng dimension tổng riêng biệt với unknown. Giữ bảng đóng góp theo M để tính lại distinct và baseline. Đối soát tổng với Silver đủ điều kiện.

```mermaid
flowchart LR
 Raw[File và checksum] --> Manifest[Snapshot] --> M[Matches] --> E[Events có index]
 E --> Facts[Fact và episode] --> Gold[Gold theo phiên bản] --> Views[View]
 E --> Q[Quality và rejects]
```

Mỗi PK trùng nội dung giữ một, khác nội dung cùng phiên bản cách ly. Tái tạo từ manifest vào thư mục phiên bản mới, kiểm PK, FK, đếm và checksum trước đổi con trỏ. Thử partition theo shard và tháng UTC của trận, bucket unknown khi thiếu ngày, Gold nhỏ theo snapshot. So ngày/tháng và Snappy/Zstd qua byte, số file, thời gian scan theo map/mode và khoảng ngày. Gộp file nhỏ, tránh partition theo người hay trận. Parquet thuần không cung cấp giao dịch.

## Nguồn và khả năng tái lập

Giữ record discovery gốc. Liên kết mở rộng đặt ở `snapshots/{snapshot_id}/sources.jsonl`, một dòng cho mỗi (M, run_id, discovery_method), gồm source_type, tournament_id?, discovered_at time, discovery_method (samples, explicit hoặc tournament), manifest_sha256, match_path, telemetry_path và tournament_path?. Không suy ra nguồn từ mode. Với listing lưu `bronze/tournaments/listings/{run_id}.json`, tách detail dưới `bronze/tournaments/details/{tournament_id}/{run_id}.json`. Gắn checksum và UTC theo cùng quy ước sidecar. Chỉ xuất provenance đã đối chiếu.

Protocol schema mới phải ghi thay đổi field, kiểm tương thích đọc v1 bằng fixture và dựng snapshot mới khi thay nghĩa. Không tái sử dụng checkpoint khác schema. Từ chối join nếu không xác định cùng revision. Đối với thời gian bằng nhau, dùng index gốc để tránh lấy phase từ event sau.
