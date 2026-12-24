# Data contract v0.1 · Đề xuất

Mọi đường dẫn tương đối với data root ngoài Git, mặc định `data/`. Kiểm tra shard và ID là thành phần đường dẫn an toàn. Chỉ chấp nhận chữ, số ASCII, gạch ngang và gạch dưới. Khóa trận là `(shard, match_id)`. Thời gian UTC RFC3339, giữ độ chính xác nguồn. Null khác 0.

## Bronze

| Path | Nội dung |
|---|---|
| `runs/{run_id}/ids.jsonl` | Một object mỗi ID duy nhất gồm shard, match_id, source, discovered_at |
| `bronze/matches/{shard}/{match_id}.json` | JSON:API gốc, ID trùng yêu cầu |
| `bronze/telemetry/{shard}/{match_id}.json` | JSON array gốc sau giải nén, không rỗng, có event nhận dạng được |
| `bronze/manifests/{shard}/{match_id}.json` | schema_version, shard, match_id, fetched_at, match_bytes, telemetry_bytes, match_sha256, telemetry_sha256, status |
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
