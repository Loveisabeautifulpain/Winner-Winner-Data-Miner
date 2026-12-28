# Bộ ca tổng hợp độc lập

Dữ liệu giả. Mỗi dòng là trận riêng, xét riêng episode A–B đầu tiên trừ khi ghi khác. Mặc định squad, thời gian tương đối giây, damage 10, y=0. Ký hiệu `4 BA 30` nghĩa là giây 4, B gây damage lên A, nạn nhân ở x=30 **mét**. Khi dựng raw nhân tọa độ với 100. Mốc kết thúc ở giây 90 có LogMatchEnd, trừ S10. Prefix P = `0 AB 0, 4 BA 30`.

| ID | Chuỗi | Kỳ vọng v0.1 | Điều cần bắt |
|---|---|---|---|
| S01 | P, 12 CB 90 | candidate, C, 60 m | Bằng chứng [0,1,2] nếu mảng chỉ có các hit rồi end |
| S02 | P, C chạy qua ở giây 8 | negative | Position không phải damage |
| S03 | P, 20 CA 30 | negative | Quá 15 giây |
| S04 | P, 19 CA 130 | candidate | Đúng hai ngưỡng |
| S05 | P, 12 CA 131 | negative, DISTANT_ONLY | Baseline thời gian cho candidate |
| S06 | 0 AB 0, 2 CA 10, 4 BA 30 | ambiguous | Không dùng dữ liệu tương lai |
| S07 | P, 4 CA 0 | ambiguous | Trùng timestamp đáp trả |
| S08 | P, 9 CA null | ambiguous | Null khác 0 |
| S09 | P, 8 CA 50, 9 DA 40 | candidate, C | Một dòng cho cặp gốc |
| S10 | P, file dừng giây 6, thiếu end | ambiguous | Cửa sổ bị cắt |
| S11 | P, 19 AB 5, 35 BA 7 | 2 episode A–B, cả hai negative | Tách khi gap >15 |
| S12 | P, 6 AA 30, 8 môi trường đánh A | negative | Friendly fire và môi trường |
| S13 | P, 10 AC 30 | negative | Hướng sát thương đảo |
| S14 | 12 CB 90, 0 AB 0, 4 BA 30 | candidate, evidence [1,2,0] | Sort nhưng giữ index |
| S15 | P, 6 CA null, 8 DA 32 | candidate, D | Bằng chứng đủ ưu tiên hơn bất định |

## Fixture HTTP tối thiểu

```json
{"data":{"type":"sample","relationships":{"matches":{"data":[{"type":"match","id":"m1"},{"type":"match","id":"m1"},{"type":"match","id":"m2"}]}}}}
```

```json
{"data":{"type":"match","id":"m1","attributes":{"gameMode":"squad-fpp","mapName":"Example"},"relationships":{"assets":{"data":[{"type":"asset","id":"a1"}]}}},"included":[{"type":"asset","id":"other","attributes":{"URL":"https://example.invalid/wrong"}},{"type":"asset","id":"a1","attributes":{"URL":"https://example.invalid/m1"}}]}
```

```json
[{"_T":"LogPlayerTakeDamage","_D":"2026-12-01T00:00:00Z","attacker":{"teamId":1},"victim":{"teamId":2,"location":{"x":3000,"y":0,"z":0}},"damage":10,"damageTypeCategory":"Damage_Gun"}]
```

Dùng transport giả thay URL, không gọi tên miền trong fixture. Đây là payload rút gọn cho parser, không đủ xác nhận trận thật. Sinh thêm bản gzip, body cắt giữa chừng, ID sai, asset thiếu và chuỗi status 429 → 200.

## Fixture tổng hợp dự kiến · không dùng payload thật

| ID | Input tối thiểu và oracle |
|---|---|
| F005 | Hai ID giải giống nhau, một M liên kết hai lần → một M. Detail 401 hoặc asset 404 → thiếu dữ liệu, không gắn giải cho Steam |
| F006 | S14 cộng event thiếu _D và loại lạ, thêm Training rỗng → đủ index hoặc reject có lý do, không tính roster Training |
| F007 | Hai shard cùng ID, damage 10 và 20 → hai trận, tổng 30, không có kill thì kill share null |
| F008 | Giây 30, 0, 30 và null → index 1,0,2 và reject 3. 5x phát ở giây 0,6,6 |
| F009 | Start, hit ở giây 60 rồi 59 và lặp 59 cùng E → 1 hit mỗi cửa sổ. Xen trận khác năm vẫn giữ cả hai |
| F010 | Batch 10, mới 20 → 30 trước/sau phủ. Revision mới thay 20 bằng 15 → 25. Replay hai lần vẫn 25 |
| F011 | F007 hai map, lọc map đầu → N=1, damage 10. Lọc map thứ ba → rỗng. Biến thể có hai trận cùng shard với cùng player_key, một khóa giống vậy ở shard khác và một null → hai tài khoản, một participant thiếu khóa |
| F012 | Hai đội mỗi đội một người, một kill hợp lệ → một đội sống. Lịch sử trước trận 5, sau trận 50 → chỉ dùng 5 khi đủ N |
| F013 | S01–S15 cộng hai đội ngoài cùng mốc, chọn index nhỏ khi cùng hợp lệ. Không dùng rule làm nhãn người |
| F014 | Ghép F007–F013, ngắt sau ghi. Restart khớp lần liền mạch. Tải nhân bản có namespace riêng |
| F015 | Bộ demo F014 và bản sai checksum → bản sai không thay snapshot hoạt động |
