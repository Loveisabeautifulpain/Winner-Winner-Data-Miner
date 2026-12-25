# TASK-004 · Báo cáo pilot dữ liệu thật

**Đề xuất: GO** cho việc thu thập trên shard `steam` với cách lưu hiện tại. Pilot đạt 100/100 cặp match và telemetry. Lượt phát lại offline đo được 0 GET. GO không xác nhận rule nhận đúng tình huống.

Controller chạy collector, đo và cung cấp số liệu. Claude Code chỉ đối soát và viết báo cáo, không gọi API, không chạy test. QA và review cho bản này: NOT RUN tại thời điểm viết.

## AC1 · Cấu hình và mẫu

| Mục | Giá trị |
|---|---|
| UTC | 2026-12-25 09:35:59 |
| Shard / seed / workers | `steam` / 4 / 2 |
| Commit thu thập | `3e24b6aea239bf053c8414453d006576fd56c72b` |
| Image | `sha256:43e7d3a9df5064314c10532a8decb04d0567ee8a815ee5a6c48c27765e41e11c` |
| ID khả dụng / đã chọn | 783 / 100 (trần 150) |

| Batch | Complete | Skipped | Failed | Giây | Cặp/giây |
|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 0 | 0 | 2,122 | 0,47 |
| 10 | 10 | 0 | 0 | 5,935 | 1,68 |
| 89 | 89 | 0 | 0 | 39,374 | 2,26 |
| **100** | **100** | **0** | **0** | **47,431** | **2,11** |

Theo mã controller (`tools/wwdm.py:352-367,435-453`), mỗi cặp hoàn tất được kiểm tra checksum và schema cơ bản trước khi sang batch sau, nên trận đầu được kiểm trước batch 10. Không có cặp dùng lại.

Bảng trên là cấu hình ghi nhận khi chạy. Quota 10 RPM, timeout 60 giây và tối đa 3 lần thử là mặc định trong đặc tả, không phải số đo.

## AC2 · Kết quả và hiệu năng

| Chỉ số | Giá trị |
|---|---|
| Tỷ lệ hoàn tất | 100/100 = 100% |
| Lỗi theo loại | Không ghi nhận |
| Retries (collector báo) | 0 |
| Event | 3.608.154, trung bình 36.081,54/trận |
| Tổng byte lưu (suy từ dự báo) | 2.208.374.919, khoảng 2,21 GB |
| Byte mỗi cặp p50 / p95 | 22.832.915 / 33.594.676 |
| Tốc độ hữu ích | khoảng 7.590 cặp/giờ, ngoại suy từ 47,431 giây |
| Dự báo 10.000 cặp | 220.837.491.900 byte, khoảng 220,8 GB |
| GET và RPM của lần chạy live | Không có, lần chạy đó không đo HTTP |
| Byte truyền mạng, dung lượng tạm, Silver/Gold | Không có trong số liệu được cung cấp |

Dự báo bằng trung bình byte mỗi cặp × 10.000. Byte lưu không phải băng thông. Thời gian chỉ gồm các batch hoàn tất, không gồm discovery và lần chạy bị ngắt.

## AC3 · Chạy lại và dữ liệu cho rule

### Đối soát chạy lại

| Phép đo | Rerun của pilot, tắt mạng | Phát lại offline riêng, có đếm HTTP |
|---|---|---|
| Skipped | 100/100 | 100/100 |
| GET | Không đo, chỉ có `attempts=0` | **0** |
| Request HTTP khác | Không đo | 0 |
| Checksum | Không đổi | Không đổi |
| Thời gian | 2,074 giây | Không có |

Lượt phát lại dùng snapshot rerun đã lưu, bản sao Bronze và mã tại commit thu thập. Bộ đếm chặn và đếm request ở tầng HTTP, mạng bị cô lập. Số 0 chỉ áp dụng cho lượt này, không phải số GET của lần chạy live.

### Độ đầy đủ theo trận

| Mode | Trận | Có hit đối đầu, mọi hit đủ timestamp và x/y nạn nhân | Đồng thời không có damage dương thiếu team | Hit đối đầu | Hit thiếu timestamp hoặc x/y | Damage dương thiếu team |
|---|---:|---:|---:|---:|---:|---:|
| squad | 61 | 61/61 = 100% | 0/61 = 0% | 31.972 | 0 | 239.122 |
| squad-fpp | 16 | 16/16 = 100% | 0/16 = 0% | 6.968 | 0 | 81.937 |
| **Tổng squad** | **77** | **77/77 = 100%** | **0/77 = 0%** | **38.940** | **0** | **321.059** |
| Khác | 23 | 21/23 = 91,30% | 1/23 = 4,35% | 9.840 | 0 | 86.008 |

Hit đối đầu là damage dương giữa hai team đã biết và khác nhau. Hai trận thuộc mode khác không có hit đối đầu. Proxy cũ, chỉ cần một hit hợp lệ mỗi trận, cũng đạt 77/77.

Toàn bộ damage dương thiếu team đều không có attacker. Nhóm này gồm sát thương môi trường nên không mặc nhiên là dữ liệu hỏng, nhưng số liệu không tách theo nguyên nhân.

Đặc tả chưa định nghĩa trận “đủ dữ liệu”. Báo cáo nêu cả 77/77 và 0/77, không chọn ngưỡng. ChatGPT cần quyết định tiêu chí.

### Độ phủ field theo event và vai trò

Mẫu số là toàn bộ `n` event của loại đó. Tổng `n` của 48 loại bằng 3.608.154, khớp AC2. Timestamp đạt n/n = 100% ở cả 48 loại. “Team, x/y” nghĩa là hai field có cùng tử số.

| Event có field thiếu | Vai trò | Team, x/y | Tỷ lệ |
|---|---|---:|---:|
| `LogPlayerTakeDamage` | attacker | 229.474/649.508 | 35,3304% |
| `LogPlayerTakeDamage` | victim | 649.508/649.508 | 100% |
| `LogPlayerKillV2` | victim | 8.744/8.744 | 100% |
| `LogPlayerKillV2` | killer | 7.994/8.744 | 91,4227% |
| `LogPlayerKillV2` | finisher | 8.239/8.744 | 94,2246% |
| `LogPlayerKillV2` | dBNOMaker | 5.370/8.744 | 61,4135% |

Các loại còn lại đạt n/n = 100% cho mọi field được đo:

| Vai trò được đo | Event (`n`) |
|---|---|
| attacker và victim: team, x/y | `LogArmorDestroy` (6.265), `LogPlayerMakeGroggy` (7.339) |
| reviver và victim: team, x/y | `LogPlayerRevive` (1.771) |
| attacker: team, x/y | `LogPlayerAttack` (336.647), `LogPlayerDestroyProp` (67), `LogPlayerUseFlareGun` (32), `LogPlayerUseThrowable` (18.014), `LogVehicleDamage` (27.185), `LogVehicleDestroy` (126), `LogWheelDestroy` (1.031) |
| character: team, x/y | `LogCharacterCarry` (200), `LogHeal` (607.141), `LogItemAttach` (84.121), `LogItemDetach` (78.724), `LogItemDrop` (102.004), `LogItemEquip` (190.168), `LogItemPickup` (270.891), `LogItemPickupFromCarepackage` (1.664), `LogItemPickupFromCustomPackage` (127), `LogItemPickupFromLootBox` (25.212), `LogItemPickupFromVehicleTrunk` (645), `LogItemPutToVehicleTrunk` (1.046), `LogItemUnequip` (160.939), `LogItemUse` (79.505), `LogObjectDestroy` (17.501), `LogObjectInteraction` (52.974), `LogParachuteLanding` (14.227), `LogPlayerCreate` (9.407), `LogPlayerPosition` (673.195), `LogSwimEnd` (10.431), `LogSwimStart` (10.528), `LogVaultStart` (35.781), `LogVehicleLeave` (20.909), `LogVehicleRide` (20.910), `LogWeaponFireCount` (28.080) |
| chỉ timestamp | `LogCarePackageLand` (1.526), `LogCarePackageSpawn` (1.510), `LogEmPickupLiftOff` (112), `LogGameStatePeriodic` (15.667), `LogMatchDefinition` (100), `LogMatchEnd` (100), `LogMatchStart` (100), `LogPhaseChange` (1.504), `LogPlayerLogin` (5.126), `LogPlayerLogout` (5.280), `LogSpecialZoneInCharacters` (24.070) |

Phép đo chỉ xác nhận timestamp có múi giờ, team là số nguyên và x/y hữu hạn. Nó không xác nhận giá trị đúng với diễn biến trận. Giá trị phase và bán kính vòng bo chưa được đo.

## AC4 · Quyết định

**GO** vì đủ 100 cặp thật đã xác minh, không ghi nhận lỗi hay retry, và chạy lại không đổi dữ liệu. Kết quả khớp điều kiện của controller (`tools/wwdm.py:458`): đủ 100 cặp và có ít nhất một trận đạt proxy.

GO không bao gồm độ chính xác rule, khả năng chịu tải dài hạn hay quota 50 RPM.

## Bất định

- Mẫu từ một shard, một snapshot, một seed, không đại diện cho shard hay thời điểm khác.
- Lượt chạy ngắn, không gặp lỗi, nên chưa thử 429, 5xx hay lỗi CDN thật.
- Batch khác kích thước nên chênh lệch tốc độ không phải so sánh concurrency.
- Dự báo dung lượng chỉ dùng cho map, mode và cách lưu tương tự.
- Chưa chạy rule: chưa biết số episode, số ca bất định hay tỷ lệ nhận sai.

## Đối chiếu AC và finding

| Mục | Trạng thái theo số liệu controller | Còn lại |
|---|---|---|
| AC1 | Đạt | QA đối soát |
| AC2 | Đạt, có ghi lý do thiếu | GET và RPM live không có |
| AC3 | Đã có số đo GET offline, skipped, checksum và field | QA đối soát, ChatGPT chốt tiêu chí “đủ dữ liệu” |
| AC4 | GO | Product Owner nghiệm thu |
| CR-004-01 | Đã bổ sung độ phủ field và hai tỷ lệ squad | Chờ tiêu chí và QA |
| CR-004-02 | Đã bổ sung số GET đo tại tầng HTTP: 0 | Chờ QA |

Base là commit thu thập ở AC1. Head vòng trước là `1749857`. Head mới do controller tạo sau báo cáo này.
