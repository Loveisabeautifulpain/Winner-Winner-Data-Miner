# Semantic event recognition · third_party_v0.1

**Đề xuất kiểm chứng, chưa hiệu chỉnh.** Câu hỏi hẹp là liệu một đội ngoài cặp A–B có gây sát thương vào A hoặc B gần điểm giao tranh sau khi A–B đã đáp trả nhau không. Mỗi kết quả mô tả một cặp gốc. Một cuộc hỗn chiến có thể sinh nhiều cặp.

## Thuật toán tham chiếu

1. Chỉ xét trận squad hoặc squad-fpp đủ dữ liệu. Sắp theo `(event_at, event_index)`. Hit là LogPlayerTakeDamage với damage > 0, attacker và victim có team hợp lệ khác nhau, loại môi trường và tự gây. Không dùng LogPlayerAttack làm hit.
2. Với mỗi cặp không thứ tự A–B, mở episode từ hit đầu. Hit cùng cặp cách hit trước **trên 15 giây** mở episode mới. Đúng 15 giây vẫn cùng episode. Các hit C→A không kéo dài A–B.
3. Xét C→A hoặc C→B với C khác A và B từ lúc mở đến hết 15 giây sau hit A–B cuối. Tại từng hit ngoài, chỉ dùng hit cặp đã xảy ra. Nếu chưa thấy đủ A→B và B→A trước C, hoặc C cùng timestamp với hit xác lập đáp trả, đánh dấu bất định `EARLY_OR_TIED`. Không lấy hit xảy ra sau C để hợp thức hóa C.
4. Với trường hợp đủ đáp trả, so vị trí **nạn nhân** của hit ngoài và nạn nhân của hit cặp gần nhất trước đó. Dùng khoảng cách Euclid 2D theo mét. ≤100 m cho `candidate/NEAR_ENTRY`, >100 m loại hit ngoài đó. Thiếu một tọa độ cho `ambiguous/MISSING_LOCATION`. Không dùng khoảng cách từ người bắn C vì có thể là bắn tỉa xa.
5. Mỗi episode xuất đúng một dòng. Lấy candidate đầu tiên theo thứ tự đã định nếu có, sau đó ưu tiên bất định sớm nhất. Nếu không có cả hai, trả `negative/NO_ENTRY` hoặc `negative/DISTANT_ONLY`. Cửa sổ bị cắt trước khi kết thúc mà chưa có candidate thì `ambiguous/TRUNCATED` trừ khi có xác nhận trận đã kết thúc. Không tạo episode cho dữ liệu không đủ xác định cặp. Báo số dòng loại.
6. Evidence giữ index mở đầu, đáp trả nếu có, hit cặp gần nhất và hit ngoài quyết định nếu có, loại trùng. Lưu team C nếu xác định, khoảng cách, rule version và phase tại lúc mở. Rerun cùng cấu hình sinh cùng kết quả.

**Baseline thời gian** dùng cùng episode và yêu cầu đáp trả, bỏ riêng bước khoảng cách. So hai rule trên cùng tập. Các ngưỡng 15 giây và 100 m là giả thuyết kỹ thuật. Trên development set thử 10/15/20 giây và 50/100/150 m, khóa phiên bản trước holdout. Khi thay gap làm thay đổi episode, đánh giá lại đơn vị đối chiếu theo timeline, tránh ghép tùy tiện.

## Ví dụ

Ở giây 0, A đánh B tại (0,0). Giây 4, B đánh A tại (30,0). Giây 12, C đánh B tại (90,0). Khoảng cách giữa hai nạn nhân gần nhất là 60 m, độ trễ 8 giây. Kết quả cho A–B là candidate. Nếu C đã phục kích từ đầu nhưng chưa gây damage thì nhãn vẫn như vậy. Đây là giới hạn quan sát cần ghi trong báo cáo.

## Các tình huống tiếp theo

| Nghiệp vụ | Tín hiệu có thể thử | Phản ví dụ hoặc phần thiếu |
|---|---|---|
| Đi bo bị bắn rụng | Nhiều vị trí tiến vào vòng, damage đối thủ rồi knock | Đứng ngoài bo giao tranh, chết do bo hoặc lên xe. Cần phân biệt nguyên nhân |
| Bắn tỉa mở giao tranh | Hit đầu sau khoảng yên lặng, weapon và khoảng cách xa | Phát mở đầu trượt, phản công sau khi bị bắn trượt. Không gắn ý định “bắn trộm” |
| Phục kích | Một đội ít di chuyển trước hit đầu, đối thủ đang tiếp cận | Người giữ góc có thể đang hồi máu hoặc mất kết nối |
| Công / thủ nhà | Vượt ranh công trình và damage trước/sau, đội giữ vị trí | Cần bản đồ công trình, tầng, phiên bản và tần suất vị trí đủ dày |
| Phối hợp đội | Nhiều đồng đội gây damage lên cùng mục tiêu trong cửa sổ ngắn | Không thể suy ra nội dung voice chat hay kế hoạch |

Các hàng trên là backlog nghiên cứu. Không triển khai cùng rule đầu tiên.

## Hợp đồng detector dùng chung

TASK-013 và P06 dùng [episodes](../architecture/data-model.md) với đầu vào, phiên bản và bằng chứng cố định. Tách lỗi tạo cặp, lỗi nhãn và abstention. Đo false positive do hai giao tranh gần nhau, false negative do thiếu hit hoặc đáp trả theo [protocol](../testing/test-strategy.md). Detector mới cần đơn vị, phản ví dụ và tập đánh giá riêng.
