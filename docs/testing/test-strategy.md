# QA và đánh giá dữ liệu

Claude viết unit test đi kèm code. Antigravity soạn oracle từ đặc tả trước khi xem implementation, chạy integration và kiểm tra dữ liệu trên cùng SHA với reviewer. Không dùng đầu ra của rule làm nhãn người.

| Mã | Thử nghiệm | Kỳ vọng |
|---|---|---|
| Q1 | Hai ID giống nhau, khác shard, ID không an toàn, dòng sai | Gộp đúng khóa, không ghi ra ngoài data root, báo nguyên nhân |
| Q2 | Samples lặp, match lẫn asset khác, gzip, body cụt | Chọn đúng asset theo reference, không công bố file cụt |
| Q3 | 429 reset, 503 kéo dài, 401, 404, cancel | Đồng hồ giả kiểm tra số lần và chờ. Không gửi key tới CDN |
| Q4 | Crash sau ghi match, hỏng checksum telemetry, hai worker cùng ID | Phục hồi đúng phần, một kết quả cuối, không race |
| Q5 | Chạy hai lần cùng input | Lần hai không GET cặp hoàn chỉnh khi dùng snapshot. Báo skipped |
| Q6 | Out-of-order, field null, unknown event, nhiều trận cùng teamId | Giữ index, không trộn trận, đối soát input = accepted + rejected |
| Q7 | [S01–S15](fixtures.md) và ca độc lập | So nhãn, reason, evidence, khoảng cách, số episode |
| Q8 | Batch lặp, partition khác, mẫu số 0 | Cùng số đếm, tỷ lệ null khi không xác định |
| Q9 | Chạy live có giới hạn | Báo số ID, byte, thời gian, lỗi và phiên bản. Không lộ key |

## Gán nhãn thủ công

Chọn trận trước khi tách dev và holdout, cố định seed. Không chia episode cùng trận sang hai tập. Lấy cả episode dự đoán negative và ambiguous. Chọn ngẫu nhiên cho tập đo chính, giữ ca khó ở tập chẩn đoán riêng. Mục tiêu thăm dò 50 episode từ ít nhất 10 trận nếu đủ dữ liệu. Nếu thiếu, công bố cỡ mẫu thực và giới hạn kết luận.

Hai người độc lập xem timeline hoặc replay đã ẩn dự đoán. Hỏi “khi hai đội còn giao tranh, một đội khác có tham gia gây sát thương vào giao tranh đó không?”. Ghi yes, no hoặc uncertain cùng thời điểm, đội và căn cứ. Không dùng ngưỡng của thuật toán làm đáp án. Lưu tỷ lệ đồng thuận trước thảo luận. Bất đồng chưa giải được giữ uncertain. Nếu chỉ có một người hoặc chỉ có telemetry, ghi rõ hạn chế.

```text
shard,match_id,episode_id,split,reviewer,label,evidence_start_utc,evidence_end_utc,notes
```

## Chỉ số

Trên tập người đã phân giải yes/no và model có kết luận, báo TP, FP, TN, FN, precision = TP/(TP+FP), recall = TP/(TP+FN), F1 = 2TP/(2TP+FP+FN). Mẫu số 0 ghi N/A. Báo riêng coverage trên toàn bộ nhãn người đã phân giải, số uncertain, và recall toàn phần = TP / mọi yes kể cả khi model abstain. So baseline trên cùng tập, ghi rõ số ca bị bỏ qua bởi từng rule. Có bảng lỗi theo mode và nguyên nhân. Chưa đặt ngưỡng chất lượng sản phẩm khi chưa có baseline.

Kiểm tra thêm một số đoạn timeline ngẫu nhiên ngoài episode để phát hiện giao tranh bị bỏ ngay từ bước tạo cặp. Recall theo episode không đo được lỗi này.
