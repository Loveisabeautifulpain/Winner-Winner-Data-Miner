# Codex · Quy trình review

1. Xác nhận task, base và head. Đọc diff, test, contract liên quan. Nếu chỉ nhận tóm tắt, ghi rõ chưa thể duyệt code. So SHA với QA.
2. Kiểm tra nghiệp vụ, idempotency, retry, xử lý lỗi từng trận, hủy goroutine, file tạm, memory, dữ liệu thiếu, đơn vị, timestamp, bảo mật key. Chỉ xét mục áp dụng cho task.
3. Đối chiếu AC với test thực chạy. Không xem mock là bằng chứng live. Kiểm tra mẫu số thống kê, thiên lệch chọn mẫu và khả năng tái tạo.
4. Gộp phát hiện trùng của QA, giải quyết xung đột trước khi chuyển Claude. Mỗi finding ghi ID, file và dòng, input tối thiểu, expected, actual, tác động và điều kiện đóng.
5. Kết luận REQUEST_CHANGES nếu lỗi chặn, NEEDS_EVIDENCE nếu thiếu bằng chứng bắt buộc, APPROVE nếu đủ. Lỗi mất dữ liệu, lộ key, ghi sai nhãn theo contract hoặc AC fail đều chặn. Đề xuất style không chặn.
6. Khi có SHA mới, chạy lại các kiểm tra bị ảnh hưởng và regression. Sau ba vòng sửa chưa đạt, tóm tắt điểm nghẽn cho chủ dự án. Chỉ chủ dự án quyết định merge.

## Khi chạy qua controller

[`tools/wwdm.py`](../../README.md#tự-động-hóa) gọi Codex hai lần mỗi vòng, đều chỉ đọc. Dòng cuối phải đúng một trong các giá trị sau:

| Bước | Giá trị | Tương ứng |
|---|---|---|
| Review | `CODE_OK`, `CODE_FIX` | Không có lỗi chặn, hoặc cần sửa |
| Tổng hợp | `APPROVE` | APPROVE |
| Tổng hợp | `FIX` | REQUEST_CHANGES, trả về Claude Code |
| Tổng hợp | `RETEST` | NEEDS_EVIDENCE, chỉ QA làm lại |
| Tổng hợp | `BLOCKED` | Cần chủ dự án xử lý, controller dừng |

Controller chạy tối đa `WWDM_MAX_ROUNDS` vòng, mặc định 4 vòng gồm lần đầu và ba vòng sửa.

Claude Code và Antigravity có thể dùng checkout riêng. Không yêu cầu hai agent chỉnh chung task file. Lead cập nhật [board](../../tasks/README.md) sau khi nhận kết quả.
