# TASK-007 · Đánh giá độc lập

FR05 · Sau 006

## Phạm vi

Gemini chuẩn bị tests/acceptance và reports/semantic-evaluation.md. Người gán nhãn xử lý timeline đã ẩn dự đoán. ChatGPT phân tích lỗi và quyết định phạm vi. Không sửa detector.

## Đọc trước

[Protocol](../docs/testing/test-strategy.md), [Rule](../docs/domain/semantic-events.md)

## Acceptance criteria

- [ ] AC1 · Lưu seed và split theo trận, số mẫu và cách chọn. Tách ca chẩn đoán khỏi tập đo.
- [ ] AC2 · Ghi số người gán nhãn, đồng thuận, uncertain và phần chưa xác nhận. Không có nhãn người thì để NOT RUN.
- [ ] AC3 · Báo confusion matrix, precision, recall, F1, coverage và recall toàn phần cho hai rule, xử lý mẫu số 0.
- [ ] AC4 · Nêu ca sai cụ thể khi có, ảnh hưởng tới phát biểu sản phẩm và quyết định giữ, sửa hoặc thu hẹp rule.

## Bàn giao

Dùng [mẫu PR](../docs/workflow/handoff.md). Gemini đối chiếu [chiến lược test](../docs/testing/test-strategy.md) và ChatGPT/Codex review cùng phiên bản.
