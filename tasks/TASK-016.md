# TASK-016 · Đối soát pipeline trên snapshot thật

P1 · Data Engineering & Analytics · ACCEPTED · [PRD](../docs/product/requirements.md)

Phụ thuộc kỹ thuật gồm 015. Chạy offline với snapshot Steam của collector do chủ dự án cung cấp ngoài Git. Không gọi API. Xem [Bronze](../services/collector.md), [schema](../docs/architecture/data-model.md), [chỉ số](../docs/product/analytics.md) và [quy trình QA](../docs/testing/test-strategy.md).

## Phạm vi

Claude Code triển khai hàm kiểm chứng tái lập trong benchmarks và unit test tổng hợp. Tái sử dụng các bước hiện có, ghi rõ API gọi hàm cho QA. Chỉ dùng thư mục tạm và PostgreSQL tạm của integration. Báo lỗi theo giai đoạn nếu gặp bất tương thích ở module ngoài phạm vi. Không sửa nguồn, bỏ trận lỗi hay thay bằng fixture.

## Acceptance criteria

- [ ] AC1 · Đọc toàn bộ N bộ manifest, match và telemetry được chọn từ Bronze. Kiểm tra liên kết, schema và checksum. N > 0. Kiểm thử dữ liệu hỏng phải dừng trước ghi serving.
- [ ] AC2 · Chạy Normalize → Silver → Spark Gold trên dữ liệu thật. Đối chiếu tập trận và số trận riêng biệt, ghi số sự kiện đầu vào, số dòng bị loại theo quy tắc và số dòng Gold. Giải thích mọi chênh lệch theo hợp đồng.
- [ ] AC3 · Nạp PostgreSQL tạm, truy vấn qua lớp dữ liệu Dashboard lịch sử. Đối chiếu tập trận và tổng kills với Gold và phép tính QA độc lập theo cùng bộ lọc. Chạy lại trên cùng snapshot không tăng số bản ghi hoặc đổi tổng.
- [ ] AC4 · Không ghi dữ liệu thô, ID, đường dẫn nguồn, URL hoặc khóa vào Git, log hay prompt. Báo cáo N, phạm vi mẫu, sai lệch và giới hạn. Thiếu bằng chứng thật thì chưa nghiệm thu.

## QA và bàn giao

Antigravity viết tests/acceptance/test_task016.py. Chỉ khi controller chạy QA, biến WWDM_REAL_ROOT trỏ tới thư mục chứa bronze/{manifests,matches,telemetry}/steam ở chế độ chỉ đọc. Tính N từ dữ liệu được mount. Kiểm tra độc lập từng AC bằng unittest, dùng fixture cho ca lỗi. Sau đối soát thành công in đúng một dòng riêng (flush=True), thay N bằng số trận phân biệt thực đo tại từng bước và E bằng số sự kiện đầu vào. R là số dòng bị loại và K là tổng kills, đều không âm. G là số dòng Gold. N, E và G phải dương.

```text
EVIDENCE REAL016 bronze=N silver=N gold=N serving=N dashboard=N events=E rejected=R gold_rows=G kills=K mismatches=0
```

Controller chỉ giữ dòng tổng hợp hợp lệ và kết quả unittest đã lọc cho QA thật. Codex đối chiếu code và bằng chứng cùng SHA theo [review](../docs/workflow/review.md). Không suy rộng mẫu cho toàn bộ dữ liệu PUBG.

## Điều kiện thực thi

| Thuộc tính | Giá trị |
|---|---|
| Runtime | Workflow |
| Phạm vi | benchmarks |
| Đầu vào | tests/acceptance/test_task015.py, pipelines/normalize/bronze.py, db/serving.sql |
| Chế độ | offline |
