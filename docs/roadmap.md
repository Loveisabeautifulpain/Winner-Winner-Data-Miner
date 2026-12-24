# Kế hoạch thực hiện

| Phase | Câu hỏi cần trả lời | Bằng chứng để chuyển bước |
|---|---|---|
| 0 · Đặc tả | Agent có thể làm việc không cần chat cũ? | Spec, role, AC và fixture trong repo. Owner chọn baseline cho task đầu |
| 1 · Thu thập | Có thể tải và tái chạy đáng tin cậy? | TASK-001–004. Một cặp thật truy vết được, báo cáo pilot và rerun. Nếu không đạt 100, ghi nguyên nhân và điều chỉnh phạm vi |
| 2 · Semantic PoC | Rule nhận diện được gì và nhầm ở đâu? | TASK-005–007. Test biên, nhãn người, coverage và lỗi. Nếu yếu, thu hẹp phát biểu hoặc quay về mô tả chuỗi hit |
| 3 · Batch Big Data | Có giữ đúng kết quả khi tăng dữ liệu? | TASK-008. Parquet, Spark, đối chiếu với bản tham chiếu và benchmark |
| 4 · Analytics | Truy vấn nào có giá trị? | Số trận, tần suất episode, phase, map, cỡ mẫu. Mở rộng movement nếu đủ dữ liệu |
| 5 · API và dashboard | Người dùng kiểm tra được bằng chứng không? | Drill-down từ aggregate đến timeline và lý do |
| 6 · Kiểm chứng tổng thể | Độ tin cậy và giới hạn là gì? | Chạy lại từ snapshot, kiểm thử độc lập, đối soát và báo cáo tài nguyên |
| 7 · Báo cáo | Nhóm có thể tái hiện demo không? | Hướng dẫn chạy, biểu đồ, slide, nguồn và giới hạn |

QA chạy theo từng task. Chưa đặt deadline khi chưa có lịch nộp, số thành viên và tài nguyên máy. Không mở rộng hạ tầng chỉ để tăng số công nghệ.
