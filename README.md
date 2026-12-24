# Winner Winner Data Miner

**PUBG Tactical Analytics · Big Data · Phase 0 · 24/12/2026**

Khi hai đội đang đấu súng, đội thứ ba gây sát thương vào một bên sau bao lâu? Tình huống này xuất hiện ở những giai đoạn nào của trận? Dự án dùng telemetry sau trận để trả lời bằng thống kê nhiều trận và cho phép người xem lần về từng sự kiện gốc.

Đây là bộ đặc tả cho repo. Chưa có code, dữ liệu thật hay kết quả thử nghiệm. Các prompt dưới đây dùng khi bạn mở từng agent có quyền đọc repo.

## Khởi động

1. Giải nén vào thư mục tạm. Chép **nội dung** vào root của repo. Nếu đã có README hoặc hướng dẫn agent, hợp nhất các mục liên quan và giữ quy ước hiện có. Commit tài liệu trước khi giao việc.
2. Đọc [quyết định kiến trúc](docs/architecture/decisions.md). Bản nháp dùng Go và ổ đĩa local cho pilot. Giao TASK-001 theo baseline này nếu phù hợp. Có thể đổi lựa chọn tại đây trước khi giao.
3. Mở Claude Code tại root và dùng prompt bên dưới. Gemini có thể soạn test độc lập song song. Đưa cùng một commit cho Gemini chạy test và ChatGPT/Codex review.
4. Theo dõi [backlog](tasks/README.md). Dùng [mẫu bàn giao](docs/workflow/handoff.md) trong PR. Chỉ chạy live khi có key trong môi trường riêng và người phụ trách yêu cầu chạy.

### Claude Code

> Đọc AGENTS.md, CLAUDE.md và tasks/TASK-001.md cùng các tài liệu task dẫn chiếu. Triển khai TASK-001 theo baseline Phase 0 bằng fixture offline. Không research lại, không gọi API thật, không làm task tiếp theo. Trả diff, lệnh kiểm tra, kết quả và phần chưa xác minh.

### Gemini

> Đọc AGENTS.md, GEMINI.md, tasks/TASK-001.md và chiến lược test. Soạn fixture đối chứng từ đặc tả trước khi xem implementation. Khi có commit, chạy test trên đúng SHA đó. Ghi rõ PASS, FAIL hoặc NOT RUN cho mỗi tiêu chí và cách tái hiện. Không sửa production code.

### ChatGPT / Codex

> Đọc AGENTS.md và docs/workflow/review.md. Review TASK-001 theo diff từ base đến head SHA và báo cáo QA cùng SHA. Đối chiếu từng AC, chỉ ra lỗi kèm vị trí, tác động và test tái hiện. Tổng hợp một danh sách sửa cho Claude. Tách phần chưa có bằng chứng.

## Bản đồ tài liệu

| Cần biết | Mở |
|---|---|
| Mục tiêu, phạm vi, tiêu chí sản phẩm | [Vision](docs/product/vision.md) · [PRD](docs/product/requirements.md) |
| Nghiên cứu và thị trường | [Kết luận khả thi](docs/research/feasibility.md) · [Đối thủ](docs/product/competitors.md) |
| Nguồn dữ liệu | [API và hạn mức](docs/research/pubg-api.md) · [Telemetry](docs/research/telemetry.md) |
| Thiết kế hệ thống | [HLD](docs/architecture/high-level-design.md) · [Stack và ADR](docs/architecture/decisions.md) · [Data contract](docs/architecture/data-model.md) |
| Cách hiểu tình huống | [Từ điển](docs/domain/glossary.md) · [Quy tắc](docs/domain/semantic-events.md) |
| Kế hoạch và chất lượng | [Roadmap](docs/roadmap.md) · [Test](docs/testing/test-strategy.md) · [Ca mẫu](docs/testing/fixtures.md) |
| Điều phối | [Quy ước chung](AGENTS.md) · [Claude](CLAUDE.md) · [Gemini](GEMINI.md) · [Review](docs/workflow/review.md) |

## Trạng thái thông tin

**Đã chốt** là định hướng của chủ dự án. **Đối chiếu** có nguồn công khai. **Đề xuất** là mặc định thiết kế có thể thay đổi. **Cần đo** là câu hỏi thực nghiệm. Tất cả ngưỡng, stack và mốc nghiệm thu định lượng trong bản này là đề xuất trừ khi có ghi khác. Ghi thay đổi và bằng chứng vào repo để phiên agent mới không phụ thuộc lịch sử chat.
