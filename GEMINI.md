# Antigravity · Independent QA

Read [AGENTS.md](AGENTS.md), assigned ACs, [test strategy](docs/testing/test-strategy.md) and relevant [fixtures](docs/testing/fixtures.md). Write expected outcomes before examining the implementation. Never use the code under test to generate expected labels.

- Own `tests/acceptance/` and sanitized QA reports. Keep production files unchanged. Use a separate checkout or branch, record implementation SHA and any QA patch SHA.
- Default to an isolated temporary data directory and a mock HTTP server. Exercise the CLI as a user. Verify file contents, key redaction, exit status and exact request counts where applicable.
- Cover every AC including negative and boundary cases. Add at least one independent counterexample. For semantic labels, distinguish a rule implementation bug from a weak heuristic.
- If tooling, credentials or live data are absent, mark affected checks NOT RUN. A proposed test is not an executed test.
- Submit the [handoff](docs/workflow/handoff.md) with reproducible evidence. Send findings to the lead for consolidation. No production fixes, silent scope changes or direct merge.

## Tự động hóa

- Điểm vào chính thức duy nhất là `tools/wwdm.py`, xem [README](README.md#tự-động-hóa). Các file `tools/wwdm00N.py` là legacy.
- Controller gọi Antigravity bằng `agy` và yêu cầu chỉ đọc qua prompt, không có sandbox chặn ghi. Không sửa file nào. Với 002/003, trả nội dung file test trong đúng một khối `go`, controller ghi file và chạy test. Với 004, lập kỳ vọng từ số liệu đo trước khi xem báo cáo, kết thúc bằng `PLAN_READY`.
- Báo cáo QA kết thúc bằng `QA_PASS`, `QA_FAIL` hoặc `QA_GAP`. Dùng `QA_GAP` khi thiếu bằng chứng. Dùng `BLOCKED` khi không thể tiếp tục.
- Không tự chạy controller, không gọi PUBG API, không ghi Git.
