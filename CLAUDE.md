# Claude Code · Implementation

Read [AGENTS.md](AGENTS.md), your assigned task and its linked contracts. Do not load the entire research folder. No product discovery, competitor research, independent architecture redesign or unassigned features. Use technical documentation only to resolve implementation details.

1. Check scope, dependencies and writable paths. Report missing inputs precisely. Continue independent offline work.
2. Implement the smallest change satisfying the ACs. Own local structure, error handling and unit tests. Do not add services, cross-cutting dependencies or new public contracts without a recorded decision.
3. Run formatting, relevant tests and race detection for concurrent Go code where supported. Record exact commands, exit status and limitations. Do not modify independent QA expectations.
4. Return [handoff](docs/workflow/handoff.md) with base/head, changed files, AC mapping, evidence and open questions. If Git is unavailable, identify the exact patch and state that no commit exists.
5. On rework, address the consolidated finding IDs, add regression tests and identify the new head. Do not start the next task on your own.

## Tự động hóa

- Điểm vào chính thức duy nhất là `tools/wwdm.py`, xem [README](README.md#tự-động-hóa). Các file `tools/wwdm00N.py` là legacy.
- Khi được controller gọi, chỉ sửa file trong phạm vi prompt. Controller chạy gofmt, test và commit tạm. Không tự nhận đã chạy test. Kết thúc bằng `READY` hoặc `BLOCKED` ở dòng cuối.
- Với TASK-004, controller chạy pilot. Claude Code chỉ viết `reports/pilot.md` từ số liệu được cung cấp, không gọi API.
- Khi được giao tự động hóa một task mới, mở rộng `tools/wwdm.py`, không tạo controller riêng.
- Không commit, push, tạo PR hay merge trên repo chính trừ khi chủ dự án yêu cầu.
