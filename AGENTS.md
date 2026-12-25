# Winner Winner Data Miner · Shared operating rules

Read this file, your role file and the assigned task. Load only the contract sections linked by the task. The repo carries decisions across sessions. Chat history is optional.

| Owner | Authority |
|---|---|
| Product Owner | Scope, priorities, final acceptance, Git branch, commit, push, PR and merge |
| ChatGPT | Business rules, competitor research, architecture and specifications |
| Claude Code | Assigned implementation, unit tests, build and operational notes |
| Antigravity | Independent acceptance, integration and data quality tests |
| Codex | Technical review of the submitted diff against the task and evidence, final consolidation |
| Python controller | Orchestration, test execution and checkpoints through `tools/wwdm.py` |

## Working agreement

- Work on one assigned task and branch at a time. Use `feat/TASK-NNN-topic` or `qa/TASK-NNN-topic`. Keep QA changes separate from the production diff.
- Respect [decisions](docs/architecture/decisions.md), [PRD](docs/product/requirements.md) and the task's acceptance criteria. If they conflict, cite both passages and route the disputed decision to ChatGPT. Continue unaffected work.
- Do not change acceptance criteria, role instructions or domain thresholds to make a test pass. Distinguish proposed defaults from measured behavior.
- Default to offline synthetic fixtures. No keys, real telemetry, player identifiers, raw samples, local data or signed URLs in Git or prompts. Live runs require an assigned live task and credentials supplied outside Git.
- Send only the [handoff](docs/workflow/handoff.md), diff and sanitized evidence to the next role. Never claim a test passed without execution. No automatic merge or external publication.
- Use Vietnamese for team summaries, English for code identifiers. Role files are operating instructions. They do not connect providers or enforce permissions.

## Tự động hóa

- `tools/wwdm.py` là điểm vào tự động hóa chính thức duy nhất. Chạy từ root: `python3 tools/wwdm.py <task> {check,run,status,resume,apply}`. Cách dùng, checkpoint và phục hồi nằm ở [README](README.md#tự-động-hóa).
- `tools/wwdm002.py`, `tools/wwdm003.py` và `tools/wwdm004.py` là legacy. Không dùng cho công việc mới, không xóa.
- Task sau này phải mở rộng `tools/wwdm.py`, không tạo controller riêng cho từng task.
- `004 run` và `004 resume` có thể gọi PUBG API thật. Chỉ chạy khi chủ dự án yêu cầu.
- Agent do controller gọi không tự chạy controller, test hay lệnh ghi Git. Controller chạy test và commit tạm trong bản clone riêng. Chủ dự án thực hiện mọi thao tác Git trên repo chính.

Start at [task board](tasks/README.md). For implementation read [CLAUDE.md](CLAUDE.md). For QA read [GEMINI.md](GEMINI.md). For review read [review workflow](docs/workflow/review.md).
