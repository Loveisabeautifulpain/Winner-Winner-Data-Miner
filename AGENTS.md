# Winner Winner Data Miner · Shared operating rules

Read this file, your role file and the assigned task. Load only the contract sections linked by the task. The repo carries decisions across sessions. Chat history is optional.

| Owner | Authority |
|---|---|
| Product Owner | Scope, priorities, final acceptance and merge |
| ChatGPT | Business rules, competitor research, architecture, specifications and feedback consolidation |
| Claude Code | Assigned implementation, unit tests, build and operational notes |
| Gemini | Independent acceptance, integration and data quality tests |
| ChatGPT / Codex | Review the submitted diff against the task and evidence |

## Working agreement

- Work on one assigned task and branch at a time. Use `feat/TASK-NNN-topic` or `qa/TASK-NNN-topic`. Keep QA changes separate from the production diff.
- Respect [decisions](docs/architecture/decisions.md), [PRD](docs/product/requirements.md) and the task's acceptance criteria. If they conflict, cite both passages and route the disputed decision to ChatGPT. Continue unaffected work.
- Do not change acceptance criteria, role instructions or domain thresholds to make a test pass. Distinguish proposed defaults from measured behavior.
- Default to offline synthetic fixtures. No keys, real telemetry, player identifiers, raw samples, local data or signed URLs in Git or prompts. Live runs require an assigned live task and credentials supplied outside Git.
- Send only the [handoff](docs/workflow/handoff.md), diff and sanitized evidence to the next role. Never claim a test passed without execution. No automatic merge or external publication.
- Use Vietnamese for team summaries, English for code identifiers. Role files are operating instructions. They do not connect providers or enforce permissions.

Start at [task board](tasks/README.md). For implementation read [CLAUDE.md](CLAUDE.md). For QA read [GEMINI.md](GEMINI.md). For review read [review workflow](docs/workflow/review.md).
