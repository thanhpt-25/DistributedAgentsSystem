# Implementation Plan: DAS Phase 8, Agents That Work Together

Each task cites the requirements it implements. A test is written first and seen failing. P1 to P3 are listed so the
order is visible; they are planned in detail after task 4.

## Tasks

- [x] 1. The answer eval set (P0.1)
  - [x] 1.1 `das/eval/answers.py`: `parse_task`, `load_tasks`, `render`, with unit tests (Req 1.2, 1.4, 1.5, 4.1)
  - [x] 1.2 `tests/eval/answers.jsonl` (about 40 tasks) and a test that it parses and has the mix (Req 1.1, 1.3, 4.3)
- [x] 2. `das eval-answers` (P0.2)
  - [x] 2.1 Judge prompt, `JUDGE_SCHEMA`, `read_verdict`; `string_failures`, `score_task`; property tests (Req 2.4 to 2.6, 4.1)
  - [x] 2.2 `from_request_view`, `summarize` and the report (Req 2.7, 2.8)
  - [x] 2.3 `das/eval/answers_run.py`: DAS_Mode and Single_Mode runners, the Judge with one re-ask (Req 2.1 to 2.4)
  - [x] 2.4 `eval-answers` in the CLI, exit codes, in-process tests with FakeAdapter and MockTransport (Req 2.1, 2.9, 4.2)
  - [x] 2.5 README section and drift test (Req 4.4)
- [x] 3. Baseline (P0.3)
  - [x] 3.1 Run a 12-task subset in both modes on a hosted model; publish `docs/benchmarks/eval-baseline/` (Req 3)
  - [ ] 3.2 Optional: repeat on the local Gemma stack (the plan's risk note: a single local model mostly measures queueing)
- [x] 4. Checkpoint: ruff, mypy, lint-imports, the unit, property and contract suites
- [x] 5. P1 quick wins: Job brief, truncation, one writer, Capability cards (Req 5 to 8)
  - [x] 5.1 Job brief (`goal`, `plan_outline`, `role`, `now`) and today's date for the Planner and Summarizer (Req 5)
  - [x] 5.2 Truncation: adapters map the stop reason, `output_truncated`, `das_job_truncated_total` (Req 6)
  - [x] 5.3 One writer: `final` on one sink Job skips the Summarizer (Req 7)
  - [x] 5.4 Capability cards: `worker.capability_descriptions`, stored in the Agent_Registry (Req 8)
  - [x] 5.5 Rerun the baseline in DAS mode: `docs/benchmarks/eval-baseline/das-p1.json`
- [ ] 6. P2 core collaboration: reviewer and acceptance criteria, triage, typed handoffs (Req 9 to 11)
- [ ] 7. P3 adaptive orchestration, only if P2's numbers justify it (Req 12)
