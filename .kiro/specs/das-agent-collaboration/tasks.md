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
- [x] 6. P2 core collaboration (Req 9 to 12)
  - [x] 6.1 Output room: sample configs at 4096, a truncated attempt's retry runs with twice the limit (Req 9.1 to 9.3)
  - [x] 6.2 Acceptance criteria: `done_when` on planned Jobs, validated, in the prompt and the dispatch (Req 9.4 to 9.6)
  - [x] 6.3 Triage: `{"mode": "single"}` becomes a one-Job final plan, `planner.triage` (Req 10)
  - [x] 6.4 Reviewer: policy, the `review` marker and verdicts in the reducer, the review call, usage, metric (Req 9.7 to 9.16)
  - [x] 6.5 Typed handoffs: `summary`, `dependency_summaries`, `handoff_bytes`, `read_result` (Req 11)
  - [x] 6.6 Checkpoint: ruff, mypy, lint-imports, the unit, property and contract suites
  - [x] 6.7 Rerun: 12 tasks with review off, final, all; 41 tasks with the best setting and in Single_Mode (Req 12)
- [x] 7. Fixes for the P2 losses (Req 13 to 15)
  - [x] 7.1 Requirements checklist: `requirements` and `serves` in the plan, validated, in the brief (Req 13.1 to 13.3)
  - [x] 7.2 Reviewer context: the request, today's date, the requirements of a final Job (Req 13.4)
  - [x] 7.3 Direct answers: `{"mode": "direct"}` applied as the result of the one Job (Req 14)
  - [x] 7.4 `--single-date` for Single_Mode (Req 15.1)
  - [x] 7.5 Checkpoint: ruff, mypy, lint-imports, the unit, property and contract suites
  - [x] 7.6 Rerun: `das-fix-12.json`, `das-fix-41.json`, `single-date-41.json`, README (Req 15.2, 15.3)
- [x] 8. Easy routing and a hard eval set (Req 17, 18)
  - [x] 8.1 `direct` without an answer: a `direct` Job, the `answer` marker, `RunAnswer`, the answer call (Req 17.1 to 17.4)
  - [x] 8.2 `planner.triage_fast` (Req 17.5)
  - [x] 8.3 `gen_hard.py`, the fixtures and `hard.jsonl` (Req 18.1)
  - [x] 8.4 `{file:...}` inlining, the new kinds and up to 20 checks (Req 18.2, 18.3)
  - [x] 8.5 The eval stack: a Code_Worker and the calculator (Req 18.4)
  - [x] 8.6 Checkpoint: ruff, mypy, lint-imports, the unit, property and contract suites
  - [x] 8.7 Reruns and `docs/benchmarks/eval-hard/` (Req 18.5)
- [x] 9. Long inputs reach every step (Req 19)
  - [x] 9.1 The reviewer gets the whole request up to `review.max_request_chars`, and is told when it is cut (Req 19.1)
  - [x] 9.2 `brief.full_goal_chars`, `request_text` and the Worker's `read_request` tool (Req 19.2, 19.3)
  - [x] 9.3 `planner.triage_excerpt`: the first planning call sees the start and the end of a long prompt (Req 19.4)
  - [x] 9.4 Checkpoint: ruff, mypy, lint-imports, the unit, property and contract suites
  - [x] 9.5 Reruns, the README and the `triage_fast` recommendation (Req 19.5)
  - [x] 9.6 `run_python` reads the request as `/scratch/request.txt` (Req 19.6)
  - [x] 9.7 Defaults: `triage_fast` on, `triage_excerpt` off; rerun compute, synth and long (Req 19.7)
- [-] 10. P3 adaptive orchestration, only if the numbers justify it (Req 20)
  - [x] 10.1 Decision: only Worker escalation is justified (Req 20)
  - [x] 10.2 The replan prompt's `tool_rounds_exceeded` rule, `escalation_rule` (Req 20.1)
  - [x] 10.3 `EVAL_MAX_REPLANS` in `docker-compose.hard.yml` (Req 20.2)
  - [x] 10.4 Checkpoint: ruff, mypy, lint-imports, the unit, property and contract suites
  - [ ] 10.5 Rerun the `compute` tasks with `EVAL_MAX_REPLANS=1`, `docs/benchmarks/eval-hard/` (Req 20.2)
