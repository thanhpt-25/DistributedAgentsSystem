# Requirements Document: DAS Phase 8, Agents That Work Together

## Introduction

Phases 1 to 7 built a durable platform, but the way agents cooperate has barely changed since Phase 1: the Planner
plans once, each Job is one completion that sees only its instruction and its dependencies' text, and a Summarizer
merges the results. Nothing measures whether the final answer is any good, so no change to collaboration can be judged.
The plan is the Claude Doc "DAS: Improvement Plan for Agent Collaboration" (findings F1 to F10, items P0 to P3).

Phase 8 starts by measuring (P0, specified here in detail). P1 to P3 are outlined at the end and get detailed
requirements only once the P0 baseline exists: each of them is kept only if it raises answer quality on the P0 eval or
cuts tokens without lowering it.

P0 adds tooling and data only. No message, Redis key, Lua script, configuration field or Gateway route changes, and the
wire-format baselines stay byte-identical.

## Glossary

- **Eval_Task**: one line of the answer eval set: a prompt, the Capabilities offered, a Rubric and optional string checks.
- **Rubric**: 1 to 8 checks, each a sentence a grader can answer from the answer alone, with a positive weight.
- **Judge**: an LLM call that grades one answer against its Rubric and returns JSON.
- **Task_Score**: the weighted mean of the Judge's check scores and the string checks, from 0 to 1.
- **DAS_Mode**: each prompt is submitted as a Request to a running Gateway and graded on its Final_Result.
- **Single_Mode**: each prompt is sent as one completion to the configured provider, with no DAS involved.
- **Answer_Report**: the JSON report of one `das eval-answers` run.

## Requirements

### Requirement 1: The answer eval set

**User Story:** As a maintainer, I want a checked-in set of tasks with rubrics, so that answer quality can be measured
the same way before and after a change.

#### Acceptance Criteria

1. THE repository SHALL hold `tests/eval/answers.jsonl`, 30 to 50 Eval_Tasks, as JSON Lines.
2. Each Eval_Task SHALL have `id` (unique, `[a-z0-9-]{1,64}`), `kind` (`simple`, `multi`, `analysis` or `time`),
   `prompt`, `capabilities` (a non-empty list of Capability names) and `rubric` (1 to 8 checks, each `{"id", "check",
   "weight"}` with a unique id and a weight above 0 and at most 10). `must_include` and `must_not_include` (lists of
   non-empty strings) are optional. Any other field SHALL be refused.
3. THE set SHALL mix about 10 `simple` controls that need one Job, about 15 `multi` tasks with several parts, about 10
   `analysis` tasks with checkable facts and about 5 `time` tasks that need today's date. No task SHALL need live web
   access.
4. In a check, `must_include` or `must_not_include`, the placeholders `{today}` (ISO date) and `{year}` SHALL be
   replaced with the date of the run, so time-aware tasks are graded against the real date.
5. A dataset that cannot be used SHALL be refused before any Request or LLM call, naming the 1-based line and the
   problem.

### Requirement 2: `das eval-answers`

**User Story:** As a maintainer, I want one command that runs the eval set and reports quality, cost and speed.

#### Acceptance Criteria

1. `das eval-answers --config FILE --dataset FILE --mode das|single` SHALL run the Eval_Tasks one after another
   (`--only ID`, repeatable, selects a subset) and print the Answer_Report as JSON on stdout; logs go to stderr.
2. In DAS_Mode it SHALL submit each prompt to `--gateway URL` with the API key from `--key` or `DAS_EVAL_KEY`, poll the
   Request until it is terminal or `--timeout` seconds pass, and take the answer from `final_result.summary`. The key
   SHALL never be printed.
3. In Single_Mode it SHALL send each prompt as the only user message, with no system prompt, to the LLMProvider built
   from `--config`.
4. THE Judge SHALL be the LLMProvider built from `--config`. Its prompt SHALL carry the task, the Rubric (placeholders
   replaced), today's date and the answer, and SHALL ask for JSON. The reply SHALL be validated against a JSON Schema
   (a score from 0 to 1 and a reason per check); a reply that does not validate or misses a check id SHALL be asked
   for once more, and then counted as a judge failure.
5. A string in `must_include` SHALL pass when the answer contains it, and one in `must_not_include` when it does not,
   both ignoring case. Each string check SHALL count as a check of weight 1 scored 0 or 1.
6. THE Task_Score SHALL be `sum(weight * score) / sum(weight)` over the Rubric checks and the string checks. A task with
   no answer (the Request failed, timed out or could not be submitted, or the completion failed) SHALL score 0 without
   calling the Judge. A judge failure SHALL leave the task without a score.
7. For each task the report SHALL give `id`, `kind`, `status`, `score`, each check's score and reason, the failed
   string checks, `tokens` (input, output, total), `llm_calls`, `latency_ms`, the Judge's own tokens and any error. In
   DAS_Mode, tokens SHALL come from the Request's `token_usage.total`, and `llm_calls` SHALL be the planning calls
   (1 plus `replans`), the dispatched Job attempts and the summarize call: a lower bound, since planner retries,
   tool turns and schema corrections are not visible in the Request view.
8. THE report's `totals` SHALL give the mode, the task count, the graded count, judge failures, answer failures,
   `mean_score` over graded tasks, `mean_score` by kind, p50 and p95 `latency_ms`, `total_tokens`, `mean_tokens`,
   `mean_llm_calls` and the Judge's total tokens.
9. THE exit code SHALL be 0 when `mean_score` reaches `--min-score` (default 0), 1 when it falls short or nothing
   could be graded, 2 for a dataset, option, key or configuration that cannot be used, and 4 when the Gateway cannot be
   reached before the first task.

### Requirement 3: The baseline

**User Story:** As a maintainer, I want today's DAS and a single completion compared on the same tasks and model.

#### Acceptance Criteria

1. THE baseline SHALL run a subset of at least 10 Eval_Tasks covering every kind, in DAS_Mode and Single_Mode, on the
   same model, with that model as the Judge.
2. THE reports and a short README of the numbers and their limits SHALL be published under
   `docs/benchmarks/eval-baseline/`.

### Requirement 4: Testing

#### Acceptance Criteria

1. Parsing the dataset, building the Judge prompt, checking the Judge reply, scoring, reading the Request view and
   summarizing SHALL be pure functions with unit tests; scoring and summarizing SHALL have property tests.
2. THE command SHALL be tested in-process with a FakeAdapter and a fake Gateway (`httpx.MockTransport`).
3. A unit test SHALL check that the checked-in eval set parses and meets the mix of Req 1.1 and 1.3.
4. THE README SHALL document the command, and a drift test SHALL check that its examples parse.

## Outline of P1 to P3 (detailed requirements follow the P0 baseline)

- **Requirement 5 (P1.1), Job brief:** optional `goal`, `plan_outline`, `role` and `now` on the Job dispatch, omitted
  when unset; the Worker prompt shows them (F1, F2).
- **Requirement 6 (P1.2), truncation:** adapters map `finish_reason` / `stop_reason`; a cut-off reply fails the attempt
  as `output_truncated` (F3).
- **Requirement 7 (P1.3), one writer:** the Planner may mark one Job `final`; then the Summarizer is skipped (F4).
- **Requirement 8 (P1.4), Capability cards:** Workers advertise a description per Capability and the Planner sees it (F7).
- **Requirement 9 (P2.1, P2.2), reviewer and acceptance criteria:** a clean-context `review` Capability grades a result
  against the Job's `done_when`; pass, rework once, or fail into replan (F5).
- **Requirement 10 (P2.3), triage:** the Planner may answer `{"mode": "single"}` and the Request runs as one Job (F8).
- **Requirement 11 (P2.4), typed handoffs:** results carry a short summary; dependents get the full text by id (F6).
- **Requirement 12 (P3):** wave checkpoints, Worker escalation, MCP tool servers, plan stability (F9).
