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

## Outline of P1 (implemented; the detail is in the code, the tests and the README)

- **Requirement 5 (P1.1), Job brief:** optional `goal`, `plan_outline`, `role` and `now` on the Job dispatch, omitted
  when unset; the Worker prompt shows them (F1, F2).
- **Requirement 6 (P1.2), truncation:** adapters map `finish_reason` / `stop_reason`; a cut-off reply fails the attempt
  as `output_truncated` (F3). Amended by Req 9.1 to 9.3.
- **Requirement 7 (P1.3), one writer:** the Planner may mark one Job `final`; then the Summarizer is skipped (F4).
- **Requirement 8 (P1.4), Capability cards:** Workers advertise a description per Capability and the Planner sees it (F7).

## P2: core collaboration

P2 follows the P1 rerun (`docs/benchmarks/eval-baseline/das-p1.json`). As in P1, every new message, plan or record
field is optional and left out of the bytes when unset, so the wire-format baselines and stored Phase 7 records stay
byte-identical; every Job state change goes through the pure reducer (`das/manager/machine.py`) and the Lua scripts.

### Requirement 9: Output room, acceptance criteria and the reviewer

**User Story:** As a user, I want each Job to know when it is done and, when I ask for it, a second look at a result
before it is used, so that weak results are fixed or replaced instead of passed on.

#### Acceptance Criteria

1. THE sample `worker.yaml` and `manager.yaml` SHALL set `llm.max_output_tokens` to 4096 (the schema default), and
   `llm.max_output_tokens` SHALL be at most 65,536.
2. WHEN the previous attempt of a Job failed with `output_truncated`, THE re-dispatch SHALL carry
   `retry_after_truncation: true`, and THE Worker SHALL run that attempt with twice its `max_output_tokens`, at most
   65,536. The flag SHALL be absent from every other dispatch.
3. A truncated attempt that already ran with the doubled limit SHALL fail and retry like any other attempt.
4. A planned Job MAY carry `done_when`: 1 to 3 checks, each one line of 1 to 200 characters after trimming. A plan
   whose `done_when` breaks this SHALL fail the new `done_when` check of `das.plan.validate`, and the Planner SHALL be
   asked to correct it like any other failed check. A plan without `done_when` SHALL keep its bytes.
5. THE planning and replanning prompts SHALL ask for `done_when` on Jobs whose result can be checked, and the
   Job_Plan JSON schema SHALL describe it.
6. A Job dispatch SHALL carry the Job's `done_when` when it has one, and THE Worker prompt SHALL list the checks under
   "Done when".
7. THE review policy SHALL be `off`, `final` or `all`: `review.policy` in the Manager's config (default `off`), which a
   Request MAY override with an optional `review` field on `POST /v1/requests`. A Request with no `review` field SHALL
   store nothing new.
8. WHILE the effective policy is `all`, every Job SHALL be reviewed; WHILE it is `final`, the plan's final Job SHALL be
   reviewed, or every Job that no other Job depends on when the plan has no final Job; WHILE it is `off`, none.
9. WHEN a Job to be reviewed returns a Succeeded Job_Result and the Request is not in budget-stop mode, THE reducer
   SHALL store the result and its usage, keep the Job in its current state, persist a `review` marker for the attempt,
   and emit a `RunReview` effect. THE Job SHALL count as in flight until a verdict is applied.
10. THE review SHALL be one LLM call on the Manager, operation `review`, that sees only the Job's instruction, its
    `done_when` checks and the result, and SHALL reply with JSON `{"verdict": "pass" | "rework" | "fail",
    "feedback": string}`. A reply that is not valid, or a provider failure, SHALL count as verdict `error`.
11. A verdict SHALL be applied only while the marker of that attempt exists, and applying it SHALL remove the marker,
    so a duplicate verdict, or one for an older attempt, changes nothing.
12. Verdict `pass` or `error` SHALL make the Job Succeeded with the stored result. Verdict `rework` SHALL re-dispatch
    the Job once, as its next attempt, with the feedback in the dispatch (`review_feedback`), shown to the Worker. A
    `rework` verdict on a Job already reworked SHALL count as a pass, with a warning logged. Verdict `fail` SHALL make
    the Job Failed with reason `review_failed: <feedback>`, with no retry and no dead letter, so its dependents are
    Skipped and the existing replanning (Phase 6 Req 3) applies.
13. THE usage of every review call SHALL be stored as a Usage_Record with operation `review` and the Job's id and
    attempt, in the same write that applies the verdict and only when that write removes the marker; it SHALL count in
    the Request's Budget_Used, token totals and usage reports.
14. IN budget-stop mode no review SHALL start, and a Job waiting for a verdict SHALL become Succeeded with its stored
    result.
15. A new lease owner SHALL emit `RunReview` again for every persisted marker, and a marker whose timer comes due
    without a verdict SHALL do the same.
16. THE Manager SHALL count verdicts in `das_review_verdicts_total{verdict}`, verdict one of `pass`, `rework`, `fail`,
    `error`.

### Requirement 10: Triage

**User Story:** As a user, I want a simple question answered without a plan of several Jobs and a merge step.

#### Acceptance Criteria

1. WHILE `planner.triage` is true (the default), THE planning prompt SHALL tell the Planner that a request answerable
   in one step by one Worker (a factual question, a short explanation, a calculation, a small rewrite) may be answered
   with `{"mode": "single", "capability": "<advertised capability>"}` instead of a Job_Plan.
2. Such a reply SHALL become a plan of one Job, `answer`, whose instruction is the Request prompt, whose capability is
   the one named, and which is `final`, so no Summarizer runs. It is committed and run like any other plan.
3. A `single` reply that names a Capability that is not advertised, has other fields, or comes with a prompt longer
   than a Job instruction may be (8,000 characters) SHALL fail the new `triage` check and be corrected like any other
   planning failure. Replanning SHALL never accept a `single` reply.
4. WHILE `planner.triage` is false, THE planning prompt and the validation SHALL be exactly those of P1.

### Requirement 11: Typed handoffs

**User Story:** As a maintainer, I want a long Job result handed to the Jobs that depend on it as a summary they can
expand, so that their prompts stay small.

#### Acceptance Criteria

1. THE Worker prompt SHALL ask for a summary of at most 3 sentences between `<summary>` and `</summary>` at the end of
   a result longer than `worker.handoff_bytes`, except for a Structured_Job.
2. THE Worker SHALL move a final `<summary>` block out of the content into the optional Job_Result field `summary`
   (at most 1,000 characters), and leave `summary` out when there is no block. THE content SHALL be stored in full,
   as today.
3. A Job dispatch SHALL carry the summaries of its dependencies that have one in the optional
   `dependency_summaries`.
4. WHEN a dependency result is longer than `worker.handoff_bytes` (default 6,144 bytes, at least 1,024), THE Worker
   prompt SHALL show its summary, or else its first `handoff_bytes` bytes followed by a cut marker, plus a note giving
   its full size and how to read it.
5. WHEN a dependency result was shortened and the provider supports tools, THE Worker SHALL offer the tool
   `read_result(job_id, offset)`, which returns a page of the full text of a dependency of this dispatch and refuses
   any other Job_ID.
6. THE Summarizer and the replanning prompt SHALL be unchanged.

### Requirement 12: Measuring P2

#### Acceptance Criteria

1. `das eval-answers` SHALL accept `--review off|final|all`, sent as the Request's `review` field in DAS_Mode.
2. THE same 12 tasks SHALL be rerun in DAS_Mode with review `off`, `final` and `all` (`das-p2-off.json`,
   `das-p2-final.json`, `das-p2-all.json`), and all 41 tasks SHALL be run once with the best setting and once in
   Single_Mode, with a README comparison against P0 and P1.

### Requirement 13: Requirements checklist and reviewer context

**User Story:** As a user, I want every part of my question answered, and checked against today's date.

#### Acceptance Criteria

1. A Job_Plan MAY carry `requirements`: 1 to 8 one-line items (each at most 200 characters, non-blank) that the
   Planner extracts from the Request so that together they cover every part of it. A planned Job MAY carry `serves`:
   the 1-based numbers of the requirements its instruction serves, unique and in range. Both are left out when unset,
   and a plan without them keeps its bytes. A violation fails the new `requirements` check and is corrected like any
   other planning failure.
2. THE planning prompt SHALL ask for `requirements` and, on Jobs that are not final, for `serves`.
3. THE dispatch of a `final` Job SHALL carry the whole Request prompt as its goal (not cut at 4,096 characters; the
   prompt is already capped by `max_prompt_length`) and every requirement; the dispatch of any other Job SHALL carry
   only the requirements it serves. THE Worker prompt SHALL list them and ask that each one be covered. A dispatch
   with no requirements keeps its bytes.
4. THE review call SHALL also get the Request prompt, today's date (UTC) and, for a `final` Job, the requirements.
   A review of a `final` Job SHALL check that every requirement is covered and that dates and years in the result
   agree with today's date. THE reviewer SHALL still see no Worker conversation and no other Job result.

### Requirement 14: Direct answers from triage

_Superseded by Requirement 17: the `direct` reply no longer carries the answer; the Manager's answer call writes it._

**User Story:** As a user, I want a one-step question answered by the call that triaged it, without a second call.

#### Acceptance Criteria

1. WHILE `planner.triage` is true, THE Planner MAY reply `{"mode": "direct", "answer": "<the complete answer>"}` for
   a one-step request that needs no Worker Capability (no tools, no code). `{"mode": "single", ...}` stays for a
   one-step request that does.
2. A `direct` reply SHALL become the one-Job final plan of Req 10.2 (capability the least advertised one), and the
   answer SHALL be applied as the Succeeded result of attempt 1 of Job `answer` (worker `planner`, zero usage, no
   `job` Usage_Record) in the step that follows the plan's commit, so no Worker and no Summarizer runs. THE planning
   call's usage stays recorded as `plan` usage.
3. UNDER review policy `final` or `all` the direct answer SHALL be reviewed like any result; a `rework` verdict
   dispatches attempt 2 to a Worker with the feedback.
4. A `direct` reply with other fields, or an empty answer, SHALL fail the `triage` check. Replanning SHALL never accept
   it. WHEN the owner changes between the commit and that step, the Job SHALL be dispatched to a Worker as usual.

### Requirement 15: A fair Single_Mode baseline and the rerun

#### Acceptance Criteria

1. `das eval-answers --mode single` SHALL put today's date (UTC) in its system prompt, behind `--single-date` (on by
   default; `--no-single-date` gives the P0 prompt).
2. THE earlier Single_Mode reports SHALL stay as they are and be labelled "single, no date" in the README.
3. THE same endpoint, model and judge SHALL rerun the 12 tasks in DAS_Mode with review `final` (`das-fix-12.json`),
   all 41 tasks in DAS_Mode with review `final` (`das-fix-41.json`) and all 41 tasks in Single_Mode with the date
   (`single-date-41.json`), with a README comparison.

### Requirement 17: Easy routing

**User Story:** As a user, I want an easy request answered by one plain, answer-focused call, not by an answer squeezed
into a planning reply.

#### Acceptance Criteria

1. THE Planner's `direct` reply SHALL be `{"mode": "direct"}` only; a `direct` reply with any other field fails the
   `triage` check. It SHALL become a plan of one final Job, `answer`, marked `direct` (an optional PlannedJob field,
   left out when false), whose instruction is a fixed line, so a prompt of any allowed length can be routed this way.
   `{"mode": "single", ...}` stays for a one-step request that needs a Worker Capability.
2. A `direct` Job SHALL never be published to a Worker. WHEN it is Ready, THE Manager SHALL make one completion with an
   answer-focused system prompt (LLM operation `answer`), the Request prompt and today's date, and apply its reply as
   the Job's result (worker `manager`). A persisted `answer` marker SHALL make that call at most once per attempt:
   a reply is applied only while the marker exists, and a new lease owner, or the marker's timer, makes the call again.
3. THE call's usage SHALL be stored as a Usage_Record with operation `answer`, the Job's id and attempt, in the write
   that stores the result. A failed call SHALL be a failed attempt, retried like any other.
4. UNDER review `final` or `all` the answer SHALL be reviewed like any result; a `rework` verdict SHALL repeat the call
   as the next attempt, with the previous answer and the feedback.
5. WHEN `planner.triage_fast` is true (default true since Req 19.7), a Request whose prompt is shorter than 300 characters SHALL get
   the `direct` plan without a planning call.

### Requirement 18: A hard eval set

#### Acceptance Criteria

1. `tests/eval/gen_hard.py` SHALL write the inputs of about 24 tasks to `tests/eval/fixtures/` and the tasks to
   `tests/eval/hard.jsonl`, deterministically from a fixed seed, computing the ground truth that goes into
   `must_include` and the rubric. Kinds, about 6 each: `long` (one 60 to 150 KB input, questions answered in far-apart
   places), `fanout` (10 to 20 independent parts, each scored), `compute` (exact numbers over provided data) and
   `synth` (a long input and one cross-cutting deliverable). No task needs the web.
2. A prompt MAY reference a file next to the dataset with `{file:<relative path>}`; `das eval-answers` SHALL inline it
   in the prompt sent in both modes, so both get the same input. A path outside the dataset's directory is a dataset
   error. The Judge SHALL get the prompt with the placeholders, not the inlined files.
3. THE dataset SHALL accept the new kinds and up to 20 rubric checks, and the report SHALL break scores down by kind.
4. WHERE the sandbox runs on the eval host, the eval stack SHALL add a Code_Worker (`code-execution`) and enable the
   calculator tool.
5. WITH review `final`, on the same endpoint, model and judge, THE old 41 tasks SHALL be rerun in DAS_Mode (also once
   with `planner.triage_fast` on), and the hard set in DAS_Mode and in Single_Mode with the date. A prompt over the
   model's context SHALL be recorded as a failure with its error, not skipped. Reports and a README go to
   `docs/benchmarks/eval-hard/`.

### Requirement 19: Long inputs reach every step

**User Story:** As a user who sends a long document, I want every step that judges or works on it to be able to read
all of it, and I do not want to pay for reading it twice just to route the request.

#### Acceptance Criteria

1. THE reviewer SHALL get the whole Request prompt as context whenever it is at most `review.max_request_chars`
   characters (default 400,000, matching the largest `limits.max_prompt_length` the eval stack uses). `RESULT_LIMIT`
   SHALL cut only the result under review. WHEN the prompt is longer, THE review prompt SHALL show its first
   `review.max_request_chars` characters, say that it was cut, where, and how long the whole is, and tell the reviewer
   not to fail or rework a claim only because it relies on the part it cannot see.
2. THE Job brief SHALL carry the whole prompt as the goal when it is at most `brief.full_goal_chars` characters
   (default 32,000), for every Job; a longer prompt SHALL be cut at that length, and the dispatch SHALL then also carry
   the whole prompt in an optional field `request_text` (left out otherwise). The final Job SHALL keep the whole prompt
   as its goal.
3. WHEN a dispatch carries `request_text` and the Worker's provider can call tools, THE Worker SHALL offer the Job a
   `read_request(offset, length)` tool that returns that part of this Job's own Request and where the next part
   starts; it SHALL never read another Request. THE brief SHALL say how long the request is, how much the goal shows,
   and that the tool exists (or, without tools, that only the shown part is available).
4. WHEN `planner.triage_excerpt` is true (default false since Req 19.7) and triage is on, THE first planning call for a prompt longer
   than 12,000 characters SHALL show the Planner only its first and last 4,000 characters, the total length and a note
   that the middle is omitted. A `direct` answer, a `single` Job and every planned Job SHALL still get the whole prompt
   (as Req 17.2, 19.2 and 19.3 give it). A replan SHALL keep the whole prompt.
5. THE hard set (Req 18) SHALL be rerun in DAS_Mode with review `final`, and the old 41 tasks in DAS_Mode with
   `planner.triage_fast` on, on the same endpoint, model and judge, and the results SHALL be added to
   `docs/benchmarks/eval-hard/` beside the earlier runs, with a recommendation on the default of `triage_fast`.
6. WHEN a Job is offered `run_python` and its dispatch carries `request_text` or a goal, THE sandboxed code SHALL be
   able to read that text (the whole request, or the goal when it is the whole request) as the read-only file
   `/scratch/request.txt`, sent on standard input with the code: nothing SHALL be mounted, nothing written on the host,
   and the container command SHALL be the one without it (Phase 6 Req 6.4, 6.5 still hold). THE brief and the tool's
   description SHALL name the file. A text over 4 MiB SHALL be refused as a tool error.
7. BASED on the Req 19.5 runs, `planner.triage_fast` SHALL default to true and `planner.triage_excerpt` to false. THE
   compute, synth and long tasks of the hard set SHALL be rerun with review `final` on the same endpoint, model and
   judge, and the results added to `docs/benchmarks/eval-hard/` and the README.

## Requirement 20 (P3): what the numbers justify

The P3 outline was wave checkpoints, Worker escalation, MCP tool servers and plan stability (F9). After Req 19 the hard
set scores 0.945 in DAS_Mode against 0.900 for one completion (`docs/benchmarks/eval-hard/`). One failure is left that
P3 addresses: `compute-loan`, triaged as one Job on the calculator, ended `tool_rounds_exceeded` in all three attempts
while a Code_Worker was idle. Nothing in the runs points at wave checkpoints, MCP tool servers or plan stability, so
they are not specified.

**User Story:** As a user, I want a Job that ran out of tool rounds to be redone where it can finish, not repeated.

#### Acceptance Criteria

1. WHEN the Manager replans (Phase 6 Req 3.2) and a failed Job's last error is `tool_rounds_exceeded`, THE replan
   prompt SHALL say that the Job needed more tool calls than a Job is allowed, and SHALL tell the Planner to give its
   work to a Job that requires `code-execution` when that Capability is advertised, and to split it into smaller Jobs
   otherwise. Without such a failure the replan prompt SHALL be unchanged. `limits.max_replans` keeps its default 0.
2. THE hard set's eval stack SHALL accept `EVAL_MAX_REPLANS` (default 0) for `limits.max_replans`, and the `compute`
   tasks SHALL be rerun with it at 1 on the same endpoint, model and judge, the result added to
   `docs/benchmarks/eval-hard/`.
