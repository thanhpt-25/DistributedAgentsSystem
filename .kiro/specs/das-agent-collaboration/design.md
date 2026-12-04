# Design Document: DAS Phase 8, Agents That Work Together

Requirement numbers refer to `requirements.md` in this folder. This document covers P0 and P2 (Req 9 to 12); P1 is
documented in the code and tests, P3 gets its design only if P2 justifies it.

## Overview

```text
tests/eval/answers.jsonl ─▶ das eval-answers --mode das    ─▶ Gateway: POST /v1/requests, poll GET /v1/requests/{id}
                         │                                    answer = final_result.summary
                         └▶ das eval-answers --mode single ─▶ LLMProvider.complete(prompt)        (one call)
                                       │
                                       ▼
                              Judge: LLMProvider.complete(judge prompt) ─▶ JSON, schema-checked, one re-ask
                                       ▼
                              score (pure) ─▶ summarize (pure) ─▶ Answer_Report on stdout
```

New modules, both in the existing `das/eval/` package next to `eval-plans`:

- `das/eval/answers.py`, pure: `EvalTask`, `Check`, `parse_task`, `load_tasks`, `render` (placeholders, Req 1.4),
  `judge_messages`, `JUDGE_SCHEMA`, `read_verdict`, `string_failures`, `score_task`, `from_request_view`,
  `TaskResult`, `summarize`, `AnswerReport`.
- `das/eval/answers_run.py`, the I/O shell: `run_das` (httpx against the Gateway, `Clock` for polling and latency),
  `run_single` and `judge` (LLMProvider).
- `das/eval/command.py` gains `eval_answers_main`; `das/cli.py` registers `eval-answers`.

No new dependency: `httpx` and `jsonschema` (through `das.structured`) are already pinned. The import-linter contract is
untouched: `das.eval` is not a Manager or Worker package.

## Dataset (Req 1)

```json
{"id": "multi-raft-review", "kind": "multi", "prompt": "...", "capabilities": ["research", "code-review"],
 "rubric": [{"id": "raft", "check": "Recommends Raft for a small team and says why", "weight": 2}],
 "must_include": ["Lock"], "must_not_include": ["2023"]}
```

`parse_task` mirrors `das.eval.plans.parse_case`: unknown fields, bad types, empty prompts, duplicate check ids and
weights outside (0, 10] raise `DatasetError(line, reason)`. `load_tasks` also refuses duplicate task ids and an empty
file. Placeholders are left in the parsed task; `render(task, today)` substitutes them for one run, so the dataset
stays the same file every day.

## Judge (Req 2.4)

System prompt: an impartial grader, use only the answer, today's date given, score each check 0 to 1 (partial credit
allowed), reply with JSON only. User message: the task prompt, the rendered checks as `- <id>: <check>` lines, and the
answer between markers, truncated to 24,000 characters (a note says so). `JUDGE_SCHEMA` is

```json
{"type": "object", "required": ["checks"],
 "properties": {"checks": {"type": "array", "items": {"type": "object", "required": ["id", "score"],
   "properties": {"id": {"type": "string"}, "score": {"type": "number", "minimum": 0, "maximum": 1},
                  "reason": {"type": "string"}}}}}}
```

`read_verdict(text, checks)` runs `das.structured.parse_and_validate`, then requires every check id (extra ids are
ignored, the first of a repeated id wins) and returns `{id: (score, reason)}` or an error string. The runner re-asks
once with the error appended, then records a judge failure.

## Scoring (Req 2.5, 2.6)

`string_failures(answer, must_include, must_not_include)` returns the failed strings, case-insensitive. `score_task`
computes `sum(w*s)/sum(w)` over rubric checks plus one weight-1 check per string. It is total: weights are positive,
so the denominator is never 0, and the result is in [0, 1] (property-tested).

## Reading a Request (Req 2.2, 2.7)

`from_request_view(body)` takes the JSON of `GET /v1/requests/{id}` and returns the answer (or `None`), tokens,
`llm_calls` and status: the answer is `final_result.summary` for a `Completed` Request with a non-empty summary;
`llm_calls = 1 + replans + count(transitions to Dispatched) + (1 if summarizer_usage.total_tokens > 0)`. It never
raises on a partial body: missing pieces count as 0.

## Runner (Req 2.1 to 2.3, 2.9)

Tasks run sequentially so latency is not inflated by queueing behind each other. DAS_Mode first probes
`GET /healthz`; a connection error there is exit 4, a 401/403 on a submit is exit 2. Per task, a submit or poll
failure is recorded as the task's `error` and status, and the run goes on. Polls are every `--poll-interval` seconds
(default 2) through `Clock.sleep`; latency is `Clock.monotonic` from submit to the terminal poll, so it is accurate to
one poll interval. Single_Mode latency is the completion's wall time.

## Report (Req 2.7, 2.8)

Per task: `id, kind, status, score, checks[{id, weight, score, reason}], string_failures, tokens{input, output,
total}, llm_calls, latency_ms, judge_tokens, error`. Totals as Req 2.8; percentiles use nearest-rank on the tasks that
produced an answer. `mean_score` is `null` when nothing was graded, and the exit code is then 1.

## Testing (Req 4)

`tests/unit/test_eval_answers.py` (parsing, render, judge reply, scoring, request view, summarize),
`tests/property/test_eval_answers_props.py` (score bounds, summarize means), `tests/unit/test_cli_eval_answers.py`
(both modes with FakeAdapter and `httpx.MockTransport`, exit codes, the checked-in set), and a README drift test.

## P2 overview (Req 9 to 12)

```text
Planner ──▶ {"mode":"single", "capability":c}  ─▶ plan of one final Job "answer" (Req 10)
        └─▶ Job_Plan, Jobs may carry done_when (Req 9.4)
                     │
Manager reducer ─▶ PublishDispatch (+ done_when, review_feedback, dependency_summaries, retry_after_truncation)
                     │
Worker ─▶ prompt: brief, "Done when", rework feedback, dependencies (long ones as summary + read_result) ─▶ result
                     │                                                         (+ summary, Req 11.2)
Manager reducer: Succeeded result of a reviewed Job ─▶ marker review:{job}:{n} + RunReview (Req 9.9)
Driver: RunReview ─▶ Reviewer (one LLM call, operation review) ─▶ ReviewVerdict event ─▶ reducer (Req 9.10 to 9.13)
```

## Output room (Req 9.1 to 9.3)

`LLMConfig.max_output_tokens` gets `le=MAX_OUTPUT_TOKENS` (65,536). `OUTPUT_TRUNCATED` moves to `das.models.results`
(the executor re-exports it) so the reducer can read it: `_dispatch_effect` sets
`PublishDispatch.retry_after_truncation` when the Job record's `reason` starts with it. `reason` keeps the previous
attempt's error until the next result, and a Replay or a rework clears it, so only the retry of a truncated attempt
carries the flag. `LLMProvider.complete` and `complete_with_tools` take an optional `max_output_tokens`, applied to the
call's `ModelParams`; the executor passes `min(2 * own, MAX_OUTPUT_TOKENS)` for a flagged dispatch, through the tool
loop too, and names the limit it used in the `output_truncated` error.

## Acceptance criteria (Req 9.4 to 9.6)

`PlannedJob.done_when: list[str] | None`, dropped from the bytes when `None`, like `final`. The model only carries it;
`das.plan.validate` checks it (`CheckFailure.DONE_WHEN`: 1 to 3 items, each a string of one line, 1 to 200 characters
after trimming) next to the `output_schema` checks. `PLAN_JSON_SCHEMA` gains `done_when` (array of strings,
`maxItems` 3) and `job_definition` includes it, so a replan shows the Planner the checks to copy; the replan check
"kept exactly" (`_shape` in `das/plan/replan.py`) compares instruction, capabilities, dependencies and schema only.
`JobDispatchPayload.done_when` (optional) is copied from the planned Job by `_dispatch_effect`; `build_user_message`
puts a "Done when:" list after the instruction.

## Reviewer (Req 9.7 to 9.16)

**Policy.** `ReviewConfig.policy` (`review.policy`, `off | final | all`, default `off`) reaches the reducer as
`MachineConfig.review`. The Gateway's `POST /v1/requests` accepts an optional `review` with the same values
(anything else is a 400 `invalid_request` naming `review`); `ClientCreate.review` is ARGV[16] of
`create_request.lua`, stored as the hash field `review` only when given. `StoredRequest.review` and
`RequestSnapshot.review` are `None` when absent; the effective policy is `snapshot.review or config.review`.
`reviewed_jobs(plan, policy)` (pure, `das/manager/review.py`) returns the Job_IDs to review: all, none, or the final
Job (else the sinks).

**State.** No new Job state: the marker is a persisted timer `review:{job}:{attempt}` (the reducer's existing
bookkeeping, like `retry` and `publish`), due `review_retry_delay` (30 s) after the result. While it exists the Job is
Ready or Dispatched with its result stored, so it is not settled, it is not in flight for `resume` re-dispatch
(`_in_flight` checks the result), and the Request cannot finish. `JobRecord.review_feedback` (optional) records the
rework feedback; it is the "already reworked" mark.

| Event | Condition | Decision |
|---|---|---|
| `JobResultReceived` Succeeded | Job reviewed, no budget stop | store result and `job` usage, keep state, set `worker_id`, add marker, emit `RunReview` |
| `ReviewVerdict` | no marker for `(job, attempt)` | nothing (duplicate or stale) |
| `ReviewVerdict` pass / error | marker | remove marker, `review` usage, Job Succeeded |
| `ReviewVerdict` rework | marker, no `review_feedback`, no budget stop | remove marker, usage, `review_feedback` set, `reason` cleared, Ready at attempt + 1 and dispatched |
| `ReviewVerdict` rework | marker, already reworked or budget stop | as pass, plus a warning |
| `ReviewVerdict` fail | marker | remove marker, usage, Job Failed `review_failed: <feedback>`, no retry, no dead letter |
| `TimerFired` review | marker | re-arm the marker, emit `RunReview` again |
| budget stop (`_settle_budget_stop`) | marker | remove it, Job Succeeded |

`resume` emits `RunReview` for each marker. The driver keeps the reviews it is running in a set, so a marker that
comes due during a long review call does not start a second one; a duplicate verdict is discarded by the reducer
anyway.

**Usage, exactly once.** `UsageRecord.operation` gains `review` (also the `operation` label of the LLM metrics).
`apply_transition` accepts a `review` Usage_Record only when the batch removes the marker
`review:{job}:{attempt}`, and the Lua script appends it only when its `ZREM` of that member returned 1: the same
first-wins rule that ties a `job` Usage_Record to its result's `HSETNX`. `apply_decision` models it. Budget_Used,
token totals, the tenant rollup and the usage report read Usage_Records, so they include review usage with no other
change.

**The call.** `das/manager/reviewer.py`: `build_review_prompt(instruction, done_when, content)` and
`read_verdict(text)` are pure; `Reviewer.review(...)` makes one `complete(..., operation="review")` call on the
Manager's LLMProvider and returns `(verdict, feedback, UsageRecord | None)`. The reply is checked with
`das.structured.parse_and_validate` against `{"verdict": enum, "feedback": string}`; an invalid reply is `error` with
its usage kept, a provider failure is `error` with no usage. The result shown is cut at 24,000 characters (a note
says so). `ManagerMetrics.review_verdict(verdict)` counts `das_review_verdicts_total`.

## Triage (Req 10)

`PlannerConfig.triage` (from `planner.triage`, default true). `build_planning_prompt(..., triage=True)` adds one rule
paragraph. `Planner.plan` passes `das.plan.triage.single_plan` to `_converse`: when the reply is a JSON object with a
`mode` key, it returns the one-Job plan or a `CheckFailure.TRIAGE` issue (wrong mode, extra keys, a Capability that is
not advertised, a prompt over `MAX_INSTRUCTION_LENGTH`); any other reply goes to `validate_plan_text` as before.
`replan` passes nothing, so a `single` reply fails validation there.

## Typed handoffs (Req 11)

`JobResultPayload.summary` and `JobDispatchPayload.dependency_summaries` are optional and dropped when unset.
`WorkerConfig.handoff_bytes` (default 6,144, 1,024 to 1,048,576). Pure helpers in `das/worker/handoff.py`:
`split_summary(text)` (the last `<summary>…</summary>` at the end of the text, cut to 1,000 characters),
`render_dependency(dep_id, content, summary, limit, can_read)`, and `read_result_tool(dependency_results)`, a `Tool`
whose runner returns `content[offset:offset + PAGE]` with a "next offset" note, and a `ToolError` for an unknown id.
`build_user_message(job, handoff_bytes, can_read)` uses them. The executor builds a per-dispatch `ToolLoop` with the
Job's own tools plus `read_result` only when a dependency was shortened and `provider.supports_tools`. The reducer's
`_dispatch_effect` copies the summaries of the dependency results it already reads.

## Measuring (Req 12)

`das eval-answers --review` adds `"review"` to the submit body. Reruns use the stack and endpoint of P0 and P1.

## Testing (P2)

Unit tests per item (`test_output_room.py`, `test_done_when.py`, `test_triage.py`, `test_reviewer.py`,
`test_handoffs.py`), property tests for the reviewer states (`tests/property/test_review_machine_props.py`: at most one
rework per Job, duplicate verdicts change nothing, review usage counted exactly once and in the budget) and for
`split_summary` / the dependency rendering bounds. The contract baseline is regenerated; the codec corpus stays.

## Requirements checklist (Req 13.1 to 13.3)

`JobPlan.requirements: list[str] | None` and `PlannedJob.serves: list[int] | None`, dropped when unset. The plan
validator adds `CheckFailure.REQUIREMENTS` (count 1 to 8, each 1 to 200 characters, `serves` unique, in range, and
only when there are requirements). `job_brief(prompt, plan, role, now, job_id)` gives a final Job the whole prompt and
every requirement, any other Job its served ones (`None` when there are none). `JobDispatchPayload.requirements` is
optional; `build_brief` lists them under "Cover each of these requirements". The plan validator's issue is
`CheckFailure.REQUIREMENTS`.

## Reviewer context (Req 13.4)

`RunReview` is unchanged: the driver builds a `ReviewContext(request, today, requirements)` at call time from the stored
Request and its clock, like the Job brief (requirements only for a final Job). `build_review_prompt(..., context)` adds
the date with the rule that dates must agree with it, the Request (cut at `RESULT_LIMIT`), and the checklist with the
rule that a missing item is `rework`. Without a context the prompt is that of P2. No other Job result is shown.

## Direct answers (Req 14)

`das.plan.triage.single_plan` also reads `{"mode": "direct", "answer": ...}` and returns a `Triaged(plan, answer)`.
`PlanAccepted.direct_answer` carries it; the driver steps `PlanCommitted(direct_answer)` after a successful commit
(not after `INVALID_STATE`, so a takeover dispatches the Job). The reducer's `_on_direct` applies a `Succeeded`
`JobResultPayload` (worker `planner`, zero usage) to the Waiting Job: Succeeded at attempt 1, or Ready with the review
marker when the policy reviews it. No `job` Usage_Record is written. The final-Job path then finishes without a
Summarizer call.

## Fair baseline (Req 15)

`single_answerer(..., today)` adds "Today's date is YYYY-MM-DD (UTC)." to its system prompt; `--single-date` is a
`BooleanOptionalAction`, default true.

## Easy routing (Req 17)

`{"mode": "direct"}` becomes `JobPlan(jobs=[PlannedJob(job_id="answer", instruction=DIRECT_INSTRUCTION,
capabilities=[min(advertised)], final=True, direct=True)])`. In the reducer, `_Work.try_dispatch` of a `direct` Job adds
the timer marker `answer:<job>:<attempt>` and emits `RunAnswer(job_id, attempt, feedback, previous)` instead of a
dispatch; `resume` and a due `answer` timer emit it again. The driver runs `Answerer.answer(prompt, today, feedback,
previous)` (`das/manager/answerer.py`, one call, operation `answer`) and steps `AnswerReady(job_id, attempt, content,
usage, error)`. `_on_answer` applies it only while the marker exists, removes it, and hands a `JobResultPayload`
(worker `manager`, `Succeeded` or `Failed`) to `_on_result` with the `answer` Usage_Record, keyed by the result field
like a `job` record, so the store keeps it exactly when the result is new. Review, rework (the next attempt is another
`RunAnswer` with the feedback and the previous answer), retries and budget stop are the existing paths. The F3 path
(`PlanCommitted.direct_answer`) is removed. `planner.triage_fast` (default true since Req 19.7): the driver commits the `direct` plan
without calling the Planner when the prompt is shorter than `TRIAGE_FAST_CHARS` (300).

## Hard eval set (Req 18)

`tests/eval/gen_hard.py` (seed 8) writes the fixtures and `hard.jsonl`; its ground truth is computed from the same data
it writes. `das.eval.answers.inline_files(task, base)` replaces each `{file:path}` with
`<file name="path">…</file>`, refusing a path that resolves outside `base`; `evaluate` answers the inlined task and
judges the original. `KINDS` gains `long`, `fanout`, `compute`, `synth`; `MAX_CHECKS` becomes 20. The eval stack override
for the hard set (`docs/benchmarks/eval-hard/`) raises `limits.max_prompt_length`, enables `calculator` on the research
Worker, and publishes RabbitMQ and Redis on 127.0.0.1 for a Code_Worker run as a plain process on the host (the
runtime socket is never mounted into a container, as `docs/security/code-execution.md` requires).

## Long inputs (Req 19)

- **Reviewer (19.1).** `build_review_prompt(..., request_limit)` cuts the Request at `request_limit`
  (`review.max_request_chars`, default `REQUEST_LIMIT` = 400,000) instead of `RESULT_LIMIT`, which now cuts only the
  result. A cut Request ends with `[request cut for review: characters 0 to L of N shown]` and the review prompt adds
  the rule that a claim relying on the unseen part is not a reason for `rework` or `fail`. `Reviewer(llm,
  max_request_chars)` carries the limit; `ManagerSettings.review_request_chars` brings it from the config.
- **Brief (19.2).** `job_brief(..., full_goal_chars)` keeps the whole prompt as the goal up to `full_goal_chars`
  (`brief.full_goal_chars`, default `FULL_GOAL_CHARS` = 32,000; `GOAL_LIMIT` is gone) and always for the final Job.
  A longer prompt is cut at that length and `JobBrief.request_text` holds the whole one; `to_payload` copies it into
  the dispatch's optional `request_text`, left out of the bytes when absent, so every earlier dispatch keeps its bytes.
- **Worker (19.3).** `das/worker/handoff.py` gains `read_request_tool(text)`: `read_request(offset=0, length=8000)`,
  `length` at most `REQUEST_PAGE_MAX` (16,000), returning the slice and `[next offset X of N]` or `[end of request,
  N]`. It closes over the dispatch's own `request_text`, so no other Request is reachable. The executor offers it
  beside the Job's tools and `read_result` when the dispatch has `request_text` and the provider supports tools;
  `build_brief` adds the line that names the length, the part shown and the tool.
- **Triage excerpt (19.4).** `planner.triage_excerpt` (default false since Req 19.7) reaches `PlannerConfig.triage_excerpt`. With
  triage on and a prompt longer than `TRIAGE_EXCERPT_MIN` (12,000), `build_planning_prompt` shows
  `excerpt(prompt)`: the first and last `TRIAGE_EXCERPT_CHARS` (4,000) characters around a line that gives the total
  length and the omitted count, and says that every Job and a direct answer get the whole request. The `single`
  length check and the Job instructions are unchanged; `replan` still shows the whole prompt.
- **Request file (19.6).** `das/sandbox/runner.py` `program(code, data)` puts in front of the code a few lines that
  write `data` (base64 in the program) to `REQUEST_FILE` = `/scratch/request.txt`, `chmod 0444`, then
  `exec(compile(code, "<code>", "exec"))`; `SandboxRunner.run(code, request_text=None)` sends it on stdin, refusing more
  than `MAX_DATA_BYTES` (4 MiB). The scratch tmpfs gets `mode=1777` (with `--workdir` on it Docker made it root's
  0755). A registry `Tool` may carry `bind(text) -> Tool`; `run_python`'s returns `RUN_PYTHON_WITH_REQUEST` (its
  description names the file) bound to the text. The executor's `_bound_tools(job)` binds the Job's offered tools to
  `request_text or goal`; they replace the unbound ones in that dispatch's loop, and `build_brief(request_file=True)`
  adds a line naming the file and the length.
- **Defaults (19.7).** `PlannerSettings.triage_fast = True`, `triage_excerpt = False`, and the same in `PlannerConfig`.

