# Design Document: DAS Phase 8, Agents That Work Together

Requirement numbers refer to `requirements.md` in this folder. This document covers P0; P1 to P3 get their design once
the baseline (Req 3) exists.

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
