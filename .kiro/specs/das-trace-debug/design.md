# Design Document: DAS Console v2 Phase C, Trace and Debug

## Where the data comes from

```text
Gateway ── stored Trace_Context ──────────────────────────────► trace_id, trace_sampled, trace_url   (C1)
Manager ── verdict applied in apply_transition ──────────────► :reviews + event job.reviewed         (C2)
Manager ── dispatch recorded in apply_transition ────────────► :briefs                               (C3)
Worker  ── Job_Result + handoff, llm_calls (report_debug) ──► Manager strips them ──► :debug        (C3, C4)
Gateway ── ?detail=true reads :reviews, :briefs, :debug, :usage, Price_Table ──► Job detail          (C2 to C4)
```

Nothing new is kept in process memory, and no new service, route or transport message is added.

### What differs from section 5.3 of the plan, and why

| Plan | Here | Why |
|---|---|---|
| Loki + Promtail, `GET /v1/admin/logs` | No log store; copyable log commands (Req 9.6); Loki only as optional C8 | Decision Q4 (2027-01-01): the data Phase C needs is structured, and a log store is a stateful service that Compose could only feed with the Docker socket |
| Verdict stored "in the Job's state" | A separate hash per Request | A new field in the stored Job record would make a Manager of an earlier version fail to load the Request (strict models, `extra="forbid"`) |
| `brief` and `handoff` in the Job detail | Brief rebuilt from a small Brief_Record; handoff reported by the Worker | The brief is already a pure function of stored state; only the Worker knows what it shortened and read |
| LLM call detail | Summaries from the Worker, review and answer calls from the Usage_Records | Span attributes are sampled and carry no retries, fallback or tool calls |

## Redis keys

| Key | Type | Field | Content | Written by |
|---|---|---|---|---|
| `das:req:{rid}:reviews` | hash | `{job_id}:{attempt}` | Review_Record JSON | `apply_transition` (C2) |
| `das:req:{rid}:briefs` | hash | `{job_id}:{attempt}` | Brief_Record JSON | `apply_transition` (C3) |
| `das:req:{rid}:debug` | hash | `{job_id}:{attempt}` | Job_Debug_Record JSON | `apply_transition` (C3, C4) |

The scripts derive these keys from the request key, as they do the Event_Stream's and the webhook's, so the KEYS of
`apply_transition` and `purge_request` and the eleven keys of `request_keys` keep their earlier layout; `purge_request`
and `delete_request` remove them with the Request (Req 2.5). None is read by a Manager: they are written only, so a
Manager never depends on them to run a Request.

### Records

```json
// Review_Record (Req 2.1)
{"verdict": "rework", "effect": "rework", "feedback": "...", "model": "gpt-x", "at": "2027-01-05T10:00:00.000Z"}
// Brief_Record (Req 4.1)
{"role": "research", "now": "2027-01-05", "goal_chars": 32000, "request_text_sent": true,
 "review_feedback": false, "retry_after_truncation": false}
// Job_Debug_Record (Req 5.2, 6.3)
{"handoff": {"deps": [{"job_id": "j1", "bytes": 18432, "shown": "summary", "shown_bytes": 412, "reads": 3}],
             "request_reads": 0},
 "provider": "openai",
 "llm_calls": [{"kind": "tool_round", "model": "gpt-x", "fallback": false, "duration_ms": 2140,
                "input_tokens": 5120, "output_tokens": 380, "retries": 1, "outcome": "success", "tool_calls": 2}],
 "llm_calls_dropped": 0}
```

`effect` is `succeeded`, `rework` or `failed`. A second `rework` verdict and an `error` verdict keep their verdict and
have the Effect `succeeded` (Phase 8 Req 9.12, 9.10), so the console can show that a result was accepted by default.

## C1: the trace

`request_view` reads the stored Trace_Context, which it already loads, and adds `trace_id` and `trace_sampled` (flag
bit `01` of `traceparent`). `trace_url` needs the caller's Principal, so it is added by the route, not by the pure view.
`gateway.trace_url` is a `restart` field in `das/config/storable.py`, like `gateway.prometheus_url`; its validator
checks the scheme and the one `{trace_id}`. The event stream's snapshot is the same view, so it gets the fields too.

## C2: verdicts

The reducer's `_on_review` already decides the Effect. It adds a `ReviewRecord(job_id, attempt, verdict, effect,
feedback, model)` to the Decision's `TransitionBatch.reviews`, which the driver writes as it is:

```text
batch.reviews = [[timer_member, review_json]...]     -- member "review:{job}:{attempt}"
```

The script writes `HSET reviews {job}:{attempt}` and appends `job.reviewed` only when this batch's `ZREM` of that
timers member removed it, the gate that already guards the review's usage entry. The `ZREM`s now run before the Job
writes, so the event comes before the `job.transition` entries of the batch (Req 3.2). `at` is the script's `TIME`.
The model is the one of the review call's Usage_Record, `None` when the provider failed and no completion came back.

## C3: brief and handoff

### Brief_Record

`job_brief` is pure, and the driver already builds the brief from the stored Request at every publish, with the
routing Capability of the dispatch effect and `brief.full_goal_chars`. It builds the Brief_Record from that same brief
and adds it to the `apply_transition` batch that records the dispatch, as `briefs = [[field, json]...]`, written with
`HSETNX`: a republish of the same attempt keeps the first record. Settled in C3: the driver builds the record right
after the publish is confirmed, from the brief it just sent (so both take `now` from one clock read), and hands it to
the reducer in `PublishConfirmed`; the write that records the Job Dispatched stores it. A publish that fails stores
none, because nothing was sent, and a direct Job is never dispatched (Req 4.4).

The Gateway rebuilds the view: `goal` is `prompt[:min(goal_chars, 2000)]`, `goal_cut` is `goal_chars < len(prompt)`,
`done_when` and `requirements` come from the plan (`job_requirements`), `review_feedback` from the Job record when the
Brief_Record says the dispatch carried it.

### Handoff_Report and LLM_Call_Summaries in the Worker

Both are collected per attempt in a `JobDebugRecorder` held in a `contextvars.ContextVar` that the executor sets
around one attempt. Several Jobs run at once on one `LLMProvider`, so the existing observer hooks (`on_retry_scheduled`,
`on_finished`, `on_fallback`, the tool loop's `ToolObserver`) look the recorder up in the context instead of holding
one. Each `complete` or `complete_with_tools` becomes one summary; `render_dependency` reports what it chose; the
`read_result` and `read_request` tools count their calls.

`JobResultPayload` gains `handoff` and `llm_calls` (and `provider`, `llm_calls_dropped`), left out of the bytes when
unset, so a Worker with `report_debug: false` sends exactly the Phase 8 bytes. The Manager's ingest takes them out of
the payload and puts them in the batch as `debug = [[result_field, json]...]`, written with `HSETNX` only when the
`HSETNX` of the result with the same field stored a new result: the rule that already guards the usage entry. The
result stored in `:results` is the payload without them (Req 5.3).

## C4: the Job detail

```json
"reviews": [{"attempt": 1, "verdict": "rework", "effect": "rework", "feedback": "...", "at": "..."}],
"brief": {"role": "research", "now": "2027-01-05", "goal": "...", "goal_chars": 32000, "goal_cut": false,
          "request_text_sent": false, "done_when": ["..."], "requirements": null, "review_feedback": null,
          "retry_after_truncation": false},
"handoff": {"deps": [...], "request_reads": 0},
"llm_calls": [{"kind": "completion", "model": "gpt-x", "fallback": false, "duration_ms": 900, "input_tokens": 800,
               "output_tokens": 200, "retries": 0, "outcome": "success", "tool_calls": 0, "cost": "0.001200"}],
"llm_totals": {"calls": 2, "input_tokens": 1600, "output_tokens": 240, "duration_ms": 1300, "cost": "0.001900"},
"llm_calls_dropped": 0
```

`cost` uses `das/ops/cost.py` with the Price_Table of the Gateway, per model, and is `null` without one; amounts are
strings with six decimals, like `estimated_cost`. `llm_totals.cost` is `null` unless every call has a price, so a
partial sum never reads as the whole. A Manager call (`review`, `answer`) has tokens only: its `fallback`,
`duration_ms`, `retries`, `outcome` and `tool_calls` are `null`, and its `model` is for Operators (Req 8.1).
Settled in C4: the provider notes each call itself, in an `LLMCallLog` it finds in a `ContextVar`
(`das/llm/calls.py`), rather than through the observer hooks, so the note sees the whole call with its retries and
its fallback; callers name the kind (`correction`), the default is `completion` or `tool_round`. The detail
reads the three hashes with one `HMGET` each for the current attempts, plus `HGETALL :reviews`, in the pipeline that
already loads `?detail=true`.

## Configuration

| Field | Mode | Default | Meaning |
|---|---|---|---|
| `gateway.trace_url` | restart | unset | Template of the Trace_Link, e.g. `http://localhost:16686/trace/{trace_id}` |
| `worker.report_debug` | hot | `true` (D1) | Send the Handoff_Report and LLM_Call_Summaries |

## Upgrade

A Job_Result with unknown fields fails to parse in a Manager of an earlier version, so `worker.report_debug` must stay
off until every Manager runs Phase C. New keys are never read by an earlier version, and a Phase C Gateway treats a
missing key as "no data" (Req 7.5). Order: Gateways and Managers in any order, then Workers, then `report_debug` on.
On Helm, where a `helm upgrade` rolls every Deployment at once, the operator turns it on with the Config_Store after
the rollout.

## Open questions for Neo

- **D1. Default of `worker.report_debug`.** Decided 2027-01-01: `true`. Neo is the only operator today (Q5 still
  open), and the upgrade note covers the order. With `false`, nothing of C3 or C4 shows until someone turns it on.
- **D2. `trace_url` for Operators only.** Recommended: yes, because Jaeger holds every tenant's traces. A tenant's key
  still sees `trace_id`. Before C1.

## Risks

- **Write path cost.** Three small `HSET`s in scripts that already run; measured with `das loadtest` (Req 10.4).
- **Record size.** The Worker caps the summaries, the Manager refuses a record over its limit (Req 8.5), and a Job_Result
  grows by at most 8 KB under `limits.max_message_bytes` (1 MiB by default).
- **Feedback is model output.** It is shown like a result: only under `?detail=true`, as plain text, never in an event,
  a log line or a metric.
