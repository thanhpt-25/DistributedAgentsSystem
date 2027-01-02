# Requirements Document: DAS Console v2 Phase C, Trace and Debug

## Introduction

Phase C of `docs/plans/admin-console-v2.md` lets a developer see how the agents of one Request worked together: why the
reviewer sent a result back, what a Worker was told and what it read of its dependencies, which LLM call was slow or
costly, and the Request's trace in Jaeger. Stories CM-3 (brief and handoff), CM-6, CM-7, TR-1 and TR-2.

Decision Q4 of the plan, taken on 2027-01-01: **no Loki for now**. Phase C is built from structured data that DAS keeps in
Redis anyway, plus a link to Jaeger. It adds no service to Compose or Helm. The Logs tab (LG-1, LG-2) is not part of
Phase C; Req 11 records what an optional later step would be.

Phase C ships as PRs C1 to C6 (section 8 of the plan), each with the requirements it names:

- **C1**: `trace_id` in the Request view and a configurable Jaeger link (Req 1).
- **C2**: the reviewer's verdict stored per attempt, and the event `job.reviewed` (Req 2, 3).
- **C3**: the Job brief and the Handoff_Report in the Job detail (Req 4, 5).
- **C4**: one summary per LLM call of a Job (Req 6).
- **C5**: the console (Req 9).
- **C6**: the exit proof and the docs (Req 10).

Req 7 (compatibility) and Req 8 (access, tenancy, redaction) hold for every step.

Every new piece of state lives in a new per-Request key, written by the Lua script that already applies the change it
describes. No field is added to a stored Job record, a stored Job_Result or a Job dispatch, so a Manager of an earlier
version can still load every Request, and the codec corpus stays byte-identical. The one wire change is two optional
fields of the Job_Result, which a Worker sends only when its configuration says so (Req 7.4).

## Glossary

- **Review_Record**: what the reviewer decided about one attempt of one Job: verdict, feedback, the effect the verdict
  had, the model and the time.
- **Effect**: what a verdict did to the Job: `succeeded`, `rework` (the Job was dispatched again with the feedback) or
  `failed`. A `rework` verdict has the Effect `succeeded` when the Job was already reworked once (Phase 8 Req 9.12).
- **Brief_Record**: what a Manager recorded about the brief of one dispatch: the role (the routing Capability), the
  characters of the goal sent, whether the whole Request went along for `read_request`, the date sent as `now`, and
  whether the dispatch carried review feedback or followed a truncated attempt.
- **Handoff_Report**: what a Worker reports about the dependency results of one attempt: per dependency, its size, how
  it was shown (`full`, `summary` or `head`) and how often the Worker called `read_result` on it; and how often it called
  `read_request`.
- **LLM_Call_Summary**: one LLM call of one attempt: kind, model, whether it was the Fallback_Model, duration, tokens,
  retries, outcome and tool calls. It never holds a prompt, a reply or an error message.
- **Job_Debug_Record**: the Handoff_Report and the LLM_Call_Summaries of one attempt, as the Manager stores them.
- **Trace_Link**: the URL of a Request's trace, built from `gateway.trace_url` and the Request's trace id.

## Requirements

### Requirement 1: The trace of a Request (C1, TR-1)

1. THE Request view (`GET /v1/requests/{id}`, and the snapshot of its event stream) SHALL carry `trace_id`, the 32 hex
   characters of the stored Trace_Context, or `null` when the Request has none.
2. THE view SHALL carry `trace_sampled`: the sampled flag of the stored `traceparent`, `false` when `trace_id` is `null`.
   An unsampled trace exists in no trace backend.
3. WHERE `gateway.trace_url` is set, THE view SHALL carry `trace_url`, the template with `{trace_id}` replaced, for an
   Operator and when `trace_sampled` is true; otherwise `trace_url` SHALL be `null`. A trace backend is not split by
   tenant, so a tenant's key never gets the link.
4. `gateway.trace_url` SHALL be an `http` or `https` URL that contains `{trace_id}` exactly once. Anything else SHALL be
   refused at startup (exit code 2) and by the Config_Store (`422 invalid_document`).
5. THE list view (`GET /v1/requests`) SHALL not change.
6. No state changes: the fields SHALL be read from the Trace_Context stored since Phase 2, for Requests of any age.

### Requirement 2: The reviewer's verdict (C2, CM-6)

1. WHEN a Manager applies a verdict (the review marker of the attempt exists, Phase 8 Req 9.11), THE same
   `apply_transition` call SHALL store one Review_Record for `(job_id, attempt)`: `verdict` (`pass`, `rework`, `fail` or
   `error`), `effect`, `feedback` (at most 2,000 characters, as Phase 8 keeps it), `model` of the review call (`null`
   when the provider failed) and `at` (Redis `TIME`).
2. A duplicate or stale verdict SHALL store nothing. A Review_Record SHALL be stored exactly once, under the same rule
   as the review's Usage_Record (Phase 8 Req 9.13): only when the same write removes the marker.
3. A result that a budget stop accepts while its review is pending SHALL have no Review_Record: no review ran.
4. THE Job detail (`?detail=true`) SHALL carry `reviews`: every Review_Record of the Job, by attempt, oldest first,
   without `model` for a caller that is not an Operator. A Job never reviewed has `[]`.
5. Review_Records SHALL expire and be removed together with the Request (retention, purge, discard).
6. THE metric `das_review_verdicts_total` SHALL not change. (Superseded in Console v2 Phase F: `das-quality` Req 1
   adds the label `capability`.)

### Requirement 3: The event `job.reviewed` (C2, CM-6)

1. THE write of Req 2.1 SHALL append an event `job.reviewed` with `job_id`, `attempt`, `verdict`, `effect` and `at` to
   the Request's stream, and through the same `append_event` to the global stream and its tenant twin.
2. THE event SHALL come before the `job.transition` the verdict causes, in the same write.
3. THE event SHALL never carry the feedback, the instruction or the result, like every other event (Phase 4 Req 6.2).
4. Webhooks SHALL not change: they deliver terminal events only.
5. `docs/api.md` SHALL list the type. Clients that keep unknown types as text (the Python client, the console) SHALL
   keep working without a change.

### Requirement 4: The brief of a Job (C3, CM-3)

1. WHEN a Manager records a dispatch, THE same write SHALL store a Brief_Record for `(job_id, attempt)`, built by the
   same pure function and from the same inputs as the brief that was sent. It SHALL be at most 512 bytes.
2. THE Job detail SHALL carry `brief` for the current attempt, or `null` before the first dispatch or for a dispatch
   written by a Manager of an earlier version: `role`, `now`, `goal` (the first 2,000 characters of what was sent as
   the goal, rebuilt from the stored prompt), `goal_chars`, `goal_cut` (the goal sent was shorter than the prompt),
   `request_text_sent`, `done_when`, `requirements` (the ones the Job covers, Phase 8 Req 13.3), `review_feedback` (the
   feedback the dispatch carried, else `null`) and `retry_after_truncation`.
3. THE plan outline SHALL not be repeated per Job: the Request's plan already holds every Job's instruction.
4. A Job answered by the Manager itself (a direct Job, Phase 8 Req 17) SHALL have `brief: null`.

### Requirement 5: The handoff between Jobs (C3, CM-7)

1. WHERE `worker.report_debug` is true, THE Worker SHALL add a Handoff_Report to the Job_Result of an attempt that has
   dependency results: per dependency `job_id`, `bytes` (UTF-8 size of the full result), `shown` (`full`, `summary` or
   `head`, as `render_dependency` chose), `shown_bytes` and `reads` (calls of `read_result` on it); and `request_reads`
   (calls of `read_request`).
2. THE Manager SHALL store the Handoff_Report in the Job_Debug_Record of the attempt, in the write that stores the
   Job_Result, and only when that write stores the result (the rule of Phase 1 Req 2.8).
3. THE stored Job_Result SHALL keep its earlier shape: the Manager takes the Handoff_Report out of it before storing it.
4. THE Job detail SHALL carry `handoff` for the current attempt, or `null` when there is none.
5. A Handoff_Report SHALL never hold text of a result, a summary or the Request.

### Requirement 6: The LLM calls of a Job (C4, TR-2)

1. WHERE `worker.report_debug` is true, THE Worker SHALL add to the Job_Result one LLM_Call_Summary per LLM call of the
   attempt, in order: `kind` (`completion`, `tool_round` or `correction`), `model`, `fallback`, `duration_ms`,
   `input_tokens`, `output_tokens`, `retries`, `outcome` (the outcome label of Phase 2 Req 4.1) and `tool_calls`; and
   the `provider` once.
2. AT most 32 summaries SHALL be sent; `llm_calls_dropped` SHALL count the rest. The Job_Debug_Record of an attempt SHALL
   stay under 8 KB.
3. THE Manager SHALL store the summaries with the Handoff_Report (Req 5.2, 5.3).
4. THE Job detail SHALL carry `llm_calls` for the current attempt: the Worker's summaries, then the Manager's calls for
   the attempt from the stored Usage_Records (kind `review`, or `answer` for a Job the Manager answered itself, Phase 8
   Req 17; tokens, no duration). Each entry SHALL carry `cost` from the
   Price_Table, as `estimated_cost` does, or `null` without one.
5. THE Job detail SHALL carry `llm_totals` for the attempt (calls, tokens, cost, time in calls) and `llm_calls_dropped`.
6. A summary SHALL never hold a prompt, a reply, a tool argument, a tool result or an error message.

### Requirement 7: Compatibility and upgrade (all steps)

1. `tests/fixtures/phase3_baseline/codec_corpus.jsonl` SHALL stay byte-identical: a Job_Result without the new fields
   encodes exactly as before, and the Job dispatch does not change.
2. THE contract baseline SHALL change only by additions.
3. Stored Job records, Job_Results, plans and request fields SHALL keep their shape. New data SHALL live only in new
   per-Request keys, so a Manager or Gateway of an earlier version loads every Request a Phase C Manager wrote.
4. A Manager of an earlier version refuses a Job_Result with unknown fields. THE Worker SHALL therefore send the fields
   of Req 5 and 6 only while `worker.report_debug` is true. It SHALL be a `hot` field, and `docs/upgrading.md` SHALL say
   to upgrade every Manager before turning it on. Its default is open question D1 of the design.
5. A Phase C Gateway SHALL answer for a Request that has none of the new keys: `reviews: []`, `brief: null`,
   `handoff: null`, and `llm_calls` with only the review calls.
6. A rollback to the version before Phase C SHALL lose nothing but the new keys, which then expire with their Request.

### Requirement 8: Access, tenancy and redaction (all steps)

1. Every new field of the Job detail SHALL be returned only with `?detail=true`, under the `read` scope and `can_see`,
   like the result it describes. `trace_id` and `trace_sampled` SHALL be in the plain view; `trace_url` and the review
   `model` SHALL be for Operators only.
2. No new route SHALL be added, so `ROUTE_SCOPES` and `test_console_static.py` stay as they are.
3. No new log line, span attribute or metric label SHALL carry feedback, a goal, a result or a Job_ID.
4. A test SHALL run a Request with a review and a shortened handoff while known secret values are configured (an API
   key, an LLM key, a webhook secret), and show that none of them appears in any view, event or log line of it.
5. Limits: feedback 2,000 characters, Brief_Record 512 bytes, Job_Debug_Record 8 KB, 32 LLM_Call_Summaries. A Manager
   SHALL refuse to store a larger record and log it without its content, and the Job SHALL go on as if none was sent.

### Requirement 9: Console (C5)

1. THE Flow tab SHALL mark a reviewed Job with its last verdict (icon and label, not colour alone) and the number of
   reworks, and the Messages inspector SHALL show its Review_Records, the feedback as plain text.
2. THE inspector SHALL show the brief, the Handoff_Report and a table of LLM calls (kind, model, fallback mark, tokens,
   cost, duration, retries, tool calls) with the totals.
3. WHERE the dependent Job has a Handoff_Report, THE edge from each dependency SHALL be labelled `full`, `summary ✂` or
   `head ✂` with the bytes that were cut, and the number of `read_result` calls.
4. Request detail SHALL show "Open trace" when `trace_url` is set, "Trace not sampled" when a `trace_id` is not sampled,
   and nothing otherwise.
5. A `job.reviewed` event SHALL update the open Request without a reload.
6. THE Summary tab SHALL show an Operator copyable commands that filter the logs of the Request by `request_id` on
   Compose and on Kubernetes, in place of a Logs tab.
7. THE console rules hold: no HTML rendered from a feedback or a goal, `test_console_static.py` green, the coverage
   thresholds kept, the mock gateway extended, one new Playwright flow.

### Requirement 10: Proof (C6)

1. A Compose e2e SHALL run a Request with review policy `all` in which the stub reviewer asks for one rework and one
   dependency result is longer than `worker.handoff_bytes`, and check through the API: two Review_Records with the
   Effects `rework` then `succeeded`, the `job.reviewed` events before their transitions, a Handoff_Report with `shown:
   summary`, LLM_Call_Summaries with durations, and a `trace_id`.
2. THE tenancy e2e SHALL get broken variants that a test must catch: a `job.reviewed` event in another tenant's stream,
   and a `trace_url` returned to a tenant's key.
3. THE wire-format baselines SHALL pass unchanged (Req 7.1).
4. `das loadtest` SHALL be run before and after C2 to C4 on the reference setup, and the PR of C6 SHALL publish both
   results; no threshold is set.
5. `docs/api.md`, `docs/operations.md`, `docs/configuration.md` and `docs/upgrading.md` SHALL describe the new fields,
   the event, the two settings and the upgrade order.

### Requirement 11: Logs in the console (LG-1, LG-2; not in Phase C)

Decided on 2027-01-01 (Q4): no log store is added now. A Logs tab needs one, and every log store is a new stateful
service; on Compose, collecting container logs also needs the Docker socket, the access Q8 refused. Until a Logs tab is
asked for, Req 9.6 gives the commands that filter logs by `request_id`.

If it is asked for, it is step C8 and gets its own requirements then. The plan's sketch (option 2 of the Q4 analysis):
agents push their logs over OTLP only when `logging.otlp_endpoint` is set, the Gateway answers
`GET /v1/admin/logs` with named queries to Loki only when `gateway.loki_url` is set (`503` otherwise, as the metrics
proxy does), under `can_see` of the Request, and the console hides the tab when it is not configured. No collector and
no host access.
