# Implementation Plan: DAS Console v2 Phase C

## Tasks

- [x] 0. C0: this spec; decision Q4 and the Phase C plan recorded in `docs/plans/admin-console-v2.md`
- [x] 1. C1: the trace (Req 1)
  - [x] 1.1 `trace_id`, `trace_sampled` in `request_view`, and in the event stream's snapshot (Req 1.1, 1.2, 1.5, 1.6)
  - [x] 1.2 `gateway.trace_url`: schema, validator, storable field, `trace_url` for Operators (Req 1.3, 1.4, 8.1)
  - [x] 1.3 Console: "Open trace" and "Trace not sampled" (Req 9.4)
- [x] 2. C2: verdicts (Req 2, 3)
  - [x] 2.1 Key `:reviews`, removed with the Request by `purge_request` and `delete_request` (Req 2.5)
  - [x] 2.2 `ReviewRecord` in the reducer's `TransitionBatch`, the model from the review's Usage_Record; tests: one
        record per marker, none for a stale or duplicate verdict, none on a budget stop (Req 2.1 to 2.3)
  - [x] 2.3 `apply_transition`: `batch.reviews` behind the `ZREM` gate, `job.reviewed` before the transitions
        (Req 2.2, 3.1, 3.2)
  - [x] 2.4 `reviews` in the Job detail; event type in `das/client/events.py` and `docs/api.md` (Req 2.4, 3.5)
  - [x] 2.5 Tests: wire baselines unchanged, contract additive, a Manager of the earlier version loads the Request
        (Req 7.1 to 7.3)
- [x] 3. C3: brief and handoff (Req 4, 5)
  - [x] 3.1 Keys `:briefs`, `:debug`; Brief_Record written with the dispatch (Req 4.1)
  - [x] 3.2 `worker.report_debug` (hot), `JobDebugRecorder` in a `ContextVar`, Handoff_Report from
        `render_dependency` and the reader tools (Req 5.1, 5.5, 7.4)
  - [x] 3.3 `JobResultPayload.handoff` (left out when unset); ingest strips it into `batch.debug` behind the result's
        `HSETNX` (Req 5.2, 5.3)
  - [x] 3.4 `brief`, `handoff` in the Job detail (Req 4.2 to 4.4, 5.4)
- [x] 4. C4: LLM calls (Req 6)
  - [x] 4.1 LLM_Call_Summaries from the provider and tool loop hooks, the cap of 32 (Req 6.1, 6.2, 6.6)
  - [x] 4.2 Stored with the Handoff_Report; size limits in the Manager (Req 6.3, 8.5)
  - [x] 4.3 `llm_calls`, `llm_totals` with the Manager's calls from the Usage_Records and costs (Req 6.4, 6.5)
  - [x] 4.4 Redaction test with known secrets (Req 8.3, 8.4)
- [x] 5. C5: console (Req 9)
  - [x] 5.1 Review badge, Review_Records in the inspector, live update on `job.reviewed` (Req 9.1, 9.5)
  - [x] 5.2 Brief, handoff and LLM call table in the inspector; handoff edge labels (Req 9.2, 9.3)
  - [x] 5.3 Log commands in the Summary tab for Operators (Req 9.6)
  - [x] 5.4 Mock gateway, component tests, one Playwright flow (Req 9.7)
- [x] 6. C6: exit proof and docs (Req 10)
  - [x] 6.1 Compose e2e with a rework and a shortened handoff (Req 10.1): in the traced stack of `test_observability_e2e.py`
  - [x] 6.2 Tenancy e2e broken variants (Req 10.2): `trace-link-for-everyone`, `reviewed-event-to-another-tenant`
  - [x] 6.3 `das loadtest` before and after, published in the PR (Req 10.4): Load_Job, base `e4d558f` (C1)
  - [x] 6.4 `docs/api.md`, `operations.md`, `configuration.md`, `upgrading.md` (Req 10.5)
- 8. C8: Logs tab with an optional Loki: not built in Phase C, decided on 2027-01-01 (Req 11)
